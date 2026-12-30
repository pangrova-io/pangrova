package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.ReservationAttempt;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.ScheduledCdc;
import org.pangrova.metastore.client.StreamCheckpointClient;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.query.lifecycle.TenantAdmissionPort.VerifiedTenant;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/** Single-partition maintenance windows use the stream creator and a charged execution, never a SQL session. */
record MetaScheduledCdc(CoordinatorMetaRuntime runtime, MetaExecutionAnchorStore anchors,
                        MetaQueryJournalPublisher publisher, Duration lease,
                        Function<UserIdentity, VerifiedTenant> tenantAdmission, NativeDatasetControlBootstrap nativeControl) {
    private static final Duration BUDGET = Duration.ofSeconds(5);

    record Grant(ExecutionAnchor anchor, long controlEpoch, MetaQueryJournalPublisher.InitialQueryEvent initial,
                 QueryAcceptanceRequest request, ScheduledCdc origin, UUID tableUuid) {}

    Grant request(StreamState stream, Scope scope, Definition definition, CoordinatorProcessFence holder, long term,
            Map<TopicPartitionOffset, Long> startOffsets, Map<TopicPartitionOffset, Long> endOffsets,
            UUID tableUuid) {
        if (!scope.tenant().equals(stream.tenantId()) || !scope.principal().equals(stream.creatorIdentity())
                || !definition.name().equals(stream.streamName()) || stream.epoch() != definition.epoch()
                || !stream.checkpointId().equals("stream:" + definition.checkpoint())
                || definition.suspended() || definition.enrollment().isEmpty()
                || startOffsets.size() != 1 || !startOffsets.keySet().equals(endOffsets.keySet())
                || !runtime.currentProcessFence().equals(holder)) {
            throw new SecurityException("Expected one active, enrolled CDC window under the current process");
        }
        StreamCheckpointClient.requireTable(definition.progress(), tableUuid);
        var partition = startOffsets.keySet().iterator().next();
        var origin = new ScheduledCdc(term, holder.getGeneration(), holder.getToken(), scope.authorizationRevision(),
                definition.checkpoint(), definition.epoch(), definition.digest(),
                Sha256Digests.sha256Hex(partition.topic()), partition.partition(),
                startOffsets.get(partition), endOffsets.get(partition));
        var user = new UserIdentity(scope.principal(), Set.of(), Map.of("tenant_id", scope.tenant()), Instant.now());
        var tenant = tenantAdmission.apply(user);
        if (!tenant.tenantId().equals(scope.tenant())) throw new SecurityException("CDC tenant changed");
        tenant.requireQuota();
        var id = holder.getIdentity();
        var anchor = anchors.tryAcquireLimitedQuery(origin.queryId(scope.tenant()), id.getCoordinatorId(),
                id.getIncarnation(), lease, scope.tenant(), tenant.maxConcurrentQueries())
                .orElseThrow(() -> new IllegalStateException("CDC occurrence already claimed or quota unavailable"))
                .anchor();
        var actor = new Owner(scope.tenant(), scope.principal());
        var event = publisher.publishCdc(actor, origin, anchor, holder, tenant::requireCurrent);
        if (!anchors.reserveCoordinatorStatement(anchor, event.initial().admissionExpiry())) {
            throw new IllegalStateException("CDC coordinator statement not confirmed");
        }
        return new Grant(anchor, runtime.executionAuthorityEpoch(), event.initial(), event.request(), origin, tableUuid);
    }

    void prepare(Grant grant, org.pangrova.protocol.v2.TaskRequest task,
            org.pangrova.metastore.client.IcebergInputReader.Target target,
            org.pangrova.metastore.client.IcebergInputReader.Input input) {
        runtime.cdcIssuance().prepare(grant, task, target, input);
    }

    void committed(Grant grant, String commitFingerprint) {
        var initial = grant.initial();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        try {
            var selected = publisher.resolveWrite(initial.subject(), initial.owner(), initial.acceptanceSha256(),
                    deadline, MetaCallDeadline.start(deadline, BUDGET));
            if (selected.isEmpty() || !selected.orElseThrow().commitFingerprint().equals(commitFingerprint)) {
                throw new SecurityException("CDC commit has no matching durable write and receipt");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot confirm CDC original", failure);
        }
        finish(grant, null);
    }

    void rejectedBeforeDispatch(Grant grant, String reason) {
        if (reason == null || reason.isBlank()) throw new IllegalArgumentException("Missing CDC rejection");
        finish(grant, new QueryFailure(org.pangrova.common.enums.PangrovaErrorCode.COORDINATOR_QUERY_REJECTED.getCode(),
                "CDC_DISPATCH_REJECTED", reason));
    }

    private void finish(Grant grant, QueryFailure failure) {
        var original = grant.anchor();
        var binding = grant.initial();
        if (!binding.owner().anchor().equals(original)) throw new SecurityException("CDC grant changed");
        var current = currentGrant(original);
        var state = failure == null ? TerminalState.FINISHED : TerminalState.FAILED;
        var outcome = new QueryTerminalOutcome(ResultDisposition.NONE, failure, null);
        var now = Instant.now();
        var audit = new MetaQueryAudit(null, failure == null ? 1 : 0, null, null, null, null,
                now.toEpochMilli() - binding.timestampMillis(), now, null);
        var attempt = new ReservationAttempt();
        UUID eventId = UUID.randomUUID();
        anchors.recordCoordinatorExit(current);
        try {
            publisher.terminal(binding, current, state, eventId, now.toEpochMilli(), outcome, audit, attempt);
        } catch (StatusRuntimeException | QueryRejectedException | SqlSessionException | IllegalStateException lost) {
            if (!attempt.dispatched()) throw lost;
            // A committed terminal may have lost its response. Never issue another reservation or provider write.
            try {
                publisher.confirmTerminal(binding, grant.request(), state, eventId, now.toEpochMilli(), outcome, audit);
            } catch (IllegalStateException | QueryRejectedException | SqlSessionException | StatusRuntimeException pending) {
                lost.addSuppressed(pending);
                throw lost;
            }
        }
        // Renewal can advance the lease during object storage I/O. A replacement grant must never be released.
        if (!anchors.releaseLocallyDrainedQuery(currentGrant(current))) {
            throw new IllegalStateException("CDC execution retirement remains unconfirmed");
        }
    }

    private ExecutionAnchor currentGrant(ExecutionAnchor expected) {
        var current = anchors.current(expected.executionId()).orElseThrow();
        if (!MetaExecutionGrants.sameOrRenewed(expected, current)) {
            throw new SecurityException("CDC execution grant changed");
        }
        return current;
    }
}
