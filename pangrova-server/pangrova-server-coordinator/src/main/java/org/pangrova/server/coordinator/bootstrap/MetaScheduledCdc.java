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
import java.util.ArrayDeque;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/** Single-partition maintenance windows use the stream creator and a charged execution, never a SQL session. */
final class MetaScheduledCdc {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final CoordinatorMetaRuntime runtime;
    private final MetaExecutionAnchorStore anchors;
    private final MetaQueryJournalPublisher publisher;
    private final Duration lease;
    private final Function<UserIdentity, VerifiedTenant> tenantAdmission;
    private final NativeDatasetControlBootstrap nativeControl;
    private final PendingTerminals pending = new PendingTerminals();

    MetaScheduledCdc(CoordinatorMetaRuntime runtime, MetaExecutionAnchorStore anchors,
            MetaQueryJournalPublisher publisher, Duration lease,
            Function<UserIdentity, VerifiedTenant> tenantAdmission, NativeDatasetControlBootstrap nativeControl) {
        this.runtime = runtime;
        this.anchors = anchors;
        this.publisher = publisher;
        this.lease = lease;
        this.tenantAdmission = tenantAdmission;
        this.nativeControl = nativeControl;
    }

    NativeDatasetControlBootstrap nativeControl() {
        return nativeControl;
    }

    MetaQueryJournalPublisher publisher() {
        return publisher;
    }

    record Grant(ExecutionAnchor anchor, long controlEpoch, MetaQueryJournalPublisher.InitialQueryEvent initial,
                 QueryAcceptanceRequest request, ScheduledCdc origin, UUID tableUuid) {}

    Grant request(StreamState stream, Scope scope, Definition definition, CoordinatorProcessFence holder, long term,
            Map<TopicPartitionOffset, Long> startOffsets, Map<TopicPartitionOffset, Long> endOffsets,
            UUID tableUuid) {
        pending.requireSpace();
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

    // Only called after publication.requireCommitted(). A read outage here must
    // not run the Worker, the table publisher or the offset commit a second time.
    void committed(Grant grant, String commitFingerprint, Consumer<Runnable> checkpointProof, Runnable currentTerm) {
        pending.verifyPublication(grant.anchor(), currentTerm, guard -> {
            var process = runtime.currentProcessFence();
            MetaExecutionGrants.requireOwnProcess(process, grant.anchor().ownerId(), grant.anchor().ownerIncarnation());
            if (process.getGeneration() != grant.origin().generation() || process.getToken() != grant.origin().token()) {
                throw new SecurityException("CDC proof requires the original process fence");
            }
            checkpointProof.accept(guard);
            requireCommittedWrite(grant, commitFingerprint);
        }, () -> finish(grant, null));
    }

    private void requireCommittedWrite(Grant grant, String commitFingerprint) {
        var initial = grant.initial();
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        try {
            var selected = publisher.resolveWrite(initial.subject(), initial.owner(), initial.acceptanceSha256(),
                    deadline, MetaCallDeadline.start(deadline, BUDGET));
            if (selected.isEmpty() || !selected.orElseThrow().commitFingerprint().equals(commitFingerprint)
                    || !selected.orElseThrow().committedSourceHead().table().equals(grant.tableUuid())) {
                throw new SecurityException("CDC commit has no matching durable write and receipt");
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot confirm CDC original", failure);
        }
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
            Runnable confirm = () -> publisher.confirmTerminal(binding, grant.request(), state, eventId,
                    now.toEpochMilli(), outcome, audit);
            try {
                confirm.run();
            } catch (IllegalStateException | QueryRejectedException | SqlSessionException | StatusRuntimeException unresolved) {
                pending.retain(current, confirm);
                lost.addSuppressed(unresolved);
                throw lost;
            }
        }
        // Renewal can advance the lease during object storage I/O. A replacement grant must never be released.
        if (!anchors.releaseLocallyDrainedQuery(currentGrant(current))) {
            throw new IllegalStateException("CDC execution retirement remains unconfirmed");
        }
    }

    void resolveOne(Runnable currentTerm) {
        pending.resolveOne(anchors::current, anchors::releaseLocallyDrainedQuery, currentTerm);
    }

    /** Discovery-thread locators only. The original immutable Meta frames are the sole proof of completion. */
    static final class PendingTerminals {
        private record Locator(ExecutionAnchor owner, Consumer<Runnable> confirm, Optional<Runnable> firstTerminal) {}

        private final ArrayDeque<Locator> unresolved = new ArrayDeque<>();

        void requireSpace() {
            if (unresolved.size() >= CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS) {
                throw new IllegalStateException("CDC terminal recovery has reached the execution limit");
            }
        }

        void retain(ExecutionAnchor owner, Runnable confirm) {
            requireSpace();
            unresolved.addLast(new Locator(owner, ignored -> confirm.run(), Optional.empty()));
        }

        // A later scan supplies its own live guard for proof reads only. Never retain the cancelled
        // scan, replace the original execution or transfer its authority to dispatch or publish.
        void verifyPublication(ExecutionAnchor owner, Runnable currentTerm, Consumer<Runnable> readProof,
                Runnable firstTerminal) {
            requireSpace();
            try {
                currentTerm.run();
                readProof.accept(currentTerm);
                currentTerm.run();
            } catch (RuntimeException unavailable) {
                unresolved.addLast(new Locator(owner, readProof, Optional.of(firstTerminal)));
                throw unavailable;
            }
            // Never requeue this action. Once started it owns its own operation and lookup.
            firstTerminal.run();
        }

        void resolveOne(Function<String, Optional<ExecutionAnchor>> current, Predicate<ExecutionAnchor> release,
                Runnable currentTerm) {
            var original = unresolved.pollFirst();
            if (original == null) return;
            var owner = original.owner();
            ExecutionAnchor after;
            try {
                var before = current.apply(owner.executionId()).orElse(null);
                if (!MetaExecutionGrants.sameOrRenewed(owner, before)) return;
                currentTerm.run();
                original.confirm().accept(currentTerm);
                after = current.apply(owner.executionId()).orElse(null);
                if (!MetaExecutionGrants.sameOrRenewed(before, after)) return;
                currentTerm.run();
            } catch (RuntimeException failure) {
                unresolved.addLast(original);
                throw failure;
            }
            if (original.firstTerminal().isPresent()) {
                original.firstTerminal().orElseThrow().run();
                return;
            }
            // Once submitted, release and any lost response belong solely to MetaExecutionAnchorStore.
            if (!release.test(after)) throw new IllegalStateException("CDC execution retirement remains unconfirmed");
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
