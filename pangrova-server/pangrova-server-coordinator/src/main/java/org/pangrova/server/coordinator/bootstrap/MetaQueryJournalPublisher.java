package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.OwnedFact;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository.Scope;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SqlSessionProperties;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.metastore.client.CoordinatorMembershipClient.ReadyEndpoint;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.AcceptedRecord;
import org.pangrova.metastore.client.QueryJournalAcceptedRecordCodec.HistoricalOwner;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.ReservationAttempt;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.QueryJournalWrite;
import org.pangrova.metastore.client.WriteQualityRules;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.TerminalState;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.parser.api.ast.SetSessionStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateJournalReader.ReceiptRecovery;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.metastore.client.SourceAuthorityActorClient.VerifiedCurrentActor;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.AcceptanceRead;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedAcceptance;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Publishes ordinary foreground queries and selected SQL session queries.
 * It freezes the exact request and any selected session revision through the
 * dedicated AuthenticationIssuer source channel, drives the original
 * QueryJournal reserve/START/ACK/VERIFY/commit chronology through the
 * dedicated QueryJournalProvider channel and the configured immutable object
 * route, and returns the exact durable acceptance. Missing or unavailable
 * prerequisites fail closed; no local or JDBC acceptance is substituted.
 */
final class MetaQueryJournalPublisher {
    private static final Logger LOG = LoggerFactory.getLogger(
            MetaQueryJournalPublisher.class);
    private static final Duration DEFAULT_CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(10);

    @FunctionalInterface
    interface PeerLookup {
        ReadyEndpoint read(CoordinatorProcessFence requester, ExecutionProcess target, Instant deadline,
                MetaCallDeadline workflow);
    }

    /** Exact selected channels/roles; never an inferred or fallback authority. */
    record Authorities(MetaQueryOwner process, Consumer<MetaCallDeadline> requireReady,
            Consumer<MetaCallDeadline> requireExistingExecution,
            Function<MetaCallDeadline, QueryOwnerEndpoint> readyOwner,
            PeerLookup peers, SourceIssuerAuthorityClient issuer,
            MetaTenantMembership tenants,
            QueryJournalAuthorityClient coordinatorJournal, QueryJournalAuthorityClient issuerJournal,
            QueryJournalAuthorityClient providerJournal) {
        Authorities {
            Objects.requireNonNull(process, "process");
            Objects.requireNonNull(requireReady, "requireReady");
            Objects.requireNonNull(requireExistingExecution, "requireExistingExecution");
            Objects.requireNonNull(readyOwner, "readyOwner");
            Objects.requireNonNull(peers, "peers");
            Objects.requireNonNull(issuer, "issuer");
            Objects.requireNonNull(tenants, "tenants");
            Objects.requireNonNull(coordinatorJournal, "coordinatorJournal");
            Objects.requireNonNull(issuerJournal, "issuerJournal");
            Objects.requireNonNull(providerJournal, "providerJournal");
        }
    }

    private final Authorities authorities;
    private final MetaQueryJournalTransfer transfer;
    private final Duration callTimeout;

    MetaQueryJournalPublisher(CoordinatorMetaRuntime runtime,
            ObjectLocation location, ObjectStoreAccessorProvider accessorProvider) {
        this(forRuntime(runtime, location, accessorProvider), location, accessorProvider,
                DEFAULT_CALL_TIMEOUT);
    }

    MetaQueryJournalPublisher(Authorities authorities,
            ObjectLocation location, ObjectStoreAccessorProvider accessorProvider, Duration callTimeout) {
        this.authorities = Objects.requireNonNull(authorities, "authorities");
        this.callTimeout = Objects.requireNonNull(callTimeout, "callTimeout");
        if (callTimeout.isZero() || callTimeout.isNegative() || callTimeout.compareTo(MAX_CALL_TIMEOUT) > 0) {
            throw new IllegalArgumentException("Invalid Meta query journal call timeout");
        }
        transfer = new MetaQueryJournalTransfer(authorities.coordinatorJournal(), authorities.providerJournal(),
                authorities.requireReady(), authorities.requireExistingExecution(), location, accessorProvider,
                callTimeout);
    }

    static Authorities forRuntime(CoordinatorMetaRuntime runtime,
            ObjectLocation location, ObjectStoreAccessorProvider accessorProvider) {
        Objects.requireNonNull(runtime, "runtime");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(accessorProvider, "accessorProvider");
        return new Authorities(MetaQueryOwner.from(runtime),
                runtime::requireConfirmedReady, runtime::requireExistingExecutionLease, runtime::readyQueryOwner,
                runtime::readReadyEndpoint, runtime.sourceIssuerAuthority(),
                new MetaTenantMembership(runtime.sourceCatalogAuthority(), runtime::requireTenantReady),
                runtime.coordinatorQueryJournalAuthority(), runtime.issuerQueryJournalAuthority(),
                runtime.queryJournalProviderAuthority());
    }

    void publishWrite(QueryJournalIntentCodec.WriteFields event, byte[] content) {
        var deadline = MetaCallDeadline.absoluteAfter(callTimeout);
        publishWrite(event, content, deadline, MetaCallDeadline.start(deadline, callTimeout));
    }

    void publishWrite(QueryJournalIntentCodec.WriteFields event, byte[] content, Instant deadline,
            MetaCallDeadline workflow) {
        try {
            transfer.publishWrite(event, content, deadline, workflow);
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException("Managed write transfer remains unconfirmed", failure);
        }
    }

    /** Accepts or exactly replays one already-admitted SQL session query. */
    QueryAcceptanceAdmission accept(String queryId, String sql, QuerySession session,
            QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor, Runnable requireCurrent) {
        Objects.requireNonNull(queryId, "queryId");
        Objects.requireNonNull(sql, "sql");
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(anchor, "anchor");
        var admitted = session.sqlSessionAdmission().orElseThrow(
                () -> new IllegalStateException(
                        "Meta query journal acceptance requires an admitted SQL session query"));
        if (!admitted.queryId().equals(queryId) || !admitted.queryId().equals(session.queryId())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        var owner = admitted.state().owner();
        if (!owner.equals(new SqlSessionState.Owner(session.tenantId(),
                session.userIdentity() == null ? null : session.userIdentity().principal()))) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        if (!request.principal().equals(owner.principal())
                || !admitted.scopedRequestFingerprint().equals(request.requestFingerprint())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        Instant deadline = MetaCallDeadline.absoluteAfter(callTimeout);
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        requireProcess(() -> authorities.requireReady().accept(workflow));
        if (request.explicitKey()) {
            Optional<QueryAcceptanceAdmission> replay = replayAccepted(Optional.of(sql),
                    new SourceIssuerIntentCodec.Owner(owner.tenantId(), owner.principal()),
                    request, deadline, workflow);
            requireCurrent.run();
            if (replay.isPresent()) {
                return replay.orElseThrow();
            }
        }
        return commitNew(queryId, sql, admitted, request, retentionMs, anchor, deadline, workflow, requireCurrent);
    }

    /**
     * Reopens one exact retained Meta acceptance for an explicit idempotency key
     * before any new session revision is frozen. The retained record identifies
     * the original process even if the local acceptance projection was lost.
     */
    Optional<QueryAcceptance> replayRetained(QuerySession session, QueryAcceptanceRequest request, String sql) {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(sql, "sql");
        if (!request.explicitKey()) {
            return Optional.empty();
        }
        if (session.tenantId() == null || session.tenantId().isBlank()
                || session.userIdentity() == null
                || !request.principal().equals(session.userIdentity().principal())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        Instant deadline = MetaCallDeadline.absoluteAfter(callTimeout);
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        requireProcess(() -> authorities.requireReady().accept(workflow));
        return replayAccepted(Optional.of(sql),
                new SourceIssuerIntentCodec.Owner(session.tenantId(), request.principal()),
                request, deadline, workflow)
                .map(QueryAcceptanceAdmission::acceptance);
    }

    private QueryAcceptanceAdmission commitNew(String queryId, String sql,
            SqlSessionAdmission admitted, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor, Instant deadline, MetaCallDeadline workflow, Runnable requireCurrent) {
        try {
            workflow.requireLive();
            var issued = CoordinatorMetaSqlSessionAdmission.freeze(
                    authorities.process(), authorities.issuer(), admitted, anchor, deadline, requireCurrent);
            var frozen = issued.admission();
            var fields = publishInitial(issued.ddlOwner(), frozen, request, retentionMs,
                    assignmentStatementSha256(sql, frozen.admissionSha256()), deadline, workflow, requireCurrent);
            issued.bind(admitted, fields.acceptanceSha256(), fields.eventId(), fields.maximumEventBytes());
            return new QueryAcceptanceAdmission(true,
                    QueryAcceptance.pending(request, queryId, retentionMs));
        } catch (IOException failure) {
            throw new IllegalStateException("Meta query journal event provider I/O failed", failure);
        } catch (SqlSessionException failure) {
            LOG.warn("event=meta_query_journal_acceptance_denied queryId={} reason={}",
                    queryId, failure.reason());
            throw failure;
        } catch (IdempotencyConflictException failure) {
            throw failure;
        } catch (StatusRuntimeException failure) {
            LOG.warn("event=meta_query_journal_acceptance_unavailable queryId={} code={}",
                    queryId, failure.getStatus().getCode());
            throw MetaSqlSessionStore.sessionRpcFailure(failure);
        } catch (RuntimeException failure) {
            LOG.warn("event=meta_query_journal_acceptance_failed queryId={} error={}",
                    queryId, failure.getMessage());
            throw failure;
        }
    }

    /** Both foreground origins use the same immutable initial event and physical writer. */
    private InitialQueryEvent publishInitial(DdlOwner owner, SourceIssuerIntentCodec.FrozenAdmission frozen,
            QueryAcceptanceRequest request, long retentionMs, Optional<String> assignment,
            Instant deadline, MetaCallDeadline workflow, Runnable requireCurrent) throws IOException {
        var original = frozen.original();
        var subject = original.issuer().owner();
        if (!original.query().equals(owner.anchor().executionId())
                || !subject.principal().equals(request.principal())
                || !SourceIssuerIntentCodec.scopedRequestCommitment(original).equals(request.requestFingerprint())) {
            throw new IllegalStateException("Journal request differs from its frozen identity");
        }
        Instant journalDeadline = boundedDeadline(deadline, owner.anchor().expiresAt(), frozen.expiresAt());
        UUID eventId = UUID.randomUUID();
        var fields = new EventFields(owner, subject, request.idempotencyKeyDigest(),
                request.requestFingerprint(), frozen.admissionSha256(), assignment, request.explicitKey(),
                retentionMs, eventId, frozen.admittedAt().toEpochMilli(),
                QueryJournalIntentCodec.eventAcceptanceSha256(frozen.admissionSha256(), eventId));
        int limit;
        try {
            limit = transfer.publishInitial(fields, MetaQueryReceiptFrame.initial(fields, ticket(request)),
                    journalDeadline, workflow, requireCurrent);
        } catch (MetaQueryJournalTransfer.StepUnavailable failure) {
            throw unavailable(failure.getMessage(), failure.reason(),
                    original.origin() instanceof SourceIssuerIntentCodec.Ordinary);
        }
        return new InitialQueryEvent(owner, fields.eventId(), fields.timestampMillis(),
                fields.acceptanceSha256(), subject, frozen.expiresAt(), limit);
    }

    Optional<QueryAcceptance> retainedOrdinary(SourceIssuerIntentCodec.Owner subject, QueryAcceptanceRequest request) {
        return retainedOrdinary(subject, request, ignored -> false);
    }

    Optional<QueryAcceptance> retainedOrdinary(SourceIssuerIntentCodec.Owner subject, QueryAcceptanceRequest request,
            java.util.function.Predicate<AcceptedRecord> adopt) {
        if (!request.explicitKey()) return Optional.empty();
        var deadline = MetaCallDeadline.absoluteAfter(callTimeout);
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        requireProcess(() -> authorities.requireReady().accept(workflow));
        return replayAccepted(Optional.empty(), subject, request, deadline, workflow, adopt)
                .map(QueryAcceptanceAdmission::acceptance);
    }

    InitialQueryEvent publishOrdinary(SourceIssuerIntentCodec.Owner subject, String rawFingerprint,
            QueryAcceptanceRequest request, ExecutionAnchor anchor, long retentionMs, Runnable requireCurrent) {
        return publishOrdinary(subject, rawFingerprint, request, anchor, retentionMs, requireCurrent, Optional.empty());
    }

    InitialQueryEvent publishOrdinary(SourceIssuerIntentCodec.Owner subject, String rawFingerprint,
            QueryAcceptanceRequest request, ExecutionAnchor anchor, long retentionMs, Runnable requireCurrent,
            Optional<Instant> originalReadDeadline) {
        return publishForeground(subject, rawFingerprint, request, anchor, retentionMs, requireCurrent,
                originalReadDeadline).initial();
    }

    ScheduledEvent publishForeground(SourceIssuerIntentCodec.Owner subject, String rawFingerprint,
            QueryAcceptanceRequest request, ExecutionAnchor anchor, long retentionMs, Runnable requireCurrent,
            Optional<Instant> originalReadDeadline) {
        var deadline = boundedDeadline(MetaCallDeadline.absoluteAfter(callTimeout), anchor.expiresAt());
        // The RPC is bounded by this owner, even if the retained query can outlive the owner.
        // A successor must independently prove the live original freeze and a new execution fence.
        var freeze = originalReadDeadline.orElse(deadline);
        if (freeze.isBefore(deadline)) deadline = freeze;
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        return publishSessionless(subject, new SourceIssuerIntentCodec.Ordinary(), rawFingerprint, request, anchor,
                retentionMs, requireCurrent, deadline, freeze, workflow);
    }

    record ScheduledEvent(InitialQueryEvent initial, QueryAcceptanceRequest request,
            SourceIssuerIntentCodec.Issuer issuer, SourceIssuerIntentCodec.FrozenAdmission admission,
            Instant originalDeadline) {}

    ScheduledEvent publishScheduled(QuerySession session, String raw, ExecutionAnchor anchor,
            org.pangrova.query.lifecycle.QueryJournalLifecyclePort.ScheduledQualityTerm term,
            Optional<MetaScheduledQualityRun> run) {
        var fence = authorities.process().currentProcessFence();
        if (!MetaLeadershipLease.maintenanceHolder(fence).equals(term.holder())) {
            throw new SecurityException("Scheduled quality requires its original maintenance process");
        }
        var selected = authorities.tenants().resolve(session.userIdentity(), callTimeout);
        if (!selected.active().tenant().equals(session.tenantId())) {
            throw new SecurityException("Scheduled quality tenant changed");
        }
        var subject = new SourceIssuerIntentCodec.Owner(session.tenantId(), session.userIdentity().principal());
        var holder = new SourceIssuerIntentCodec.ScheduledQuality(
                term.epoch(), fence.getGeneration(), fence.getToken());
        var origin = run.<SourceIssuerIntentCodec.QueryOrigin>map(r -> r.origin(holder)).orElse(holder);
        var scoped = SourceIssuerIntentCodec.scopedRequestCommitment(subject, origin, raw);
        var key = run.map(MetaScheduledQualityRun::key).orElseGet(() ->
                org.pangrova.common.crypto.Sha256Digests.sha256Hex("scheduled-quality-v1\0" + anchor.executionId()));
        var request = new QueryAcceptanceRequest(subject.principal(), key, scoped, null, false);
        // The membership observation bounds the RPCs that consume it. The durable
        // occurrence is independently fenced by the original query and execution.
        var observation = selected.active().expiresAt();
        var freeze = boundedDeadline(run.map(MetaScheduledQualityRun::executionDeadline).orElse(observation),
                anchor.expiresAt());
        var deadline = observation.isBefore(freeze) ? observation : freeze;
        return publishSessionless(subject, origin, raw, request, anchor, QueryAcceptance.DEFAULT_RETENTION_MS,
                selected.requireCurrent(), deadline, freeze, selected.workflow());
    }

    ScheduledEvent publishMaterialization(MetaScheduledMaterializationRun run, ExecutionAnchor anchor) {
        var origin = run.origin();
        var holder = run.holder();
        if (!holder.equals(authorities.process().currentProcessFence()) || !origin.queryId().equals(anchor.executionId())) {
            throw new SecurityException("Materialization maintenance process changed");
        }
        var subject = run.subject();
        var raw = run.rawRequest();
        var scoped = SourceIssuerIntentCodec.scopedRequestCommitment(subject, origin, raw);
        var request = new QueryAcceptanceRequest(subject.principal(), origin.key(), scoped, null, false);
        var freeze = boundedDeadline(run.executionDeadline(), anchor.expiresAt());
        var deadline = boundedDeadline(run.observationExpiry(), freeze);
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        return publishSessionless(subject, origin, raw, request, anchor, QueryAcceptance.DEFAULT_RETENTION_MS,
                run::requireHolder, deadline, freeze, workflow);
    }

    ScheduledEvent publishCdc(SourceIssuerIntentCodec.Owner subject, SourceIssuerIntentCodec.ScheduledCdc origin,
            ExecutionAnchor anchor, CoordinatorProcessFence holder, Runnable current) {
        if (!holder.equals(authorities.process().currentProcessFence())
                || !origin.queryId(subject.tenant()).equals(anchor.executionId())) {
            throw new SecurityException("CDC execution process changed");
        }
        var key = origin.key(subject.tenant());
        var scoped = SourceIssuerIntentCodec.scopedRequestCommitment(subject, origin, key);
        var request = new QueryAcceptanceRequest(subject.principal(), key, scoped, null, false);
        var deadline = boundedDeadline(MetaCallDeadline.absoluteAfter(callTimeout), anchor.expiresAt());
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        return publishSessionless(subject, origin, key, request, anchor, QueryAcceptance.DEFAULT_RETENTION_MS,
                current, deadline, anchor.expiresAt(), workflow);
    }

    private ScheduledEvent publishSessionless(SourceIssuerIntentCodec.Owner subject,
            SourceIssuerIntentCodec.QueryOrigin origin, String rawFingerprint, QueryAcceptanceRequest request,
            ExecutionAnchor anchor, long retentionMs, Runnable requireCurrent, Instant deadline,
            Instant freezeDeadline, MetaCallDeadline workflow) {
        requireProcess(() -> authorities.requireReady().accept(workflow));
        var owner = authorities.process().requireOwner(
                anchor, anchor.executionId(), deadline);
        var client = authorities.issuer();
        SourceIssuerIntentCodec.Issuer issuer;
        SourceIssuerIntentCodec.FreezeQuery original;
        SourceIssuerAuthorityClient.AdmissionResult result;
        try {
            var actor = client.currentIssuerActor(deadline, workflow);
            issuer = client.requireIssuerActor(subject, actor, workflow);
            original = new SourceIssuerIntentCodec.FreezeQuery(issuer, anchor.executionId(),
                    origin, rawFingerprint, List.of());
            requireCurrent.run();
            result = client.freeze(original, freezeDeadline, workflow);
        } catch (StatusRuntimeException failure) {
            if (failure.getStatus().getCode() == Status.Code.RESOURCE_EXHAUSTED) throw pendingAcceptance();
            throw failure;
        }
        if (result instanceof SourceIssuerAuthorityClient.Rejected rejected) {
            MetaSqlSessionStore.requireSourceCapacity(rejected.reason());
        }
        if (!(result instanceof SourceIssuerAuthorityClient.VerifiedAdmission frozen)) {
            throw new IllegalStateException("No current Meta admission for the submitted query");
        }
        frozen.requireLive(workflow);
        if (!original.equals(frozen.admission().original())) {
            throw new IllegalStateException("Meta issued a different query admission");
        }
        try {
            var initial = publishInitial(owner, frozen.admission(), request, retentionMs,
                    Optional.empty(), deadline, workflow, requireCurrent);
            return new ScheduledEvent(initial, request, issuer, frozen.admission(), freezeDeadline);
        } catch (StatusRuntimeException failure) {
            switch (failure.getStatus().getCode()) {
                case RESOURCE_EXHAUSTED -> throw pendingAcceptance();
                case UNAVAILABLE, DEADLINE_EXCEEDED -> throw unavailable("publish_transport",
                        SourceAuthorityUnavailable.Reason.UNAVAILABLE,
                        origin instanceof SourceIssuerIntentCodec.Ordinary);
                default -> throw failure;
            }
        } catch (IOException failure) {
            throw new IllegalStateException("Meta query journal event provider I/O failed", failure);
        }
    }

    record InitialQueryEvent(DdlOwner owner, UUID eventId, long timestampMillis,
            String acceptanceSha256, SourceIssuerIntentCodec.Owner subject, Instant admissionExpiry,
            int maximumEventBytes) {
        InitialQueryEvent {
            Objects.requireNonNull(admissionExpiry, "admissionExpiry");
            if (maximumEventBytes <= 0) throw new IllegalArgumentException("Invalid journal event limit");
        }
    }

    /** A historical read needs current membership, never a lease on the original Coordinator. */
    Optional<QueryState> history(String queryId, String principal, String claim) {
        return readHistory(queryId, principal, claim, (accepted, actor, selected) ->
                Optional.of(recordedState(accepted.record())));
    }

    org.pangrova.coordinator.materialization.MaterializationReadPins.Released materializationReaderRetirement(
            org.pangrova.coordinator.materialization.MaterializationReadPins.Query reader) {
        var anchor = reader.anchor();
        return readHistory(anchor.executionId(), reader.principal(), reader.tenant(), (accepted, actor, selection) -> {
            var record = accepted.record();
            var owner = record.owner();
            var workflow = selection.workflow();
            if (!owner.queryId().equals(anchor.executionId()) || !owner.coordinatorId().equals(anchor.ownerId())
                    || !owner.coordinatorIncarnation().equals(anchor.ownerIncarnation())
                    || owner.originalFence() != anchor.fencingToken()
                    || !record.subject().tenant().equals(reader.tenant())
                    || !record.subject().principal().equals(reader.principal())
                    || !record.accepted().acceptanceSha256().equals(reader.acceptanceSha256())
                    || !accepted.executionRetired(workflow).orElse(false) || record.terminal().isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(new org.pangrova.coordinator.materialization.MaterializationReadPins.Released(reader,
                    record.terminal().orElseThrow().eventId(), accepted.appliedRevision(workflow)));
        }).orElseThrow(() -> new IllegalStateException("Original reader terminal drain is not confirmed"));
    }

    static QueryAcceptanceRequest stageRequest(SourceIssuerIntentCodec.Owner subject, QueryAcceptanceRequest request) {
        if (!request.explicitKey() || request.ownerEndpoint() != null
                || !subject.principal().equals(request.principal())) {
            throw new QueryRejectedException("Expected a stable Stage child key without a routing ticket");
        }
        return new QueryAcceptanceRequest(request.principal(), request.idempotencyKeyDigest(),
                SourceIssuerIntentCodec.scopedRequestCommitment(subject, new SourceIssuerIntentCodec.Ordinary(),
                        request.requestFingerprint()));
    }

    /** An old execution id and the stable acceptance key must both be absent before a Stage child may start. */
    Optional<QueryState> stageChild(String tenant, String queryId, QueryAcceptanceRequest request) {
        var subject = new SourceIssuerIntentCodec.Owner(tenant, request.principal());
        var scoped = stageRequest(subject, request);
        var state = readHistory(queryId, request.principal(), tenant, HistoryPurpose.STAGE_CHILD,
                (accepted, actor, selected) -> Optional.of(requireStageChild(
                        accepted.record(), queryId, subject, scoped)));
        if (state.isEmpty() && retainedOrdinary(subject, scoped).isPresent()) {
            throw new QueryRejectedException("Stage child acceptance differs from its execution");
        }
        return state;
    }

    static QueryState requireStageChild(AcceptedRecord record, String id, SourceIssuerIntentCodec.Owner subject,
            QueryAcceptanceRequest request) {
        if (!request.explicitKey() || request.ownerEndpoint() != null || !record.owner().queryId().equals(id)
                || !matchesRequest(record, subject, request) || record.assignmentStatementSha256().isPresent()
                || !record.accepted().acceptanceSha256().equals(QueryJournalIntentCodec.eventAcceptanceSha256(
                        record.sqlAdmissionSha256(), record.accepted().eventId()))) {
            throw new QueryRejectedException("Stage child history does not confirm the original execution");
        }
        return recordedState(record);
    }

    private static String ticket(QueryAcceptanceRequest request) {
        return request.ownerEndpoint() == null ? null : request.ownerEndpoint().routeTicket();
    }

    private static QueryState recordedState(AcceptedRecord record) {
        if (record.terminal().isEmpty()) return QueryState.QUEUED;
        int tag = record.terminal().orElseThrow().state();
        for (var state : TerminalState.values()) {
            if (state.tag() == tag) return QueryState.valueOf(state.name());
        }
        throw new QueryRejectedException("Meta query history is unavailable");
    }

    /** A current tenant grant and exact provider redemption precede every retained profile object read. */
    Optional<QueryAuditRecord> profileHistory(String queryId, QueryAccess access) {
        return terminalEvidence(queryId, access).map(row ->
                row.audit().record(row.owner().tenant(), row.event()));
    }

    /** Project the same authenticated event and immutable owner as the profile, without exposing its SQL. */
    Optional<OwnedFact> lineageHistory(String queryId, QueryAccess access) {
        return terminalEvidence(queryId, access).flatMap(row ->
                row.audit().terminalLineage(queryId, row.owner(), row.event().finalState()));
    }

    private record TerminalEvidence(SourceIssuerIntentCodec.Owner owner,
            org.pangrova.query.api.event.QueryCompletedEvent event, MetaQueryAudit audit) {}

    private Optional<TerminalEvidence> terminalEvidence(String queryId, QueryAccess access) {
        access.requireCurrent();
        var scope = access.tenant().orElseThrow(() -> new SecurityException("Missing tenant-bound profile identity"));
        return readHistory(queryId, access.principal(), scope.tenantId(), HistoryPurpose.TERMINAL_AUDIT,
                (accepted, actor, selected) -> terminalEvidence(accepted, actor, selected, access));
    }

    /** Keep one authorization revision, read horizon and absolute budget across all pages. */
    List<OwnedFact> datasetLineage(Scope caller, QueryAccess access, String dataset, int limit, boolean source) {
        var matches = new MetaDatasetLineage(caller, dataset, limit, source);
        matches.requireAccess(access);
        var selected = authorities.tenants().resolve(caller.principal(), caller.tenantId(), callTimeout);
        var workflow = selected.workflow();
        var deadline = selected.active().expiresAt();
        try {
            var issuer = authorities.issuer().currentIssuerActor(deadline, workflow);
            var provider = authorities.providerJournal();
            var actor = provider.currentProviderActor(deadline, workflow);
            authorities.issuerJournal().forEachTerminalAudit(authorities.issuer(), selected.active(),
                    issuer, provider, actor, workflow, accepted -> {
                        var row = terminalEvidence(accepted, actor, selected, access).orElseThrow();
                        var id = accepted.record().owner().queryId();
                        row.audit().terminalLineage(id, row.owner(), row.event().finalState()).ifPresent(matches::add);
                    });
            authorities.tenants().resolve(caller.principal(), caller.tenantId(),
                    OptionalLong.of(selected.active().authorizationRevision()), deadline, workflow);
            access.requireCurrent();
            return matches.results();
        } catch (StatusRuntimeException | IOException | IllegalStateException | IllegalArgumentException failure) {
            throw new QueryRejectedException("Meta dataset lineage is unavailable");
        }
    }

    private Optional<TerminalEvidence> terminalEvidence(VerifiedAcceptance accepted, VerifiedCurrentActor actor,
            MetaTenantMembership.Selection selected, QueryAccess access) throws IOException {
        var record = accepted.record();
        if (record.terminal().isEmpty()) return Optional.empty();
        access.requireCurrent();
        var workflow = selected.workflow();
        var frames = redeem(accepted, actor, selected);
        var content = transfer.readFrame(frames, true, workflow, () -> {
            access.requireCurrent();
            selected.requireCurrent().run();
            authorities.providerJournal().requireProviderActor(actor, workflow);
        });
        var terminal = MetaQueryReceiptFrame.readTerminal(content,
                QueryJournalIntentCodec.terminalBytes(record));
        var audit = terminal.audit().orElseThrow(
                () -> new QueryRejectedException("Query evidence exceeded the retained frame budget"));
        access.requireCurrent();
        frames.requireLive(workflow);
        var event = audit.completed(record.owner().queryId(), record.subject(), recordedState(record),
                record.accepted().timestampMillis(), record.terminal().orElseThrow().timestampMillis(),
                terminal.outcome());
        return Optional.of(new TerminalEvidence(record.subject(), event, audit));
    }

    private QueryJournalAuthorityClient.VerifiedAcceptedFrame redeem(VerifiedAcceptance accepted,
            VerifiedCurrentActor actor, MetaTenantMembership.Selection selected) throws IOException {
        var result = authorities.providerJournal().redeemAcceptedFrame(
                accepted, actor, selected.active().expiresAt(), selected.workflow());
        if (!(result instanceof QueryJournalAuthorityClient.VerifiedAcceptedFrame frames)) {
            throw new QueryRejectedException("Meta query receipt is unavailable");
        }
        return frames;
    }

    /** No provider I/O or grant follows from a missing phase. Same accepted subject, owner and cut only. */
    record NativeReplay(org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase phase,
            Optional<QueryJournalWrite.Originals> committed) {}

    NativeReplay nativeReplay(WriteQualityRules.Original original, Instant deadline, MetaCallDeadline workflow) throws IOException {
        var issuer=authorities.issuer();var provider=authorities.providerJournal();
        authorities.requireExistingExecution().accept(workflow);
        var actor=provider.currentProviderActor(deadline,workflow);
        var read=authorities.issuerJournal().readQueryHistory(issuer,
                new SourceIssuerIntentCodec.Owner(original.scope().tenant(),original.scope().principal()),original.owner().anchor().executionId(),
                issuer.currentIssuerActor(deadline,workflow),provider,actor,deadline,workflow);
        if(!(read instanceof VerifiedAcceptance accepted)||!accepted.record().owner().equals(historicalOwner(original.owner()))
                ||!accepted.record().accepted().acceptanceSha256().equals(original.acceptanceSha256())) {
            throw new IOException("Original accepted query and actor are unavailable; do not start another write");
        }
        var progress=accepted.originalWriteProgress(workflow).orElseThrow(()->new IOException("No original write custody phase"));
        var phase=progress.getPhase();
        if(phase!=org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.NO_MANAGED_INTENT
                &&!java.util.HexFormat.of().formatHex(progress.getOriginalCommitFingerprint().toByteArray()).equals(original.commitFingerprint())) {
            throw new SecurityException("Native recovery selected a different write");
        }
        if(phase!=org.pangrova.protocol.meta.v1.QueryJournalWriteProgress.Phase.SOURCE_COMMITTED){
            if(accepted.record().terminal().isPresent())throw new IOException("Terminal query has no confirmed native source commit");
            return new NativeReplay(phase,Optional.empty());
        }
        var frames=provider.redeemAcceptedFrame(accepted,actor,deadline,workflow);
        if(!(frames instanceof QueryJournalAuthorityClient.VerifiedAcceptedFrame selected))throw new IOException("Cannot reopen committed frames");
        var verified=verifiedWrite(selected,workflow,()->{authorities.requireExistingExecution().accept(workflow);provider.requireProviderActor(actor,workflow);});
        if(verified.isEmpty())throw new IOException("Committed native write is missing its original redo and proposal");
        var evidence=selected.committedWriteOriginals(workflow).orElseThrow();
        var head=evidence.receipt().committedSourceHead();
        if(head.sourceKind()!=org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_MANAGED_ICEBERG
                ||!head.table().equals(original.scope().tableUuid())||head.expectedRevision()!=original.expectedHeadRevision()
                ||head.committedRevision()!=Math.addExact(original.expectedHeadRevision(),1)
                ||!evidence.receipt().commitFingerprint().equals(original.commitFingerprint()))throw new SecurityException("Wrong native source commit");
        return new NativeReplay(phase,Optional.of(evidence));
    }

    /** A committed CAS can precede its query terminal. Verify both originals before confirming it. */
    Optional<QueryJournalWrite> resolveWrite(WriteQualityRules.Original original, Instant deadline,
            MetaCallDeadline workflow) throws IOException {
        var subject = new SourceIssuerIntentCodec.Owner(original.scope().tenant(), original.scope().principal());
        return resolveWrite(subject, original.owner(), original.acceptanceSha256(), deadline, workflow);
    }

    Optional<QueryJournalWrite> resolveWrite(SourceIssuerIntentCodec.Owner subject, DdlOwner owner,
            String acceptance, Instant deadline, MetaCallDeadline workflow) throws IOException {
        var issuer = authorities.issuer();
        var provider = authorities.providerJournal();
        authorities.requireExistingExecution().accept(workflow);
        var actor = provider.currentProviderActor(deadline, workflow);
        var selected = authorities.issuerJournal().readQueryHistory(issuer, subject,
                owner.anchor().executionId(), issuer.currentIssuerActor(deadline, workflow),
                provider, actor, deadline, workflow);
        if (!(selected instanceof VerifiedAcceptance accepted)
                || !accepted.record().owner().equals(historicalOwner(owner))
                || !accepted.record().accepted().acceptanceSha256().equals(acceptance)
                || accepted.committedWrite(workflow).isEmpty()) {
            return Optional.empty();
        }
        var redeemed = provider.redeemAcceptedFrame(accepted, actor, deadline, workflow);
        if (!(redeemed instanceof QueryJournalAuthorityClient.VerifiedAcceptedFrame frames)) return Optional.empty();
        return verifiedWrite(frames, workflow, () -> {
            authorities.requireExistingExecution().accept(workflow);
            provider.requireProviderActor(actor, workflow);
        });
    }

    /** Recover a specific generated INSERT from both immutable frames and its matching historical source CAS. */
    String foregroundGeneratedReadOwner(SourceIssuerIntentCodec.Owner subject,DdlOwner owner,Instant end,MetaCallDeadline workflow)
            throws IOException {return foregroundReadOwner(subject,owner,end,workflow);}
    String foregroundReadOwner(SourceIssuerIntentCodec.Owner subject,DdlOwner owner,Instant end,MetaCallDeadline workflow)
            throws IOException {
        var provider=authorities.providerJournal();
        var issuer=authorities.issuer();
        authorities.requireExistingExecution().accept(workflow);
        var principal=provider.currentProviderActor(end,workflow);
        var observed=authorities.issuerJournal().readQueryHistory(issuer,subject,owner.anchor().executionId(),
                issuer.currentIssuerActor(end,workflow),provider,principal,end,workflow);
        if (!(observed instanceof VerifiedAcceptance accepted) || !accepted.record().owner().equals(historicalOwner(owner))
                || accepted.record().terminal().isPresent() || accepted.committedWrite(workflow).isPresent()) {
            throw new IOException("No live original generated query reader");
        }
        authorities.requireExistingExecution().accept(workflow);
        return accepted.record().accepted().acceptanceSha256();
    }

    org.pangrova.persistence.query.api.commit.WriteCommitEntry generatedWrite(
            org.pangrova.metastore.client.GeneratedWorkReader reader,
            org.pangrova.metastore.client.GeneratedWorkReader.Scope scope, String query,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var work = reader.original(scope, query, deadline, workflow);
        var issuer = authorities.issuer();
        var provider = authorities.providerJournal();
        authorities.requireExistingExecution().accept(workflow);
        var actor = provider.currentProviderActor(deadline, workflow);
        var subject = new SourceIssuerIntentCodec.Owner(work.tenant(), work.principal());
        var selection = authorities.issuerJournal().readQueryHistory(issuer, subject, query,
                issuer.currentIssuerActor(deadline, workflow), provider, actor, deadline, workflow);
        if (!(selection instanceof VerifiedAcceptance accepted) || !query.equals(accepted.record().owner().queryId())
                || accepted.committedWrite(workflow).isEmpty()) throw new IOException("Original generated write absent");
        var redeemed = provider.redeemAcceptedFrame(accepted, actor, deadline, workflow);
        if (!(redeemed instanceof QueryJournalAuthorityClient.VerifiedAcceptedFrame frames)) {
            throw new IOException("Original generated write frames unavailable");
        }
        var originals = frames.committedWriteOriginals(workflow).orElseThrow();
        var source = originals.receipt().committedSourceHead();
        if (source.sourceKind() != org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_MANAGED_ICEBERG
                || !source.table().equals(work.source().uuid()) || source.committedRevision() != work.source().head()
                || !originals.receipt().commitFingerprint().equals(work.fingerprint())) {
            throw new IOException("Generated source differs from the committed original");
        }
        Runnable current = () -> {
            authorities.requireExistingExecution().accept(workflow);
            provider.requireProviderActor(actor, workflow);
        };
        var redo = transfer.readWrite(frames, originals.redo(), workflow, current);
        var proposal = transfer.readWrite(frames, originals.proposal(), workflow, current);
        MetaWriteFrame.requireOriginals(frames.record(), originals, redo, proposal);
        var owner = frames.record().owner();
        var entry = MetaWriteFrame.readRedo(originals.redo().canonicalEvent().toByteArray(), redo,
                work.fingerprint(), query, owner.coordinatorId(), owner.coordinatorIncarnation(), owner.originalFence()).entry();
        if (!"INSERT".equals(entry.writeMode()) || !work.declaration().equals(
                entry.authorizationReceipt().declaration().generatedColumnsSha256())
                || !work.equals(reader.original(scope, query, deadline, workflow))) throw new IOException("Generated source changed");
        frames.requireLive(workflow);
        current.run();
        // The timestamp remains the original write timestamp; COMMITTED comes only from the selected verified CAS.
        return entry.withState(org.pangrova.persistence.query.api.enums.WriteCommitState.COMMITTED, entry.timestampMs());
    }

    /** Never dispatch: recover the exact elected sidecars of the caller's SQL-committed ordinary INSERT. */
    record HistoricalLance(org.pangrova.metastore.client.QueryJournalWrite.LanceJoin join,
            java.util.List<org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners.WinningSidecar> winners) {
        HistoricalLance { winners = java.util.List.copyOf(winners); }
    }
    Optional<HistoricalLance> historicalLanceSidecars(
            CoordinatorMetaRuntime runtime, org.pangrova.metastore.client.LanceDeclarationClient.Name name,
            org.pangrova.metastore.client.LanceDeclarationClient.Observed expected, String queryId) {
        var fingerprint = expected.parent().orElseThrow().fingerprint();
        return readHistory(queryId, name.principal(), name.tenant(), (accepted, actor, selected) -> {
            var workflow = selected.workflow();
            var deadline = selected.active().expiresAt();
            var declarations = runtime.sourcePublicationAuthority().lanceDeclarations();
            var sourceActor = runtime.sourceActor(deadline);
            // The retained SQL receipt by itself cannot disclose objects after ACL revocation or policy installation.
            var source = declarations.originalMembers(sourceActor, name, expected, deadline, workflow);
            var frames = redeem(accepted, actor, selected);
            var originals = frames.committedWriteOriginals(workflow);
            if (originals.isEmpty()) return Optional.empty();
            var original = originals.orElseThrow();
            var head = original.receipt().committedSourceHead();
            if (head.sourceKind() != org.pangrova.protocol.meta.v1.SourceIntentKind.SOURCE_INTENT_KIND_LANCE_ORDINARY_SLOT
                    || !head.table().equals(expected.uuid()) || head.committedRevision() != expected.revision()
                    || !fingerprint.equals(original.receipt().commitFingerprint())
                    || !queryId.equals(frames.record().owner().queryId())) {
                throw new SecurityException("Original ordinary Lance SQL commit differs");
            }
            var provider = authorities.providerJournal();
            Runnable current = () -> {
                selected.requireCurrent().run();
                provider.requireProviderActor(actor, workflow);
            };
            var checked = MetaWriteFrame.validatedOriginal(frames.record(), original,
                    transfer.readWrite(frames, original.redo(), workflow, current),
                    transfer.readWrite(frames, original.proposal(), workflow, current));
            var entry = checked.entry();
            var join = checked.join().orElseThrow();
            var intent = new org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners.Intent(
                    entry.queryId(), entry.tenantId(), entry.catalogName(), entry.tableName(), entry.ownerId(),
                    entry.ownerIncarnation(), entry.executionFencingToken(), entry.writeMode(), entry.baseSnapshotId(),
                    entry.writeOutputBinding(), entry.fragments());
            var sidecars = org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners.originalSidecars(intent);
            if (join.baseVersion() != entry.baseSnapshotId() || join.rows() != expected.rows()
                    || !join.manifest().revision().equals(expected.parent().orElseThrow().manifest().revision())
                    || join.winners().size() != sidecars.size()
                    || !join.manifest().contentSha256().equals(expected.parent().orElseThrow().manifest().sha256())) {
                throw new SecurityException("Ordinary publication differs from its elected Native redo");
            }
            // The publication canonicalizes stage/partition order. Redo order alone is not a persisted ordering guarantee.
            var ordered = sidecars.stream().sorted(java.util.Comparator
                    .comparingInt((org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners.WinningSidecar w) -> w.attempt().getStageId())
                    .thenComparingInt(w -> w.attempt().getPartitionId())).toList();
            for (int i = 0; i < ordered.size(); i++) {
                var w=ordered.get(i); var stored=join.winners().get(i);
                if (w.rows()!=stored.rows() || !w.object().sha256().equals(stored.transactionSha256())) {
                    throw new SecurityException("Lance winner differs from original joined SDK");
                }
            }
            if (!source.equals(declarations.originalMembers(sourceActor, name, expected, deadline, workflow))) {
                throw new SecurityException("Lance membership changed during historical observation");
            }
            frames.requireLive(workflow);
            current.run();
            return Optional.of(new HistoricalLance(join, ordered));
        });
    }

    /** Retained write observation verifies both durable object frames and the original source CAS. */
    Optional<QueryJournalWrite.Originals> historicalWriteOriginals(String queryId, String principal, String tenant,
            String fingerprint) {
        return readHistory(queryId, principal, tenant, (accepted, actor, selected) -> {
            var workflow = selected.workflow();
            var provider = authorities.providerJournal();
            var frames = redeem(accepted, actor, selected);
            Runnable current = () -> {
                selected.requireCurrent().run();
                provider.requireProviderActor(actor, workflow);
            };
            var verified = verifiedWrite(frames, workflow, current);
            if (verified.isEmpty()) return Optional.empty();
            var originals = frames.committedWriteOriginals(workflow).orElseThrow();
            if (!fingerprint.equals(originals.receipt().commitFingerprint())
                    || !fingerprint.equals(verified.orElseThrow().commitFingerprint())) {
                throw new SecurityException("Historical write differs from the requested original fingerprint");
            }
            return Optional.of(originals);
        });
    }

    private Optional<QueryJournalWrite> verifiedWrite(QueryJournalAuthorityClient.VerifiedAcceptedFrame frames,
            MetaCallDeadline workflow, Runnable current) throws IOException {
        var write = frames.committedWriteOriginals(workflow);
        if (write.isEmpty()) return Optional.empty();
        var originals = write.orElseThrow();
        MetaWriteFrame.requireOriginals(frames.record(), originals,
                transfer.readWrite(frames, originals.redo(), workflow, current),
                transfer.readWrite(frames, originals.proposal(), workflow, current));
        current.run();
        frames.requireLive(workflow);
        return Optional.of(originals.receipt());
    }

    Optional<ReceiptRecovery> recoverReceipt(String queryId, String principal, String claim, String ticket) {
        if (ticket == null || ticket.isBlank()) return Optional.empty();
        return readHistory(queryId, principal, claim, (accepted, actor, selected) -> {
            var workflow = selected.workflow();
            var provider = authorities.providerJournal();
            var frames = redeem(accepted, actor, selected);
            Runnable current = () -> {
                selected.requireCurrent().run();
                provider.requireProviderActor(actor, workflow);
            };
            var record = frames.record();
            var initial = transfer.readFrame(frames, false, workflow, current);
            if (!MetaQueryReceiptFrame.matches(initial, QueryJournalIntentCodec.acceptedBytes(record), ticket)) {
                return Optional.empty();
            }
            boolean retired = accepted.executionRetired(workflow).orElseThrow(
                    () -> new QueryRejectedException("Meta execution retirement evidence is unavailable"));
            if (!retired) {
                return Optional.of(new ReceiptRecovery(null, null));
            }
            verifiedWrite(frames, workflow, current);
            var terminal = transfer.readFrame(frames, true, workflow, current);
            var outcome = MetaQueryReceiptFrame.outcome(terminal, QueryJournalIntentCodec.terminalBytes(record));
            frames.requireLive(workflow);
            return Optional.of(new ReceiptRecovery(recordedState(record).name(), outcome));
        });
    }

    /** Only an authoritative ABSENT permits a first attempt. Pending, closed and expired
     * occurrences cannot be distinguished by an empty public history response. */
    Optional<AcceptedRecord> completedScheduled(String queryId, SourceIssuerIntentCodec.Owner subject,
            QueryAcceptanceRequest request, Optional<ScheduledEvent> original) {
        return readHistory(queryId, subject.principal(), subject.tenant(), HistoryPurpose.SCHEDULED,
                (accepted, actor, selected) -> {
                var record = accepted.record();
                var workflow = selected.workflow();
                requireScheduled(record, queryId, subject, request, original,
                        accepted.executionRetired(workflow).orElse(false));
                var frames = redeem(accepted, actor, selected);
                Runnable current = () -> {
                    selected.requireCurrent().run();
                    authorities.providerJournal().requireProviderActor(actor, workflow);
                };
                var initial = transfer.readFrame(frames, false, workflow, current);
                MetaQueryReceiptFrame.requireUnticketed(initial, QueryJournalIntentCodec.acceptedBytes(record));
                var terminal = transfer.readFrame(frames, true, workflow, current);
                var outcome = MetaQueryReceiptFrame.outcome(terminal, QueryJournalIntentCodec.terminalBytes(record));
                if (outcome.error() != null || outcome.branchSelection() != null
                        || outcome.resultDisposition() != ResultDisposition.UNAVAILABLE) {
                    throw new IOException("Unexpected scheduled query terminal outcome");
                }
                frames.requireLive(workflow);
                return Optional.of(record);
            });
    }

    static void requireScheduled(AcceptedRecord record, String queryId, SourceIssuerIntentCodec.Owner subject,
            QueryAcceptanceRequest request, Optional<ScheduledEvent> original, boolean retired) {
        if (!retired || !record.owner().queryId().equals(queryId)
                || !matchesRequest(record, subject, request) || request.explicitKey() || request.ownerEndpoint() != null
                || record.assignmentStatementSha256().isPresent() || recordedState(record) != QueryState.FINISHED
                || !record.accepted().acceptanceSha256().equals(QueryJournalIntentCodec.eventAcceptanceSha256(
                        record.sqlAdmissionSha256(), record.accepted().eventId()))
                || original.filter(event -> !request.equals(event.request()) || !event.issuer().owner().equals(subject)
                        || !matchesInitial(record, event.initial())).isPresent()) {
            throw new QueryRejectedException("Scheduled query history does not confirm the original execution");
        }
    }

    private static boolean matchesInitial(AcceptedRecord record, InitialQueryEvent binding) {
        var initial = record.accepted();
        return record.owner().equals(historicalOwner(binding.owner()))
                && record.subject().equals(binding.subject())
                && initial.eventId().equals(binding.eventId())
                && initial.timestampMillis() == binding.timestampMillis()
                && initial.acceptanceSha256().equals(binding.acceptanceSha256());
    }

    @FunctionalInterface
    private interface HistoryReader<T> {
        Optional<T> read(VerifiedAcceptance accepted, VerifiedCurrentActor actor,
                MetaTenantMembership.Selection selected) throws IOException;
    }

    @FunctionalInterface
    interface TerminalLookup {
        AcceptanceRead read() throws IOException;
    }

    /** Expiry precludes submission. Only a fresh owner-bound terminal observation can resolve the child. */
    static AcceptanceRead stageObservation(AcceptanceRead original, TerminalLookup terminal) throws IOException {
        if (!(original instanceof QueryJournalAuthorityClient.RetainedCondition condition)
                || condition.condition() != QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_RECEIPT_EXPIRED) {
            return original;
        }
        if (terminal.read() instanceof VerifiedAcceptance observed && observed.record().terminal().isPresent()) {
            return observed;
        }
        // ABSENT here includes a known child without a terminal event. It never permits a new attempt.
        throw new QueryRejectedException("Original Stage child terminal evidence is unavailable");
    }

    private enum HistoryPurpose { RETAINED, SCHEDULED, STAGE_CHILD, TERMINAL_AUDIT }

    private <T> Optional<T> readHistory(String queryId, String principal, String claim, HistoryReader<T> reader) {
        return readHistory(queryId, principal, claim, HistoryPurpose.RETAINED, reader);
    }

    private <T> Optional<T> readHistory(String queryId, String principal, String claim,
            HistoryPurpose purpose, HistoryReader<T> reader) {
        LOG.info("event=meta_journal_history_read queryHash={} purpose={}",
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(queryId), purpose);
        var selected = authorities.tenants().resolve(principal, claim, callTimeout);
        var workflow = selected.workflow();
        var deadline = selected.active().expiresAt();
        var subject = new SourceIssuerIntentCodec.Owner(selected.active().tenant(), principal);
        try {
            var issuer = authorities.issuer().currentIssuerActor(deadline, workflow);
            var provider = authorities.providerJournal();
            var actor = provider.currentProviderActor(deadline, workflow);
            selected.requireCurrent().run();
            var journal = authorities.issuerJournal();
            TerminalLookup terminal = () -> {
                selected.requireCurrent().run();
                return journal.readTerminalAudit(authorities.issuer(), subject, queryId,
                        issuer, provider, actor, deadline, workflow);
            };
            var result = purpose == HistoryPurpose.TERMINAL_AUDIT
                    ? terminal.read()
                    : journal.readQueryHistory(authorities.issuer(), subject, queryId,
                            issuer, provider, actor, deadline, workflow);
            if (purpose == HistoryPurpose.STAGE_CHILD) {
                result = stageObservation(result, terminal);
            }
            selected.requireCurrent().run();
            if (result instanceof QueryJournalAuthorityClient.VerifiedAcceptance accepted) {
                accepted.requireLive(workflow);
                var value = reader.read(accepted, actor, selected);
                selected.requireCurrent().run();
                accepted.requireLive(workflow);
                return value;
            }
            if (result instanceof QueryJournalAuthorityClient.RetainedCondition condition
                    && missingHistory(condition.condition(), purpose != HistoryPurpose.RETAINED)) {
                return Optional.empty();
            }
            throw new QueryRejectedException("Meta query history is unavailable");
        } catch (StatusRuntimeException | IOException | IllegalStateException | IllegalArgumentException failure) {
            throw new QueryRejectedException("Meta query history is unavailable");
        }
    }

    static boolean missingHistory(QueryJournalRetainedCondition condition, boolean requireAbsence) {
        return switch (condition) {
            case QUERY_JOURNAL_RETAINED_ABSENT -> true;
            case QUERY_JOURNAL_RETAINED_NOT_ACCEPTED, QUERY_JOURNAL_RETAINED_RECEIPT_EXPIRED -> !requireAbsence;
            default -> false;
        };
    }

    private Optional<QueryAcceptanceAdmission> replayAccepted(Optional<String> sessionSql,
            SourceIssuerIntentCodec.Owner subject, QueryAcceptanceRequest request, Instant deadline,
            MetaCallDeadline workflow) {
        return replayAccepted(sessionSql, subject, request, deadline, workflow, ignored -> false);
    }

    private Optional<QueryAcceptanceAdmission> replayAccepted(Optional<String> sessionSql,
            SourceIssuerIntentCodec.Owner subject, QueryAcceptanceRequest request, Instant deadline,
            MetaCallDeadline workflow, java.util.function.Predicate<AcceptedRecord> adopt) {
        try {
            var result = readAcceptance(subject, request, deadline, workflow);
            if (result instanceof QueryJournalAuthorityClient.VerifiedAcceptance accepted) {
                accepted.requireLive(workflow);
                var record = accepted.record();
                var assignment = sessionSql.flatMap(sql ->
                        assignmentStatementSha256(sql, record.sqlAdmissionSha256()));
                if (!matchesRequest(record, subject, request)
                        || !record.assignmentStatementSha256().equals(assignment)) {
                    throw new IdempotencyConflictException();
                }
                // Replacing a departed address is legal only after this process acquired the
                // exact accepted read under its successor fence. Never reroute an ordinary replay.
                boolean adopted = sessionSql.isEmpty() && record.terminal().isEmpty() && record.explicitKey()
                        && adopt.test(record);
                Optional<QueryOwnerEndpoint> route = adopted
                        ? Optional.of(recoveryOwner(workflow)) : replayOwner(record.terminal()
                                .flatMap(QueryJournalAcceptedRecordCodec.TerminalEvent::successor)
                                .orElse(record.owner()), deadline, workflow);
                var endpoint = route.orElseThrow(() -> sessionSql.isEmpty()
                                ? new QueryRejectedException("Original Meta query owner is unavailable")
                                : new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
                accepted.requireLive(workflow);
                var receipt = new QuerySubmissionResult(record.owner().queryId(), QueryState.QUEUED,
                        ResultDisposition.PENDING, null, List.of(), null, endpoint);
                return Optional.of(new QueryAcceptanceAdmission(false, new QueryAcceptance(
                        request.principal(), request.idempotencyKeyDigest(), request.requestFingerprint(),
                        receipt, record.retentionMillis())));
            }
            if (result instanceof QueryJournalAuthorityClient.RetainedCondition condition) {
                var value = condition.condition();
                if (value == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_ABSENT) {
                    return Optional.empty();
                }
                if (value == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_CONFLICT
                        || value == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_NOT_ACCEPTED) {
                    throw new IdempotencyConflictException();
                }
                if (sessionSql.isEmpty()
                        && value == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_PENDING_HELD) {
                    throw pendingAcceptance();
                }
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            var unavailable = (QueryJournalAuthorityClient.Unavailable) result;
            throw unavailable("read_acceptance", unavailable.reason(), sessionSql.isEmpty());
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code == Status.Code.RESOURCE_EXHAUSTED) throw pendingAcceptance();
            if (code == Status.Code.PERMISSION_DENIED || code == Status.Code.UNAUTHENTICATED) {
                LOG.warn("event=meta_query_journal_replay_denied principal={} code={}", subject.principal(), code);
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            if (code == Status.Code.DATA_LOSS || code == Status.Code.INVALID_ARGUMENT) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            throw unavailable("read_acceptance_transport",
                    SourceAuthorityUnavailable.Reason.UNAVAILABLE, sessionSql.isEmpty());
        } catch (IOException failure) {
            throw new IllegalStateException("Meta query journal retained read failed", failure);
        }
    }

    private static RuntimeException unavailable(String step, SourceAuthorityUnavailable.Reason reason,
            boolean ordinary) {
        LOG.warn("event=meta_query_journal_step_unavailable step={} reason={}", step, reason);
        boolean dependencyFailure = switch (reason) {
            case UNAVAILABLE, DEADLINE, NO_QUORUM, STALE_ROUTE, CLOCK_REGRESSION, ARCHIVE_UNAVAILABLE -> true;
            default -> false;
        };
        if (reason == SourceAuthorityUnavailable.Reason.CAPACITY || ordinary && dependencyFailure) {
            return pendingAcceptance();
        }
        return new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
    }

    private static QueryRejectedException pendingAcceptance() {
        // A lost reply can follow a durable mutation. Never report a missing session or imply absence.
        return new QueryRejectedException("Meta query acceptance could not be confirmed");
    }

    private static void requireProcess(Runnable requireLease) {
        try {
            requireLease.run();
        } catch (IllegalStateException unavailable) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
    }

    // A retained record has no HTTP coordinates. Resolve the exact original process under
    // its retained certificate and enrollment. Never borrow the submitter's address or ticket.
    private Optional<QueryOwnerEndpoint> replayOwner(HistoricalOwner original, Instant deadline,
            MetaCallDeadline workflow) {
        var process = authorities.process();
        try {
            var fence = process.currentProcessFence();
            var identity = fence.getIdentity();
            if (!fence.hasGeneration() || fence.getGeneration() == 0 || !fence.hasToken() || fence.getToken() <= 0) {
                return Optional.empty();
            }
            QueryOwnerEndpoint endpoint;
            if (original.coordinatorId().equals(identity.getCoordinatorId())) {
                if (!original.coordinatorIncarnation().equals(identity.getIncarnation())) return Optional.empty();
                Instant remaining = Instant.now().plusNanos(workflow.remainingNanos()).truncatedTo(ChronoUnit.MICROS);
                var selected = process.readEnrollment(remaining.isBefore(deadline) ? remaining : deadline);
                if (!selected.hasIdentity() || !selected.getIdentity().equals(identity)
                        || !selected.hasEnrollmentRevision()
                        || selected.getEnrollmentRevision() != original.originalEnrollmentRevision()
                        || !original.originalCertificateSha256().equals(
                                HexFormat.of().formatHex(selected.getCertificateSha256().toByteArray()))) {
                    return Optional.empty();
                }
                endpoint = authorities.readyOwner().apply(workflow);
            } else {
                var target = new ExecutionProcess(original.coordinatorId(), original.coordinatorIncarnation());
                var peer = authorities.peers().read(fence, target, deadline, workflow);
                workflow.limit(peer.expiresAt());
                if (peer.enrollmentRevision() != original.originalEnrollmentRevision()
                        || !original.originalCertificateSha256().equals(peer.certificateSha256())) {
                    return Optional.empty();
                }
                endpoint = peer.owner();
            }
            authorities.requireReady().accept(workflow);
            if (endpoint == null || endpoint.routeTicket() != null
                    || !endpoint.coordinatorId().equals(original.coordinatorId())
                    || !endpoint.incarnation().equals(original.coordinatorIncarnation())
                    || !fence.equals(process.currentProcessFence())) {
                return Optional.empty();
            }
            workflow.requireLive();
            return Optional.of(endpoint);
        } catch (IllegalStateException unavailable) {
            return Optional.empty();
        }
    }

    private QueryOwnerEndpoint recoveryOwner(MetaCallDeadline workflow) {
        var process = authorities.process();
        var fence = process.currentProcessFence();
        authorities.requireReady().accept(workflow);
        var route = authorities.readyOwner().apply(workflow);
        if (route == null || route.routeTicket() != null
                || !route.coordinatorId().equals(fence.getIdentity().getCoordinatorId())
                || !route.incarnation().equals(fence.getIdentity().getIncarnation())
                || !fence.equals(process.currentProcessFence())) {
            throw new IllegalStateException("Original query successor changed during routing");
        }
        workflow.requireLive();
        return route;
    }

    private QueryJournalAuthorityClient.AcceptanceRead readAcceptance(SourceIssuerIntentCodec.Owner subject,
            QueryAcceptanceRequest request, Instant deadline, MetaCallDeadline workflow) throws IOException {
        var issuer = authorities.issuer().currentIssuerActor(deadline, workflow);
        var provider = authorities.providerJournal();
        var actor = provider.currentProviderActor(deadline, workflow);
        return authorities.issuerJournal().readAcceptance(authorities.issuer(), subject,
                request.idempotencyKeyDigest(), request.requestFingerprint(),
                issuer, provider, actor, deadline, workflow);
    }

    private static boolean matchesRequest(AcceptedRecord record, SourceIssuerIntentCodec.Owner subject,
            QueryAcceptanceRequest request) {
        return record.subject().equals(subject) && request.principal().equals(subject.principal())
                && record.originalKeySha256().equals(request.idempotencyKeyDigest())
                && record.originalScopedRequestSha256().equals(request.requestFingerprint())
                && record.explicitKey() == request.explicitKey();
    }

    private static Optional<String> assignmentStatementSha256(String sql, String admissionSha256) {
        try {
            var statement = new AntlrSqlParser().parse(sql);
            if (!(statement instanceof SetSessionStatement set) || !set.stringLiteral()) {
                return Optional.empty();
            }
            String name = SqlSessionProperties.canonicalName(set.propertyName());
            String value = SqlSessionProperties.requireValue(name, set.value());
            PropertyName propertyName = switch (name) {
                case "catalog" -> PropertyName.CATALOG;
                case "schema" -> PropertyName.SCHEMA;
                case "timezone" -> PropertyName.TIMEZONE;
                case "locale" -> PropertyName.LOCALE;
                default -> throw new IllegalArgumentException("Unsupported durable SQL session property");
            };
            Property property = new Property(propertyName, value);
            return Optional.of(SourceIssuerIntentCodec.assignmentStatementCommitment(
                    admissionSha256, property));
        } catch (RuntimeException notExactSet) {
            return Optional.empty();
        }
    }

    private static Instant boundedDeadline(Instant deadline, Instant... expirations) {
        for (Instant expiry : expirations) {
            Instant limit = expiry.minusNanos(1_000).truncatedTo(ChronoUnit.MICROS);
            if (limit.isBefore(deadline)) deadline = limit;
        }
        if (!deadline.isAfter(Instant.now())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        return deadline;
    }

    /** Re-read the signed original before admitting only the retained exchange consumers. */
    String joinedCommitment(ExecutionAnchor grant, QueryAcceptanceRequest request,
            SourceIssuerIntentCodec.Owner subject, UUID admission) {
        var deadline = boundedDeadline(MetaCallDeadline.absoluteAfter(callTimeout), grant.expiresAt());
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        requireProcess(() -> authorities.requireExistingExecution().accept(workflow));
        var process = authorities.process();
        var fence = process.currentProcessFence();
        process.requireOwner(grant, grant.executionId(), deadline);
        try {
            var accepted = joinedAcceptance(grant, request, subject, admission, deadline, workflow);
            if (accepted.record().terminal().isPresent() || !fence.equals(process.currentProcessFence())) {
                throw new IllegalStateException("Original read no longer admits recovered tasks");
            }
            return accepted.record().accepted().acceptanceSha256();
        } catch (IOException failure) {
            throw new IllegalStateException("Original read acceptance is unavailable", failure);
        }
    }

    private QueryJournalAuthorityClient.VerifiedAcceptance joinedAcceptance(ExecutionAnchor grant,
            QueryAcceptanceRequest request, SourceIssuerIntentCodec.Owner subject, UUID admission,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var read = readAcceptance(subject, request, deadline, workflow);
        if (!(read instanceof QueryJournalAuthorityClient.VerifiedAcceptance accepted)) {
            throw new IllegalStateException("Original read acceptance is unavailable");
        }
        accepted.requireLive(workflow);
        var record = accepted.record();
        if (!request.explicitKey() || !matchesRequest(record, subject, request)
                || !record.owner().queryId().equals(grant.executionId())
                || record.assignmentStatementSha256().isPresent()
                || !record.accepted().eventId().equals(admission)
                || record.owner().originalFence() >= grant.fencingToken()
                || !record.accepted().acceptanceSha256().equals(QueryJournalIntentCodec.eventAcceptanceSha256(
                        record.sqlAdmissionSha256(), admission))) {
            throw new IllegalStateException("Original read acceptance differs from the successor");
        }
        return accepted;
    }

    /** The acceptance continues to identify its initial owner. Only the terminal frame belongs to the
     * adopted successor, under the same authenticated request and original acceptance commitment. */
    void joinedTerminal(ExecutionAnchor grant, QueryAcceptanceRequest request,
            SourceIssuerIntentCodec.Owner subject, UUID admission,
            org.pangrova.query.api.journal.QueryStateEvent event, MetaQueryAudit audit, ReservationAttempt attempt) {
        var deadline = boundedDeadline(MetaCallDeadline.absoluteAfter(callTimeout), grant.expiresAt());
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        requireProcess(() -> authorities.requireExistingExecution().accept(workflow));
        var process = authorities.process();
        var fence = process.currentProcessFence();
        var owner = process.requireOwner(grant, event.queryId(), deadline);
        try {
            var accepted = joinedAcceptance(grant, request, subject, admission, deadline, workflow);
            if (!fence.equals(process.currentProcessFence())) {
                throw new IllegalStateException("Original read successor changed");
            }
            var record = accepted.record();
            var state = TerminalState.valueOf(event.state());
            var fields = new TerminalFields(owner, state, event.context().eventId(),
                    event.context().timestampMs(), record.accepted().acceptanceSha256());
            var content = MetaQueryReceiptFrame.forPublication(fields, event.terminalOutcome(), audit,
                    accepted.maximumEventBytes(workflow));
            if (attempt.dispatched() || record.terminal().isPresent()) {
                var confirmed = record.terminal().orElseThrow(
                        () -> new IllegalStateException("Successor terminal remains unconfirmed"));
                if (!confirmed.successor().filter(historicalOwner(owner)::equals).isPresent()
                        || confirmed.state() != state.tag() || !confirmed.eventId().equals(fields.eventId())
                        || confirmed.timestampMillis() != fields.timestampMillis()) {
                    throw new IllegalStateException("Original result terminal differs from its successor");
                }
                transfer.requireReference(fields, content, confirmed.reference());
                accepted.requireLive(workflow);
                return;
            }
            transfer.publishTerminal(fields, content, deadline, workflow, attempt);
        } catch (IOException failure) {
            throw new IllegalStateException("Original read terminal transfer failed", failure);
        }
    }

    /** A renewed lease can bound new work. It cannot replace the accepted execution or its original process. */
    void terminal(InitialQueryEvent binding, ExecutionAnchor current, TerminalState state, UUID eventId,
            long timestampMillis, QueryTerminalOutcome outcome, MetaQueryAudit audit, ReservationAttempt attempt) {
        var original = binding.owner();
        var deadline = boundedDeadline(MetaCallDeadline.absoluteAfter(callTimeout), current.expiresAt());
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        requireProcess(() -> authorities.requireExistingExecution().accept(workflow));
        var process = authorities.process();
        var fence = process.currentProcessFence();
        var selected = process.requireOwner(current, original.anchor().executionId(), deadline);
        if (!fence.equals(process.currentProcessFence())
                || !historicalOwner(original).equals(historicalOwner(selected))
                || !original.anchor().acquiredAt().equals(current.acquiredAt())) {
            throw new IllegalStateException("Meta query journal terminal owner differs from the original execution");
        }
        var fields = new TerminalFields(original, state, eventId, timestampMillis, binding.acceptanceSha256());
        try {
            var content = MetaQueryReceiptFrame.forPublication(fields, outcome, audit, binding.maximumEventBytes());
            transfer.publishTerminal(fields, content, deadline, workflow, attempt);
        } catch (MetaQueryJournalTransfer.StepUnavailable failure) {
            throw unavailable(failure.getMessage(), failure.reason(), false);
        } catch (IOException failure) {
            throw new IllegalStateException("Meta query journal terminal provider I/O failed", failure);
        }
    }

    private static HistoricalOwner historicalOwner(DdlOwner owner) {
        var anchor = owner.anchor();
        return new HistoricalOwner(anchor.executionId(), anchor.ownerId(), anchor.ownerIncarnation(),
                anchor.fencingToken(), owner.coordinatorCertificate(), owner.enrollmentRevision());
    }

    /** After an uncertain result only the retained original pair can confirm publication. */
    void confirmTerminal(InitialQueryEvent binding, QueryAcceptanceRequest request,
            TerminalState state, UUID eventId, long timestampMillis, QueryTerminalOutcome outcome,
            MetaQueryAudit audit) {
        try {
            var deadline = MetaCallDeadline.absoluteAfter(callTimeout);
            var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
            var read = readAcceptance(binding.subject(), request, deadline, workflow);
            if (!(read instanceof QueryJournalAuthorityClient.VerifiedAcceptance accepted)) {
                throw new IllegalStateException("Meta query journal original acceptance is unavailable");
            }
            accepted.requireLive(workflow);
            var record = accepted.record();
            var initial = record.accepted();
            if (!matchesRequest(record, binding.subject(), request)
                    || !matchesInitial(record, binding)
                    || !initial.acceptanceSha256().equals(QueryJournalIntentCodec.eventAcceptanceSha256(
                            record.sqlAdmissionSha256(), binding.eventId()))) {
                throw new IllegalStateException("Meta query journal original acceptance differs");
            }
            var terminal = record.terminal().orElseThrow(
                    () -> new IllegalStateException("Meta query journal terminal event remains unconfirmed"));
            if (terminal.successor().isPresent() || terminal.state() != state.tag() || !terminal.eventId().equals(eventId)
                    || terminal.timestampMillis() != timestampMillis) {
                throw new IllegalStateException("Meta query journal terminal event differs");
            }
            var fields = new EventFields(binding.owner(), binding.subject(), record.originalKeySha256(),
                    record.originalScopedRequestSha256(), record.sqlAdmissionSha256(),
                    record.assignmentStatementSha256(), record.explicitKey(), record.retentionMillis(),
                    binding.eventId(), binding.timestampMillis(), binding.acceptanceSha256());
            transfer.requireReference(fields, MetaQueryReceiptFrame.initial(fields, ticket(request)),
                    initial.reference());
            var last = new TerminalFields(binding.owner(), state, eventId, timestampMillis, binding.acceptanceSha256());
            var content = MetaQueryReceiptFrame.forPublication(last, outcome, audit, binding.maximumEventBytes());
            transfer.requireReference(last, content, terminal.reference());
            accepted.requireLive(workflow);
        } catch (IOException | IllegalArgumentException | StatusRuntimeException failure) {
            throw new IllegalStateException("Meta query journal terminal event cannot be confirmed", failure);
        }
    }
}
