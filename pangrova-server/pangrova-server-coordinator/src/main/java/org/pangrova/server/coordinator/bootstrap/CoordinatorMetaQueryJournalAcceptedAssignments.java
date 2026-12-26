package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.client.query.SqlSessionProperties;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.enums.StorageType;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
import org.pangrova.metastore.client.QueryJournalAuthorityClient.VerifiedTransfer;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.QueryJournalIntentCodec.Draft;
import org.pangrova.metastore.client.QueryJournalIntentCodec.EventFields;
import org.pangrova.metastore.client.QueryJournalIntentCodec.ProviderActor;
import org.pangrova.metastore.client.QueryJournalIntentCodec.Selector;
import org.pangrova.metastore.client.SourceAuthorityActorClient;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FrozenAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.parser.api.ast.SetSessionStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.QueryJournalProviderPolicyObservation;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPhase;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPurpose;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Meta-backed accepted-assignment authority for explicitly admitted SQL
 * session queries. It freezes the exact queried session revision through the
 * dedicated AuthenticationIssuer source channel, drives the original
 * QueryJournal reserve/START/ACK/VERIFY/commit chronology through the
 * dedicated QueryJournalProvider channel and the configured immutable object
 * route, and returns the exact durable acceptance. Missing or unavailable
 * prerequisites fail closed; no local or JDBC acceptance is substituted.
 */
final class CoordinatorMetaQueryJournalAcceptedAssignments {
    private static final Logger LOG = LoggerFactory.getLogger(
            CoordinatorMetaQueryJournalAcceptedAssignments.class);
    private static final Duration DEFAULT_CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(10);
    private static final String CONTENT_TYPE = "application/json";

    /** Exact selected channels/roles; never an inferred or fallback authority. */
    record Authorities(CoordinatorMetaSqlSessionAdmission.ProcessAuthority process, Runnable requireLive,
            MetaRoute sourceRoute, SourceIssuerAuthorityClient issuer,
            QueryJournalAuthorityClient coordinatorJournal, QueryJournalAuthorityClient issuerJournal,
            QueryJournalAuthorityClient providerJournal) {
        Authorities {
            Objects.requireNonNull(process, "process");
            Objects.requireNonNull(requireLive, "requireLive");
            Objects.requireNonNull(sourceRoute, "sourceRoute");
            Objects.requireNonNull(issuer, "issuer");
            Objects.requireNonNull(coordinatorJournal, "coordinatorJournal");
            Objects.requireNonNull(issuerJournal, "issuerJournal");
            Objects.requireNonNull(providerJournal, "providerJournal");
        }
    }

    private final Authorities authorities;
    private final ObjectLocation location;
    private final ObjectStoreAccessorProvider accessorProvider;
    private final Duration callTimeout;

    CoordinatorMetaQueryJournalAcceptedAssignments(CoordinatorMetaRuntime runtime,
            ObjectLocation location, ObjectStoreAccessorProvider accessorProvider) {
        this(forRuntime(runtime, location, accessorProvider), location, accessorProvider,
                DEFAULT_CALL_TIMEOUT);
    }

    CoordinatorMetaQueryJournalAcceptedAssignments(Authorities authorities,
            ObjectLocation location, ObjectStoreAccessorProvider accessorProvider, Duration callTimeout) {
        this.authorities = Objects.requireNonNull(authorities, "authorities");
        this.location = Objects.requireNonNull(location, "location");
        this.accessorProvider = Objects.requireNonNull(accessorProvider, "accessorProvider");
        this.callTimeout = Objects.requireNonNull(callTimeout, "callTimeout");
        if (callTimeout.isZero() || callTimeout.isNegative() || callTimeout.compareTo(MAX_CALL_TIMEOUT) > 0) {
            throw new IllegalArgumentException("Invalid Meta query journal call timeout");
        }
        if (location.profile().type() != StorageType.S3 && location.profile().type() != StorageType.OSS) {
            throw new IllegalArgumentException("Meta query journal provider requires exact versioned S3 or OSS");
        }
        if (accessorProvider.storageType() != location.profile().type()) {
            throw new IllegalArgumentException(
                    "Meta query journal accessor differs from its configured provider route");
        }
    }

    static Authorities forRuntime(CoordinatorMetaRuntime runtime,
            ObjectLocation location, ObjectStoreAccessorProvider accessorProvider) {
        Objects.requireNonNull(runtime, "runtime");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(accessorProvider, "accessorProvider");
        return new Authorities(CoordinatorMetaSqlSessionAdmission.processAuthority(runtime),
                runtime::requireLive, runtime.sourceRoute(), runtime.sourceIssuerAuthority(),
                runtime.coordinatorQueryJournalAuthority(), runtime.issuerQueryJournalAuthority(),
                runtime.queryJournalProviderAuthority());
    }

    /** Accepts or exactly replays one already-admitted SQL session query. */
    QueryAcceptanceAdmission accept(String queryId, String sql, QuerySession session,
            QueryAcceptanceRequest request, long retentionMs, ExecutionAnchor anchor) {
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
        if (!request.principal().equals(owner.principal())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        authorities.requireLive().run();
        Instant deadline = MetaCallDeadline.absoluteAfter(callTimeout);
        if (request.explicitKey()) {
            Optional<QueryAcceptanceAdmission> replay = replayAccepted(sql,
                    new SourceIssuerIntentCodec.Owner(owner.tenantId(), owner.principal()),
                    request, deadline);
            if (replay.isPresent()) {
                return replay.orElseThrow();
            }
        }
        return commitNew(queryId, sql, session, admitted, request, retentionMs, anchor, deadline);
    }

    /**
     * Reopens one exact retained Meta acceptance for an explicit idempotency key
     * before any new session revision is frozen. This is the durable replay path
     * when a local acceptance projection was lost across restart.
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
        authorities.requireLive().run();
        Instant deadline = MetaCallDeadline.absoluteAfter(callTimeout);
        return replayAccepted(sql,
                new SourceIssuerIntentCodec.Owner(session.tenantId(), request.principal()),
                request, deadline).map(QueryAcceptanceAdmission::acceptance);
    }

    private QueryAcceptanceAdmission commitNew(String queryId, String sql, QuerySession session,
            SqlSessionAdmission admitted, QueryAcceptanceRequest request, long retentionMs,
            ExecutionAnchor anchor, Instant deadline) {
        try {
            var issuerClient = authorities.issuer();
            var issuer = CoordinatorMetaSqlSessionAdmission.issuerClient(issuerClient);
            var issued = CoordinatorMetaSqlSessionAdmission.admitted(
                    authorities.process(), issuer, session, anchor,
                    queryId, admitted.state().selection(), admitted.state().owner(),
                    admitted.rawRequestFingerprint(), admitted.effectiveProperties(), deadline);
            var frozen = issued.admission();
            Instant journalDeadline = boundedDeadline(frozen, anchor, callTimeout);
            UUID eventId = UUID.randomUUID();
            var fields = new EventFields(issued.ddlOwner(), new SourceIssuerIntentCodec.Owner(
                    admitted.state().owner().tenantId(), admitted.state().owner().principal()),
                    request.idempotencyKeyDigest(), admitted.scopedRequestFingerprint(),
                    frozen.admissionSha256(), assignmentStatementSha256(sql, frozen.admissionSha256()),
                    request.explicitKey(), retentionMs, eventId, frozen.admittedAt().toEpochMilli(),
                    QueryJournalIntentCodec.eventAcceptanceSha256(frozen.admissionSha256(), eventId));
            byte[] content = fields.canonicalBytes();
            ObjectTarget target = QueryJournalIntentCodec.providerTarget(location.baseKey(),
                    location.revisionScopeSha256(), location.profile().type(), queryId, eventId, content);
            Draft draft = fields.withTarget(target);
            Selector selector = draft.selector();
            String prefix = location.baseKey() + "/";
            String key = target.target().objectKey();
            if (!key.startsWith(prefix)) {
                throw new IllegalStateException("Meta query journal target is outside the configured root");
            }
            String path = key.substring(prefix.length());
            ObjectStoreAccessor accessor = accessorProvider.accessor(location.profile());
            var intent = ReservedObjectTransfer.preflight(accessor, location, path,
                    content.length, target.contentSha256());
            if (!intent.target().equals(target.target())) {
                throw new IllegalStateException("Meta query journal target differs from configured route");
            }
            var coordinator = authorities.coordinatorJournal();
            reserve(coordinator, draft, journalDeadline);
            var provider = authorities.providerJournal();
            MetaCallDeadline providerWorkflow = MetaCallDeadline.start(journalDeadline, MAX_CALL_TIMEOUT);
            SourceAuthorityActorClient.VerifiedCurrentActor actorProof =
                    provider.currentProviderActor(journalDeadline, providerWorkflow);
            ProviderActor providerActor = provider.requireProviderActor(actorProof, providerWorkflow);
            var transfer = readTransfer(provider, selector, draft, journalDeadline, providerWorkflow);
            if (transfer.observation().getPhase() != QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_RESERVED) {
                throw new IllegalStateException("Meta query journal transfer is not reserved");
            }
            Instant startDeadline = startDeadline(transfer, journalDeadline, Instant.now());
            String startSha = start(provider, selector, actorProof, providerActor, transfer,
                    startDeadline, providerWorkflow);
            authorities.requireLive().run();
            provider.requireProviderActor(actorProof, providerWorkflow);
            var revision = ReservedObjectTransfer.putOriginal(accessor, location, path, intent.target(),
                    new ByteArrayInputStream(content), CONTENT_TYPE,
                    Duration.ofNanos(transfer.remainingNanos(providerWorkflow)));
            var original = new ObjectRef(revision, target.contentSha256());
            long acknowledged = acknowledge(provider, selector, providerActor, target, original, startSha);

            authorities.requireLive().run();
            Instant verifyDeadline = boundedDeadline(frozen, anchor, callTimeout);
            var verification = MetaCallDeadline.start(verifyDeadline, MAX_CALL_TIMEOUT);
            var selected = readTransfer(provider, selector, draft, verifyDeadline, verification);
            selected.requirePhysicalVerification(verification);
            var observation = selected.observation();
            if (observation.getPrimaryRevision() != acknowledged
                    || !selected.acknowledged().orElseThrow().equals(original)
                    || !observation.getOriginalStartSha256().equals(
                            ByteString.copyFrom(HexFormat.of().parseHex(startSha)))
                    || !observation.getProviderPolicy().equals(transfer.observation().getProviderPolicy())) {
                throw new IllegalStateException("Meta query journal ACK does not match the original transfer");
            }
            Instant expiry = decode(observation.getObservationExpiresAt());
            verification.limit(expiry);
            verifyContent(accessor, selected, original, verification);
            verify(provider, selector, providerActor, target, original, startSha, expiry, verification);
            commit(coordinator, selector, issued.ddlOwner(), frozen, anchor);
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
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        } catch (RuntimeException failure) {
            LOG.warn("event=meta_query_journal_acceptance_failed queryId={} error={}",
                    queryId, failure.getMessage());
            throw failure;
        }
    }

    private Optional<QueryAcceptanceAdmission> replayAccepted(String sql,
            SourceIssuerIntentCodec.Owner subject, QueryAcceptanceRequest request, Instant deadline) {
        var issuerClient = authorities.issuer();
        var issuerJournal = authorities.issuerJournal();
        var providerJournal = authorities.providerJournal();
        MetaCallDeadline workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        try {
            var issuerActor = issuerClient.currentIssuerActor(deadline, workflow);
            var providerActor = providerJournal.currentProviderActor(deadline, workflow);
            var result = issuerJournal.readAcceptance(authorities.sourceRoute(), subject,
                    request.idempotencyKeyDigest(), request.requestFingerprint(),
                    issuerActor, providerJournal, providerActor, deadline, workflow);
            if (result instanceof QueryJournalAuthorityClient.VerifiedAcceptance accepted) {
                accepted.requireLive(workflow);
                var record = accepted.record();
                if (!record.subject().tenant().equals(subject.tenant())
                        || !record.subject().principal().equals(subject.principal())
                        || !record.originalKeySha256().equals(request.idempotencyKeyDigest())
                        || !record.originalScopedRequestSha256().equals(request.requestFingerprint())
                        || record.explicitKey() != request.explicitKey()
                        || !record.assignmentStatementSha256().equals(
                                assignmentStatementSha256(sql, record.sqlAdmissionSha256()))) {
                    throw new IdempotencyConflictException();
                }
                var receipt = new QuerySubmissionResult(record.owner().queryId(), QueryState.QUEUED,
                        ResultDisposition.PENDING, null, List.of(), null, request.ownerEndpoint());
                return Optional.of(new QueryAcceptanceAdmission(false, new QueryAcceptance(
                        request.principal(), request.idempotencyKeyDigest(), request.requestFingerprint(),
                        receipt, record.retentionMillis())));
            }
            if (result instanceof QueryJournalAuthorityClient.RetainedCondition condition) {
                var value = condition.condition();
                if (value == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_ABSENT) {
                    return Optional.empty();
                }
                if (value == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_CONFLICT) {
                    throw new IdempotencyConflictException();
                }
                if (value == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_PENDING_HELD
                        || value == QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_RECEIPT_EXPIRED) {
                    throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
                }
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            var unavailable = (QueryJournalAuthorityClient.Unavailable) result;
            if (unavailable.reason() == SourceAuthorityUnavailable.Reason.CAPACITY) {
                throw new SqlSessionException(SqlSessionFailureReason.ACTIVE_QUOTA);
            }
            throw unavailable("read_acceptance", unavailable.reason());
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code == Status.Code.PERMISSION_DENIED || code == Status.Code.UNAUTHENTICATED) {
                LOG.warn("event=meta_query_journal_replay_denied principal={} code={}", subject.principal(), code);
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            if (code == Status.Code.DATA_LOSS || code == Status.Code.INVALID_ARGUMENT) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            throw unavailable("read_acceptance_transport", SourceAuthorityUnavailable.Reason.UNAVAILABLE);
        } catch (IOException failure) {
            throw new IllegalStateException("Meta query journal retained read failed", failure);
        }
    }

    private void reserve(QueryJournalAuthorityClient coordinator, Draft draft, Instant deadline) {
        MetaCallDeadline workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        var result = coordinator.mutate(QueryJournalIntentCodec.reserve(draft, deadline), workflow);
        if (result instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable("reserve", unavailable.reason());
        }
        if (!(result instanceof QueryJournalAuthorityClient.Committed)) {
            throw new IllegalStateException("Meta query journal reserve entered provider I/O unexpectedly");
        }
    }

    private VerifiedTransfer readTransfer(QueryJournalAuthorityClient provider, Selector selector,
            Draft draft, Instant deadline, MetaCallDeadline workflow) {
        QueryJournalAuthorityClient.TransferRead read;
        try {
            read = provider.readTransfer(selector, false,
                    QueryJournalTransferPurpose.QUERY_JOURNAL_TRANSFER_LIVE_ORIGINAL_OWNER,
                    deadline, workflow);
        } catch (IOException failure) {
            throw new IllegalStateException("Meta query journal transfer read failed", failure);
        }
        if (read instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable("transfer read", unavailable.reason());
        }
        if (!(read instanceof VerifiedTransfer verified)) {
            throw new IllegalStateException("Meta query journal transfer read has no verified value");
        }
        verified.requireLive(workflow);
        if (!verified.exactTarget().equals(draft.target())) {
            throw new IllegalStateException("Meta query journal transfer target differs from configured route");
        }
        var observation = verified.observation();
        if (!observation.getOriginalEventAcceptanceSha256().equals(
                ByteString.copyFrom(HexFormat.of().parseHex(draft.acceptanceSha256())))) {
            throw new IllegalStateException("Meta query journal transfer differs from original event");
        }
        validatePolicy(observation.getProviderPolicy(), draft.target().target().sizeBytes());
        if (!observation.hasOriginalLiveValidThrough()
                || !decode(observation.getOriginalLiveValidThrough()).isAfter(Instant.now())) {
            throw new IllegalStateException("Meta query journal transfer live window expired");
        }
        return verified;
    }

    private void validatePolicy(QueryJournalProviderPolicyObservation policy, long contentLength) {
        RootScopeArchivePolicy.Provider provider = switch (location.profile().type()) {
            case S3 -> RootScopeArchivePolicy.Provider.S3;
            case OSS -> RootScopeArchivePolicy.Provider.OSS;
            default -> throw new IllegalStateException("Unsupported query journal provider");
        };
        if (policy.getProvider() != provider
                || !policy.getExactKeyPrefix().equals(location.baseKey())
                || !HexFormat.of().formatHex(policy.getProviderScopeSha256().toByteArray())
                        .equals(location.revisionScopeSha256())
                || !policy.hasMaximumEventBytes() || policy.getMaximumEventBytes() < contentLength
                || policy.getMaximumEventBytes() <= 0) {
            throw new IllegalStateException(
                    "Meta query journal provider policy differs from the configured storage route");
        }
    }

    private static Instant startDeadline(VerifiedTransfer transfer,
            Instant maximum, Instant now) {
        Instant liveThrough = decode(transfer.observation().getOriginalLiveValidThrough());
        Instant deadline = liveThrough.isBefore(maximum) ? liveThrough : maximum;
        if (!deadline.isAfter(now)) {
            throw new IllegalStateException("Meta query journal START window expired");
        }
        return deadline;
    }

    private String start(QueryJournalAuthorityClient provider, Selector selector,
            SourceAuthorityActorClient.VerifiedCurrentActor actorProof, ProviderActor actor,
            VerifiedTransfer transfer, Instant deadline,
            MetaCallDeadline workflow) {
        var result = provider.mutate(
                QueryJournalIntentCodec.start(selector, actor, false, deadline), workflow);
        if (result instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable("start", unavailable.reason());
        }
        if (!(result instanceof QueryJournalAuthorityClient.Entered entered)) {
            throw new IllegalStateException("Meta query journal start did not enter provider I/O");
        }
        return entered.claimStart(selector, actorProof, transfer, false, deadline, workflow);
    }

    private long acknowledge(QueryJournalAuthorityClient provider, Selector selector,
            ProviderActor actor, ObjectTarget target, ObjectRef original, String startSha) {
        // Persist the exact version before any readback, even if foreground ownership ended during PUT.
        Instant ackDeadline = MetaCallDeadline.absoluteAfter(callTimeout);
        MetaCallDeadline ackWorkflow = MetaCallDeadline.start(ackDeadline, MAX_CALL_TIMEOUT);
        var ack = provider.mutate(QueryJournalIntentCodec.acknowledge(selector, actor, startSha,
                target, original, false, ackDeadline), ackWorkflow);
        if (ack instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable("acknowledge", unavailable.reason());
        }
        if (!(ack instanceof QueryJournalAuthorityClient.Committed committed)) {
            throw new IllegalStateException("Meta query journal acknowledge did not commit");
        }
        return committed.receipt().getAppliedRevision();
    }

    private void verifyContent(ObjectStoreAccessor accessor, VerifiedTransfer selected, ObjectRef original,
            MetaCallDeadline workflow) throws IOException {
        var cancellation = ManagedExecutorFactory.newSingleThreadScheduledExecutor("coordinator-meta-journal");
        try {
            ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, original.revision(),
                    original.contentSha256(), selected.exactTarget().target().sizeBytes(), bytes -> {
                        if (bytes != selected.exactTarget().target().sizeBytes()) {
                            throw new IllegalStateException("Journal readback differs from the admitted byte count");
                        }
                    },
                    () -> Duration.ofNanos(selected.remainingNanos(workflow)), cancellation, () -> {
                        authorities.requireLive().run();
                        selected.requirePhysicalVerification(workflow);
                    });
        } finally {
            cancellation.shutdownNow();
        }
    }

    private static void verify(QueryJournalAuthorityClient provider, Selector selector,
            ProviderActor actor, ObjectTarget target, ObjectRef original, String startSha,
            Instant verifyDeadline, MetaCallDeadline verifyWorkflow) {
        var verify = provider.mutate(QueryJournalIntentCodec.verify(selector, actor, startSha,
                target, original, selector.draftSha256(), false, verifyDeadline),
                verifyWorkflow);
        if (verify instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable("verify", unavailable.reason());
        }
        if (!(verify instanceof QueryJournalAuthorityClient.Committed)) {
            throw new IllegalStateException("Meta query journal verify did not commit");
        }
    }

    private void commit(QueryJournalAuthorityClient coordinator, Selector selector, DdlOwner owner,
            FrozenAdmission frozen, ExecutionAnchor anchor) {
        Instant deadline = boundedDeadline(frozen, anchor, callTimeout);
        MetaCallDeadline workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        var result = coordinator.mutate(QueryJournalIntentCodec.commit(selector, owner, false, deadline),
                workflow);
        if (result instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable("commit", unavailable.reason());
        }
        if (!(result instanceof QueryJournalAuthorityClient.Committed)) {
            throw new IllegalStateException("Meta query journal commit did not commit");
        }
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

    private static Instant boundedDeadline(FrozenAdmission frozen, ExecutionAnchor anchor, Duration budget) {
        Instant now = Instant.now();
        Instant deadline = now.plus(budget).truncatedTo(ChronoUnit.MICROS);
        Instant admission = frozen.expiresAt().minusNanos(1_000).truncatedTo(ChronoUnit.MICROS);
        Instant anchorExpiry = anchor.expiresAt().minusNanos(1_000).truncatedTo(ChronoUnit.MICROS);
        if (admission.isBefore(deadline)) deadline = admission;
        if (anchorExpiry.isBefore(deadline)) deadline = anchorExpiry;
        if (!deadline.isAfter(now)) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        return deadline;
    }

    private static Instant decode(AnchorInstant value) {
        return Instant.ofEpochSecond(value.getEpochSecond(), value.getNano());
    }

    private static SqlSessionException unavailable(String step, SourceAuthorityUnavailable.Reason reason) {
        LOG.warn("event=meta_query_journal_step_unavailable step={} reason={}", step, reason);
        return new SqlSessionException(reason == SourceAuthorityUnavailable.Reason.CAPACITY
                ? SqlSessionFailureReason.ACTIVE_QUOTA : SqlSessionFailureReason.UNAVAILABLE);
    }
}
