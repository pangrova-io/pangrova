package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.client.query.SqlSessionProperties;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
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
import java.nio.charset.StandardCharsets;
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
    private static final Duration MAX_EVENT_IO = Duration.ofSeconds(10);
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
        Instant now = Instant.now();
        Instant deadline = now.plus(callTimeout).truncatedTo(ChronoUnit.MICROS);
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
        Instant deadline = Instant.now().plus(callTimeout).truncatedTo(ChronoUnit.MICROS);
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
            var coordinator = authorities.coordinatorJournal();
            reserve(coordinator, draft, journalDeadline);
            var provider = authorities.providerJournal();
            MetaCallDeadline providerWorkflow = MetaCallDeadline.start(journalDeadline, MAX_CALL_TIMEOUT);
            SourceAuthorityActorClient.VerifiedCurrentActor actorProof =
                    provider.currentProviderActor(journalDeadline, providerWorkflow);
            ProviderActor providerActor = provider.requireProviderActor(actorProof, providerWorkflow);
            var transfer = verifyTransfer(provider, selector, target, content, journalDeadline,
                    providerWorkflow);
            Instant startDeadline = startDeadline(transfer, journalDeadline, Instant.now());
            String startSha = start(provider, selector, actorProof, providerActor, transfer,
                    startDeadline, providerWorkflow);
            ObjectRef original = upload(content, queryId, eventId, target, frozen, anchor);
            acknowledgeAndVerify(provider, selector, providerActor, transfer, original, startSha,
                    frozen, anchor);
            commit(coordinator, selector, issued.ddlOwner(), frozen, anchor);
            return new QueryAcceptanceAdmission(true,
                    QueryAcceptance.pending(request, queryId, retentionMs));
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

    private QueryJournalAuthorityClient.VerifiedTransfer verifyTransfer(QueryJournalAuthorityClient provider,
            Selector selector, ObjectTarget target, byte[] content, Instant deadline,
            MetaCallDeadline workflow) {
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
        if (!(read instanceof QueryJournalAuthorityClient.VerifiedTransfer verified)) {
            throw new IllegalStateException("Meta query journal transfer read has no verified value");
        }
        verified.requireLive(workflow);
        if (!verified.exactTarget().equals(target)) {
            throw new IllegalStateException("Meta query journal transfer target differs from configured route");
        }
        var observation = verified.observation();
        if (observation.getPhaseValue() != 1
                || !observation.getOriginalDraftSha256().equals(
                        ByteString.copyFrom(HexFormat.of().parseHex(selector.draftSha256())))
                || !observation.hasProviderPolicy()) {
            throw new IllegalStateException("Meta query journal transfer is not the original reserved phase");
        }
        validatePolicy(observation.getProviderPolicy(), content.length);
        if (!observation.hasOriginalLiveValidThrough()
                || !decode(observation.getOriginalLiveValidThrough()).isAfter(Instant.now())) {
            throw new IllegalStateException("Meta query journal transfer live window expired");
        }
        return verified;
    }

    private void validatePolicy(QueryJournalProviderPolicyObservation policy, int contentLength) {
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

    private static Instant startDeadline(QueryJournalAuthorityClient.VerifiedTransfer transfer,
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
            QueryJournalAuthorityClient.VerifiedTransfer transfer, Instant deadline,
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

    private ObjectRef upload(byte[] content, String queryId, UUID eventId, ObjectTarget target,
            FrozenAdmission frozen, ExecutionAnchor anchor) {
        String relativePath = relativePath(queryId, eventId, target.contentSha256());
        if (!location.key(relativePath).equals(target.target().objectKey())) {
            throw new IllegalStateException("Meta query journal target key differs from configured route");
        }
        Instant deadline = boundedDeadline(frozen, anchor, MAX_EVENT_IO);
        Runnable live = () -> {
            authorities.requireLive().run();
            if (!Instant.now().isBefore(deadline)) {
                throw new IllegalStateException("Meta query journal event I/O deadline expired");
            }
        };
        try {
            ObjectStoreAccessor accessor = accessorProvider.accessor(location.profile());
            var intent = ReservedObjectTransfer.preflight(accessor, location, relativePath,
                    content.length, target.contentSha256());
            live.run();
            Duration remaining = Duration.between(Instant.now(), deadline);
            Duration io = remaining.compareTo(MAX_EVENT_IO) < 0 ? remaining : MAX_EVENT_IO;
            if (io.isZero() || io.isNegative()) {
                throw new IllegalStateException("Meta query journal event I/O deadline expired");
            }
            ExactObjectRevision original = ReservedObjectTransfer.putOriginal(accessor, location, relativePath,
                    intent.target(), new ByteArrayInputStream(content), CONTENT_TYPE, io);
            var verified = ReservedObjectTransfer.verifyOriginal(accessor, location, relativePath, intent,
                    original, live);
            if (!Sha256Digests.equalSha256(verified.sha256(), target.contentSha256())) {
                throw new IllegalStateException("Meta query journal event readback digest changed");
            }
            return new ObjectRef(verified.revision(), target.contentSha256());
        } catch (IOException failure) {
            throw new IllegalStateException("Meta query journal event provider I/O failed", failure);
        }
    }

    private void acknowledgeAndVerify(QueryJournalAuthorityClient provider, Selector selector,
            ProviderActor actor, QueryJournalAuthorityClient.VerifiedTransfer transfer, ObjectRef original,
            String startSha, FrozenAdmission frozen, ExecutionAnchor anchor) {
        Instant ackDeadline = boundedDeadline(frozen, anchor, callTimeout);
        MetaCallDeadline ackWorkflow = MetaCallDeadline.start(ackDeadline, MAX_CALL_TIMEOUT);
        var ack = provider.mutate(QueryJournalIntentCodec.acknowledge(selector, actor, startSha,
                transfer.exactTarget(), original, false, ackDeadline), ackWorkflow);
        if (ack instanceof QueryJournalAuthorityClient.Unavailable unavailable) {
            throw unavailable("acknowledge", unavailable.reason());
        }
        if (!(ack instanceof QueryJournalAuthorityClient.Committed)) {
            throw new IllegalStateException("Meta query journal acknowledge did not commit");
        }
        Instant verifyDeadline = boundedDeadline(frozen, anchor, callTimeout);
        MetaCallDeadline verifyWorkflow = MetaCallDeadline.start(verifyDeadline, MAX_CALL_TIMEOUT);
        var verify = provider.mutate(QueryJournalIntentCodec.verify(selector, actor, startSha,
                transfer.exactTarget(), original, selector.draftSha256(), false, verifyDeadline),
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

    private static String relativePath(String queryId, UUID eventId, String contentSha256) {
        String event = eventId.toString().replace("-", "");
        return Sha256Digests.sha256Hex(queryId.getBytes(StandardCharsets.UTF_8))
                + "/" + event + "/" + contentSha256 + ".json";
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
