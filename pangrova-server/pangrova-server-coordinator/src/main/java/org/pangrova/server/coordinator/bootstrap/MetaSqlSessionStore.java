package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.task.SqlSessionSetAuthority;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceAuthorityActorClient;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.CloseSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.OpenSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.SetProperty;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceSqlSessionRejection;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionStore;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;

/**
 * Durable SQL session store backed solely by MetaServer's {@code SourceAuthorityService}
 * via the authenticated {@link SourceIssuerAuthorityClient}. Zero PostgreSQL fallback.
 */
final class MetaSqlSessionStore implements SqlSessionStore, SqlSessionSetAuthority {
    private static final Duration DEFAULT_CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(10);

    /** Admits the exact SQL-session query and returns its original execution owner. */
    @FunctionalInterface
    interface SetAdmission {
        SourceCatalogIntentCodec.DdlOwner admit(QuerySession session, SqlSessionState.Mutation mutation);
    }

    private final SourceIssuerAuthorityClient issuerClient;
    private final Function<String, Optional<SourceCatalogIntentCodec.DdlOwner>> ddlOwners;
    private final SetAdmission setAdmission;
    private final Duration callTimeout;
    private final Function<SqlSessionState.Owner, SessionCall> calls;

    /** The issuer lookup and all following operations share a single request budget. */
    private record SessionCall(Instant deadline, MetaCallDeadline workflow, Runnable validate) {
        SourceAuthorityActorClient.VerifiedCurrentActor issuer(SourceIssuerAuthorityClient client) {
            var actor = client.currentIssuerActor(deadline, workflow);
            validate.run();
            return actor;
        }
    }

    MetaSqlSessionStore(SourceIssuerAuthorityClient issuerClient,
            Function<String, Optional<SourceCatalogIntentCodec.DdlOwner>> ddlOwners) {
        this(issuerClient, ddlOwners, null, DEFAULT_CALL_TIMEOUT);
    }

    MetaSqlSessionStore(SourceIssuerAuthorityClient issuerClient,
            Function<String, Optional<SourceCatalogIntentCodec.DdlOwner>> ddlOwners,
            Duration callTimeout) {
        this(issuerClient, ddlOwners, null, callTimeout);
    }

    MetaSqlSessionStore(SourceIssuerAuthorityClient issuerClient,
            Function<String, Optional<SourceCatalogIntentCodec.DdlOwner>> ddlOwners,
            SetAdmission setAdmission) {
        this(issuerClient, ddlOwners, setAdmission, DEFAULT_CALL_TIMEOUT);
    }

    MetaSqlSessionStore(SourceIssuerAuthorityClient issuerClient,
            Function<String, Optional<SourceCatalogIntentCodec.DdlOwner>> ddlOwners,
            SetAdmission setAdmission, Duration callTimeout) {
        this.issuerClient = Objects.requireNonNull(issuerClient, "issuerClient");
        this.ddlOwners = Objects.requireNonNull(ddlOwners, "ddlOwners");
        this.setAdmission = setAdmission;
        this.callTimeout = Objects.requireNonNull(callTimeout, "callTimeout");
        if (callTimeout.isZero() || callTimeout.isNegative() || callTimeout.compareTo(MAX_CALL_TIMEOUT) > 0) {
            throw new IllegalArgumentException("Invalid Meta SQL session call timeout");
        }
        calls = owner -> {
            var deadline = MetaCallDeadline.absoluteAfter(callTimeout);
            var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
            return new SessionCall(deadline, workflow, workflow::requireLive);
        };
    }

    /** The HTTP operation inherits the selected membership deadline, including time spent parsing. */
    private MetaSqlSessionStore(MetaSqlSessionStore authority, SqlSessionState.Owner owner, SessionCall call) {
        callTimeout = authority.callTimeout;
        issuerClient = authority.issuerClient;
        ddlOwners = authority.ddlOwners;
        setAdmission = authority.setAdmission;
        calls = actual -> {
            if (!owner.equals(actual)) throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            call.validate().run();
            return call;
        };
    }

    Duration callTimeout() { return callTimeout; }

    MetaSqlSessionStore forRequest(SqlSessionState.Owner owner, Instant expiresAt,
            MetaCallDeadline workflow, Runnable requireCurrent) {
        return new MetaSqlSessionStore(this, owner, new SessionCall(expiresAt, workflow, requireCurrent));
    }

    @Override
    public SqlSessionState open(SqlSessionState.Owner owner, Map<String, String> properties, Duration lifetime) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(properties, "properties");
        SqlSessionStore.requireLifetime(lifetime);
        String keyDigest = Sha256Digests.sha256Hex(UUID.randomUUID().toString());
        return openOrReplay(owner, new SqlSessionState.Open(keyDigest, properties, lifetime.toMillis()));
    }

    @Override
    public SqlSessionState openOrReplay(SqlSessionState.Owner owner, SqlSessionState.Open request) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(request, "request");
        var metaOwner = toMetaOwner(owner);
        var metaProps = toMetaProperties(request.properties());
        var call = calls.apply(owner);
        var deadline = call.deadline();
        var workflow = call.workflow();
        try {
            var actor = call.issuer(issuerClient);
            var issuer = issuerClient.requireIssuerActor(metaOwner, actor, workflow);
            var action = new OpenSession(UUID.randomUUID(), request.keyDigest(), metaProps, request.lifetimeMillis());
            var result = issuerClient.mutateSession(issuer, action, deadline, workflow);
            if (result instanceof SourceIssuerAuthorityClient.SessionCommitted committed) {
                return toState(owner, committed.session(), committed.revision(),
                        committed.properties(), committed.expiresAt());
            }
            var rejected = (SourceIssuerAuthorityClient.Rejected) result;
            var replay = issuerClient.readOpenReceipt(metaOwner, request.keyDigest(),
                    request.lifetimeMillis(), metaProps, actor, deadline, workflow);
            if (replay instanceof SourceIssuerAuthorityClient.VerifiedSessionRead verified) {
                verified.requireOpenReceipt(workflow);
                return toState(owner, verified.session(), verified.revision(),
                        verified.properties(), verified.expiresAt());
            }
            if (replay instanceof SourceIssuerAuthorityClient.SessionConditionRejected condition) {
                throw new SqlSessionException(mapRejection(condition.reason()));
            }
            requireSourceCapacity(((SourceIssuerAuthorityClient.Rejected) replay).reason());
            requireSourceCapacity(rejected.reason());
            throw new SqlSessionException(mapOpenUnavailable(rejected.reason()));
        } catch (StatusRuntimeException rpc) {
            throw sessionRpcFailure(rpc);
        }
    }

    @Override
    public SqlSessionState activeHead(SqlSessionState.Owner owner, UUID sessionId) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(sessionId, "sessionId");
        var metaOwner = toMetaOwner(owner);
        var call = calls.apply(owner);
        var deadline = call.deadline();
        var workflow = call.workflow();
        try {
            var actor = call.issuer(issuerClient);
            var result = issuerClient.readActiveHead(metaOwner, sessionId, actor, deadline, workflow);
            if (result instanceof SourceIssuerAuthorityClient.VerifiedSessionRead verified) {
                verified.requireActiveHead(workflow);
                return toState(owner, verified.session(), verified.revision(),
                        verified.properties(), verified.expiresAt());
            }
            if (result instanceof SourceIssuerAuthorityClient.SessionConditionRejected condition) {
                throw new SqlSessionException(mapRejection(condition.reason()));
            }
            requireSourceCapacity(((SourceIssuerAuthorityClient.Rejected) result).reason());
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        } catch (StatusRuntimeException rpc) {
            throw sessionRpcFailure(rpc);
        }
    }

    @Override
    public SqlSessionState current(SqlSessionState.Owner owner, SqlSessionState.Selection expected) {
        Objects.requireNonNull(expected, "expected");
        SqlSessionState head = activeHead(owner, expected.sessionId());
        if (head.selection().revision() != expected.revision()) {
            throw new SqlSessionException(SqlSessionFailureReason.REVISION_CONFLICT);
        }
        return head;
    }

    @Override
    public Optional<SqlSessionState> mutationReceipt(SqlSessionState.Owner owner, SqlSessionState.ReceiptKey key) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(key, "key");
        var metaOwner = toMetaOwner(owner);
        var call = calls.apply(owner);
        var deadline = call.deadline();
        var workflow = call.workflow();
        try {
            var actor = call.issuer(issuerClient);
            var result = issuerClient.readAssignmentReceipt(metaOwner, key.sessionId(),
                    key.operationId(), actor, deadline, workflow);
            if (result instanceof SourceIssuerAuthorityClient.VerifiedSessionRead verified) {
                verified.requireAssignmentReceipt(workflow);
                return Optional.of(toState(owner, verified.session(), verified.revision(),
                        verified.properties(), verified.expiresAt()));
            }
            if (result instanceof SourceIssuerAuthorityClient.SessionConditionRejected condition) {
                throw new SqlSessionException(mapRejection(condition.reason()));
            }
            var rejected = (SourceIssuerAuthorityClient.Rejected) result;
            requireSourceCapacity(rejected.reason());
            if (rejected.reason() != SourceAuthorityUnavailable.Reason.UNAVAILABLE) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            return Optional.empty();
        } catch (StatusRuntimeException rpc) {
            throw sessionRpcFailure(rpc);
        }
    }

    @Override
    public SqlSessionState set(SqlSessionState.Owner owner, SqlSessionState.Mutation mutation) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(mutation, "mutation");
        var metaOwner = toMetaOwner(owner);
        var ddlOwner = ddlOwners.apply(mutation.operationId());
        if (ddlOwner.isEmpty()) {
            return replaySet(metaOwner, owner, mutation);
        }
        return setWithOwner(owner, mutation, ddlOwner.orElseThrow());
    }

    @Override
    public SqlSessionState set(QuerySession session, SqlSessionState.Mutation mutation) {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(mutation, "mutation");
        var admitted = session.sqlSessionAdmission().orElseThrow(
                () -> new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
        if (!admitted.queryId().equals(mutation.operationId())
                || !admitted.queryId().equals(session.queryId())
                || !admitted.state().selection().equals(mutation.expected())) {
            throw new SqlSessionException(SqlSessionFailureReason.MUTATION_CONFLICT);
        }
        if (setAdmission == null) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        var owner = admitted.state().owner();
        if (!owner.equals(new SqlSessionState.Owner(session.tenantId(),
                session.userIdentity() == null ? null : session.userIdentity().principal()))) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        return setWithOwner(owner, mutation, setAdmission.admit(session, mutation));
    }

    private SqlSessionState setWithOwner(SqlSessionState.Owner owner, SqlSessionState.Mutation mutation,
            SourceCatalogIntentCodec.DdlOwner ddlOwner) {
        if (ddlOwner == null || !ddlOwner.anchor().executionId().equals(mutation.operationId())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        var metaOwner = toMetaOwner(owner);
        var call = calls.apply(owner);
        var deadline = call.deadline();
        var workflow = call.workflow();
        try {
            var actor = call.issuer(issuerClient);
            var issuer = issuerClient.requireIssuerActor(metaOwner, actor, workflow);
            if (mutation.expected().revision() == SqlSessionState.MAX_REVISION) {
                throw new SqlSessionException(revisionLimitFailure(metaOwner, mutation, actor, deadline, workflow));
            }
            var action = new SetProperty(mutation.expected().sessionId(), mutation.expected().revision(),
                    mutation.operationId(), ddlOwner, toMetaProperty(mutation.property(), mutation.value()));
            var result = issuerClient.mutateSession(issuer, action, deadline, workflow);
            if (result instanceof SourceIssuerAuthorityClient.SessionCommitted committed) {
                return toState(owner, committed.session(), committed.revision(),
                        committed.properties(), committed.expiresAt());
            }
            var rejected = (SourceIssuerAuthorityClient.Rejected) result;
            SqlSessionState replay = readSetReceipt(metaOwner, owner, mutation, actor, deadline, workflow);
            if (replay != null) {
                return replay;
            }
            requireSourceCapacity(rejected.reason());
            throw new SqlSessionException(mapSetUnavailable(rejected.reason()));
        } catch (StatusRuntimeException rpc) {
            throw sessionRpcFailure(rpc);
        }
    }

    private SqlSessionFailureReason revisionLimitFailure(SourceIssuerIntentCodec.Owner owner,
            SqlSessionState.Mutation mutation, SourceAuthorityActorClient.VerifiedCurrentActor actor,
            Instant deadline, MetaCallDeadline workflow) {
        var expected = mutation.expected();
        var replay = issuerClient.readAssignmentReceipt(owner, expected.sessionId(),
                mutation.operationId(), actor, deadline, workflow);
        if (replay instanceof SourceIssuerAuthorityClient.VerifiedSessionRead prior) {
            prior.requireAssignmentReceipt(workflow);
            // Any committed SET has a predecessor strictly below MAX_REVISION.
            return SqlSessionFailureReason.MUTATION_CONFLICT;
        }
        if (replay instanceof SourceIssuerAuthorityClient.SessionConditionRejected condition) {
            return mapRejection(condition.reason());
        }
        var reason = ((SourceIssuerAuthorityClient.Rejected) replay).reason();
        requireSourceCapacity(reason);
        if (reason != SourceAuthorityUnavailable.Reason.UNAVAILABLE) {
            return SqlSessionFailureReason.UNAVAILABLE;
        }
        // Only an authorized active head can establish the limit, never an unavailable receipt.
        var head = issuerClient.readActiveHead(owner, expected.sessionId(), actor, deadline, workflow);
        if (head instanceof SourceIssuerAuthorityClient.Rejected rejected) requireSourceCapacity(rejected.reason());
        if (!(head instanceof SourceIssuerAuthorityClient.VerifiedSessionRead selected)) {
            return SqlSessionFailureReason.UNAVAILABLE;
        }
        selected.requireActiveHead(workflow);
        return selected.revision() == expected.revision()
                ? SqlSessionFailureReason.REVISION_LIMIT : SqlSessionFailureReason.REVISION_CONFLICT;
    }

    private SqlSessionState replaySet(SourceIssuerIntentCodec.Owner metaOwner, SqlSessionState.Owner owner,
            SqlSessionState.Mutation mutation) {
        var call = calls.apply(owner);
        var deadline = call.deadline();
        var workflow = call.workflow();
        try {
            var actor = call.issuer(issuerClient);
            SqlSessionState replay = readSetReceipt(metaOwner, owner, mutation, actor, deadline, workflow);
            if (replay != null) {
                return replay;
            }
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        } catch (StatusRuntimeException rpc) {
            throw sessionRpcFailure(rpc);
        }
    }

    private SqlSessionState readSetReceipt(SourceIssuerIntentCodec.Owner metaOwner, SqlSessionState.Owner owner,
            SqlSessionState.Mutation mutation, SourceAuthorityActorClient.VerifiedCurrentActor actor,
            Instant deadline, MetaCallDeadline workflow) {
        var replay = issuerClient.readAssignmentReceipt(metaOwner, mutation.expected().sessionId(),
                mutation.operationId(), actor, deadline, workflow);
        if (replay instanceof SourceIssuerAuthorityClient.VerifiedSessionRead verified) {
            var assigned = verified.assignedProperty(workflow);
            if (verified.revision() != mutation.expected().revision() + 1
                    || !assigned.equals(toMetaProperty(mutation.property(), mutation.value()))) {
                throw new SqlSessionException(SqlSessionFailureReason.MUTATION_CONFLICT);
            }
            return toState(owner, verified.session(), verified.revision(),
                    verified.properties(), verified.expiresAt());
        }
        if (replay instanceof SourceIssuerAuthorityClient.SessionConditionRejected condition) {
            throw new SqlSessionException(mapRejection(condition.reason()));
        }
        requireSourceCapacity(((SourceIssuerAuthorityClient.Rejected) replay).reason());
        return null;
    }

    @Override
    public void close(SqlSessionState.Owner owner, UUID sessionId) {
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(sessionId, "sessionId");
        var metaOwner = toMetaOwner(owner);
        var call = calls.apply(owner);
        var deadline = call.deadline();
        var workflow = call.workflow();
        try {
            var actor = call.issuer(issuerClient);
            var issuer = issuerClient.requireIssuerActor(metaOwner, actor, workflow);
            var result = issuerClient.mutateSession(issuer, new CloseSession(sessionId), deadline, workflow);
            if (result instanceof SourceIssuerAuthorityClient.Rejected rejected) {
                requireSourceCapacity(rejected.reason());
                // A new HTTP call cannot reuse the original mutation deadline.
                // Only an independent, authorized observation proves closure.
                if (rejected.reason() == SourceAuthorityUnavailable.Reason.PERMISSION_DENIED
                        || rejected.reason() == SourceAuthorityUnavailable.Reason.CONFLICT) {
                    var head = issuerClient.readClosedHead(metaOwner, sessionId, actor, deadline, workflow);
                    if (head instanceof SourceIssuerAuthorityClient.VerifiedSessionRead closed) {
                        closed.requireClosedHead(workflow);
                        return;
                    }
                    if (head instanceof SourceIssuerAuthorityClient.Rejected unavailable) {
                        requireSourceCapacity(unavailable.reason());
                    }
                }
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
        } catch (StatusRuntimeException rpc) {
            throw sessionRpcFailure(rpc);
        }
    }

    private static SourceIssuerIntentCodec.Owner toMetaOwner(SqlSessionState.Owner owner) {
        return new SourceIssuerIntentCodec.Owner(owner.tenantId(), owner.principal());
    }

    private static List<Property> toMetaProperties(Map<String, String> properties) {
        var ordered = new ArrayList<Property>(properties.size());
        for (PropertyName name : PropertyName.values()) {
            String key = toKey(name);
            if (properties.containsKey(key)) {
                ordered.add(new Property(name, properties.get(key)));
            }
        }
        return ordered;
    }

    private static Property toMetaProperty(String key, String value) {
        return new Property(switch (key) {
                case "catalog" -> PropertyName.CATALOG;
                case "schema" -> PropertyName.SCHEMA;
                case "timezone" -> PropertyName.TIMEZONE;
                case "locale" -> PropertyName.LOCALE;
                default -> throw new IllegalArgumentException("Unsupported SQL session property: " + key);
            }, value);
    }

    private static String toKey(PropertyName name) {
        return switch (name) {
            case CATALOG -> "catalog";
            case SCHEMA -> "schema";
            case TIMEZONE -> "timezone";
            case LOCALE -> "locale";
        };
    }

    private static SqlSessionState toState(SqlSessionState.Owner owner, UUID sessionId, long revision,
            List<Property> properties, Instant expiresAt) {
        Map<String, String> map = new TreeMap<>();
        for (Property property : properties) {
            map.put(toKey(property.name()), property.value());
        }
        return new SqlSessionState(owner, new SqlSessionState.Selection(sessionId, revision), map, expiresAt);
    }

    static SqlSessionFailureReason mapRejection(SourceSqlSessionRejection reason) {
        return switch (reason) {
            case SOURCE_SQL_SESSION_REJECTION_REVISION_CONFLICT -> SqlSessionFailureReason.REVISION_CONFLICT;
            case SOURCE_SQL_SESSION_REJECTION_MUTATION_CONFLICT -> SqlSessionFailureReason.MUTATION_CONFLICT;
            case SOURCE_SQL_SESSION_REJECTION_REVISION_LIMIT -> SqlSessionFailureReason.REVISION_LIMIT;
            case SOURCE_SQL_SESSION_REJECTION_OPEN_CONFLICT -> SqlSessionFailureReason.OPEN_CONFLICT;
            case SOURCE_SQL_SESSION_REJECTION_ACTIVE_QUOTA -> SqlSessionFailureReason.ACTIVE_QUOTA;
            case SOURCE_SQL_SESSION_REJECTION_RECEIPT_EXPIRED -> SqlSessionFailureReason.RECEIPT_EXPIRED;
            default -> SqlSessionFailureReason.UNAVAILABLE;
        };
    }

    /** A saturated RPC admission permit cannot establish that the caller's session is missing. */
    static RuntimeException sessionRpcFailure(StatusRuntimeException failure) {
        if (failure.getStatus().getCode() == io.grpc.Status.Code.RESOURCE_EXHAUSTED) {
            return new QueryRejectedException("Meta request capacity is unavailable");
        }
        return new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
    }

    /** The storage budget says nothing about a session's existence, revision or owner quota. */
    static void requireSourceCapacity(SourceAuthorityUnavailable.Reason reason) {
        if (reason == SourceAuthorityUnavailable.Reason.CAPACITY) {
            throw new QueryRejectedException("Meta source capacity is unavailable");
        }
    }

    private static SqlSessionFailureReason mapOpenUnavailable(SourceAuthorityUnavailable.Reason reason) {
        return switch (reason) {
            case SQL_SESSION_ACTIVE_QUOTA -> SqlSessionFailureReason.ACTIVE_QUOTA;
            case CONFLICT -> SqlSessionFailureReason.OPEN_CONFLICT;
            default -> SqlSessionFailureReason.UNAVAILABLE;
        };
    }

    private static SqlSessionFailureReason mapSetUnavailable(SourceAuthorityUnavailable.Reason reason) {
        return switch (reason) {
            case CONFLICT -> SqlSessionFailureReason.REVISION_CONFLICT;
            default -> SqlSessionFailureReason.UNAVAILABLE;
        };
    }
}
