package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FrozenAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Issuer;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionState;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/**
 * Real production Meta prerequisite chain for a durable SQL session SET:
 * exact live execution anchor + fresh Coordinator root-actor enrollment +
 * SourceAuthority role4 FreezeQuery admission for the same query id, session
 * revision and effective properties. The source authority's SET mutation
 * separately requires the query journal accepted record and qualified journal
 * provider policy; those are never inferred or synthesized here.
 */
final class CoordinatorMetaSqlSessionAdmission implements MetaSqlSessionStore.SetAdmission {
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(10);

    /** Exact original query owner and frozen SourceAuthority admission for one session revision. */
    record Admitted(SourceCatalogIntentCodec.DdlOwner ddlOwner, FrozenAdmission admission) {}

    /** Fresh process authority, never a cached identity. */
    interface ProcessAuthority {
        CoordinatorProcessFence currentProcessFence();
        CurrentCoordinatorEnrollment readEnrollment(Instant deadline);
    }

    /** Original role4 issuer channel; the Coordinator certificate cannot impersonate it. */
    @FunctionalInterface
    interface QueryAdmissionIssuer {
        FrozenAdmission freeze(Owner owner, String queryId, UUID sessionId, long revision,
                String rawRequestFingerprint, List<Property> effectiveProperties, Instant deadline);
    }

    /** Production adapter over one dedicated AuthenticationIssuer Meta channel. */
    static QueryAdmissionIssuer issuerClient(SourceIssuerAuthorityClient client) {
        Objects.requireNonNull(client, "client");
        return (owner, queryId, sessionId, revision, rawRequestFingerprint, effectiveProperties, deadline) -> {
            var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
            try {
                var actor = client.currentIssuerActor(deadline, workflow);
                Issuer issuer = client.requireIssuerActor(owner, actor, workflow);
                FreezeQuery query = new FreezeQuery(issuer, queryId, sessionId, revision, rawRequestFingerprint,
                        effectiveProperties);
                var result = client.freeze(query, deadline, workflow);
                if (result instanceof SourceIssuerAuthorityClient.VerifiedAdmission verified) {
                    verified.requireLive(workflow);
                    return verified.admission();
                }
                if (result instanceof SourceIssuerAuthorityClient.HistoricalAdmission) {
                    throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
                }
                var rejected = (SourceIssuerAuthorityClient.Rejected) result;
                if (rejected.reason() == SourceAuthorityUnavailable.Reason.CONFLICT) {
                    throw new SqlSessionException(SqlSessionFailureReason.REVISION_CONFLICT);
                }
                if (rejected.reason() == SourceAuthorityUnavailable.Reason.CAPACITY) {
                    throw new SqlSessionException(SqlSessionFailureReason.ACTIVE_QUOTA);
                }
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            } catch (io.grpc.StatusRuntimeException unavailable) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
        };
    }

    static ProcessAuthority processAuthority(CoordinatorMetaRuntime runtime) {
        Objects.requireNonNull(runtime, "runtime");
        return new ProcessAuthority() {
            @Override public CoordinatorProcessFence currentProcessFence() {
                return runtime.currentProcessFence();
            }

            @Override public CurrentCoordinatorEnrollment readEnrollment(Instant deadline) {
                return runtime.readCoordinatorEnrollment(deadline);
            }
        };
    }

    private final ProcessAuthority process;
    private final Function<String, Optional<ExecutionAnchor>> anchors;
    private final QueryAdmissionIssuer issuer;

    CoordinatorMetaSqlSessionAdmission(ProcessAuthority process,
            Function<String, Optional<ExecutionAnchor>> anchors, QueryAdmissionIssuer issuer) {
        this.process = Objects.requireNonNull(process, "process");
        this.anchors = Objects.requireNonNull(anchors, "anchors");
        this.issuer = Objects.requireNonNull(issuer, "issuer");
    }

    @Override
    public SourceCatalogIntentCodec.DdlOwner admit(QuerySession session, SqlSessionState.Mutation mutation) {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(mutation, "mutation");
        var admitted = session.sqlSessionAdmission().orElseThrow(
                () -> new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
        var selection = admitted.state().selection();
        var owner = admitted.state().owner();
        String queryId = admitted.queryId();
        if (!queryId.equals(session.queryId()) || !queryId.equals(mutation.operationId())
                || !selection.equals(mutation.expected())) {
            throw new SqlSessionException(SqlSessionFailureReason.MUTATION_CONFLICT);
        }
        if (!owner.equals(new SqlSessionState.Owner(session.tenantId(),
                session.userIdentity() == null ? null : session.userIdentity().principal()))) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        Instant now = Instant.now();
        var anchor = anchors.apply(queryId)
                .filter(candidate -> candidate.executionId().equals(queryId))
                .filter(candidate -> candidate.expiresAt().isAfter(now))
                .orElseThrow(() -> new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
        Instant deadline = now.plus(CALL_TIMEOUT).truncatedTo(ChronoUnit.MICROS);
        return admitted(process, issuer, session, anchor, queryId, selection, owner,
                admitted.rawRequestFingerprint(), admitted.effectiveProperties(), deadline).ddlOwner();
    }

    /** Freezes one exact query/session revision with the original execution anchor and issuer channel. */
    static Admitted admitted(ProcessAuthority process, QueryAdmissionIssuer issuer, QuerySession session,
            ExecutionAnchor anchor, String queryId, SqlSessionState.Selection selection,
            SqlSessionState.Owner owner, String rawRequestFingerprint,
            java.util.Map<String, String> effectiveProperties, Instant deadline) {
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(anchor, "anchor");
        Objects.requireNonNull(selection, "selection");
        Objects.requireNonNull(owner, "owner");
        Instant now = Instant.now();
        if (!anchor.executionId().equals(queryId) || !anchor.expiresAt().isAfter(now)) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        var fence = process.currentProcessFence();
        var identity = fence.getIdentity();
        if (anchor.fencingToken() <= 0
                || !anchor.ownerId().equals(identity.getCoordinatorId())
                || !anchor.ownerIncarnation().equals(identity.getIncarnation())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        var enrollment = process.readEnrollment(deadline);
        if (!enrollment.hasIdentity() || !enrollment.hasEnrollmentRevision()
                || enrollment.getEnrollmentRevision() <= 0
                || !enrollment.getIdentity().equals(identity)
                || enrollment.getCertificateSha256().size() != 32) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        String certificate = HexFormat.of().formatHex(enrollment.getCertificateSha256().toByteArray());
        var ddlOwner = new SourceCatalogIntentCodec.DdlOwner(anchor, certificate,
                enrollment.getEnrollmentRevision());
        var queryOwner = new Owner(owner.tenantId(), owner.principal());
        var properties = properties(effectiveProperties);
        FrozenAdmission frozen;
        try {
            frozen = issuer.freeze(queryOwner, queryId, selection.sessionId(), selection.revision(),
                    rawRequestFingerprint, properties, deadline);
        } catch (SqlSessionException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        var original = frozen.original();
        if (!original.issuer().owner().equals(queryOwner)
                || !original.query().equals(queryId)
                || !original.session().equals(selection.sessionId())
                || original.revision() != selection.revision()
                || !original.rawRequestSha256().equals(rawRequestFingerprint)
                || !original.effectiveProperties().equals(properties)
                || !frozen.admittedAt().isBefore(frozen.expiresAt())
                || !frozen.expiresAt().isAfter(Instant.now())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        return new Admitted(ddlOwner, frozen);
    }

    static List<Property> properties(java.util.Map<String, String> effectiveProperties) {
        var ordered = new ArrayList<Property>(PropertyName.values().length);
        for (PropertyName name : PropertyName.values()) {
            String key = switch (name) {
                case CATALOG -> "catalog";
                case SCHEMA -> "schema";
                case TIMEZONE -> "timezone";
                case LOCALE -> "locale";
            };
            if (effectiveProperties.containsKey(key)) {
                ordered.add(new Property(name, effectiveProperties.get(key)));
            }
        }
        for (String key : effectiveProperties.keySet()) {
            if (!java.util.Set.of("catalog", "schema", "timezone", "locale").contains(key)) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
        }
        return List.copyOf(ordered);
    }
}
