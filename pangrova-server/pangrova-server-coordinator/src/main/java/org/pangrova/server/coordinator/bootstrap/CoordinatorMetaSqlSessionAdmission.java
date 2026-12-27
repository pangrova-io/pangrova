package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FrozenAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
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
 * SourceAuthority role4 read of the accepted FreezeQuery for the same query id, session
 * revision and effective properties. The source authority's SET mutation
 * separately requires the query journal accepted record and qualified journal
 * provider policy; those are never inferred or synthesized here.
 */
final class CoordinatorMetaSqlSessionAdmission implements MetaSqlSessionStore.SetAdmission {
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(10);

    /** Exact original query owner and frozen SourceAuthority admission for one session revision. */
    record Admitted(SourceCatalogIntentCodec.DdlOwner ddlOwner, FrozenAdmission admission,
            Instant deadline, SqlSessionAdmission selection) {
        void bind(SqlSessionAdmission selected, String acceptanceSha256, UUID eventId) {
            var expected = org.pangrova.metastore.client.QueryJournalIntentCodec
                    .eventAcceptanceSha256(admission.admissionSha256(), eventId);
            if (!expected.equals(acceptanceSha256)) {
                throw new IllegalArgumentException("Journal event differs from the frozen SQL admission");
            }
            var binding = new JournalBinding(ddlOwner, eventId, admission.admittedAt().toEpochMilli(),
                    acceptanceSha256, admission.original().issuer().owner());
            selected.bindAcceptedQuery(new Original(selection, admission, deadline, binding));
        }
    }

    record JournalBinding(SourceCatalogIntentCodec.DdlOwner owner, UUID eventId, long timestampMillis,
            String acceptanceSha256, Owner subject) {}

    static JournalBinding journalBinding(SqlSessionAdmission selected) {
        return original(selected).binding;
    }

    private static Original original(SqlSessionAdmission selected) {
        return selected.acceptedQuery().filter(Original.class::isInstance).map(Original.class::cast)
                .orElseThrow(() -> new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE));
    }

    /** A selector only. The issuer and the live server observation are required at each SET. */
    private static final class Original extends SqlSessionAdmission.OriginalQuery {
        private final FreezeQuery request;
        private final Instant deadline;
        private final String commitment;

        private final JournalBinding binding;

        private Original(SqlSessionAdmission selection, FrozenAdmission admission, Instant deadline,
                JournalBinding binding) {
            super(selection, admission.original().query(),
                    SourceIssuerIntentCodec.scopedRequestCommitment(admission.original()));
            this.binding = binding;
            this.request = admission.original();
            this.deadline = deadline;
            this.commitment = admission.admissionSha256();
        }
    }

    /** Fresh process authority, never a cached identity. */
    interface ProcessAuthority {
        CoordinatorProcessFence currentProcessFence();
        CurrentCoordinatorEnrollment readEnrollment(Instant deadline);
    }

    /** The SET path can only look up an already frozen original. */
    @FunctionalInterface
    interface QueryAdmissionReader {
        FrozenAdmission read(FreezeQuery original, Instant originalDeadline, Instant statusDeadline);
    }

    static QueryAdmissionReader issuerClient(SourceIssuerAuthorityClient client) {
        Objects.requireNonNull(client, "client");
        return (original, originalDeadline, statusDeadline) -> {
            var workflow = MetaCallDeadline.start(statusDeadline, MAX_CALL_TIMEOUT);
            var actor = client.currentIssuerActor(statusDeadline, workflow);
            var issuer = client.requireIssuerActor(original.issuer().owner(), actor, workflow);
            if (!issuer.equals(original.issuer())) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            var result = client.readAdmission(original, originalDeadline, statusDeadline, workflow);
            client.requireIssuerActor(issuer.owner(), actor, workflow);
            return live(result, workflow);
        };
    }

    private static FrozenAdmission live(SourceIssuerAuthorityClient.AdmissionResult result,
            MetaCallDeadline workflow) {
        if (result instanceof SourceIssuerAuthorityClient.VerifiedAdmission verified) {
            verified.requireLive(workflow);
            return verified.admission();
        }
        if (result instanceof SourceIssuerAuthorityClient.Rejected rejected) {
            if (rejected.reason() == SourceAuthorityUnavailable.Reason.CONFLICT) {
                throw new SqlSessionException(SqlSessionFailureReason.REVISION_CONFLICT);
            }
            if (rejected.reason() == SourceAuthorityUnavailable.Reason.CAPACITY) {
                throw new SqlSessionException(SqlSessionFailureReason.ACTIVE_QUOTA);
            }
        }
        throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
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
    private final QueryAdmissionReader reader;

    CoordinatorMetaSqlSessionAdmission(ProcessAuthority process,
            Function<String, Optional<ExecutionAnchor>> anchors, QueryAdmissionReader reader) {
        this.process = Objects.requireNonNull(process, "process");
        this.anchors = Objects.requireNonNull(anchors, "anchors");
        this.reader = Objects.requireNonNull(reader, "reader");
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
        var ddlOwner = requireOwner(process, anchor, queryId, deadline);
        var original = original(admitted);
        var request = original.request;
        if (!request.issuer().owner().equals(new Owner(owner.tenantId(), owner.principal()))
                || !request.query().equals(queryId)
                || !request.session().equals(selection.sessionId())
                || request.revision() != selection.revision()
                || !request.rawRequestSha256().equals(admitted.rawRequestFingerprint())
                || !request.effectiveProperties().equals(properties(admitted.effectiveProperties()))) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        FrozenAdmission selected;
        try {
            selected = reader.read(request, original.deadline, deadline);
        } catch (SqlSessionException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        if (!selected.original().equals(request)
                || !selected.admissionSha256().equals(original.commitment)
                || !selected.expiresAt().isAfter(Instant.now())) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
        return ddlOwner;
    }

    /** Only a new journal acceptance can issue a FreezeQuery. */
    static Admitted freeze(ProcessAuthority process, SourceIssuerAuthorityClient client,
            SqlSessionAdmission admitted, ExecutionAnchor anchor, Instant deadline) {
        var ddlOwner = requireOwner(process, anchor, admitted.queryId(), deadline);
        var owner = admitted.state().owner();
        var selection = admitted.state().selection();
        var workflow = MetaCallDeadline.start(deadline, MAX_CALL_TIMEOUT);
        try {
            var actor = client.currentIssuerActor(deadline, workflow);
            var issuer = client.requireIssuerActor(new Owner(owner.tenantId(), owner.principal()), actor, workflow);
            var query = new FreezeQuery(issuer, admitted.queryId(), selection.sessionId(), selection.revision(),
                    admitted.rawRequestFingerprint(), properties(admitted.effectiveProperties()));
            var frozen = live(client.freeze(query, deadline, workflow), workflow);
            if (!frozen.original().equals(query) || !frozen.expiresAt().isAfter(Instant.now())) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
            return new Admitted(ddlOwner, frozen, deadline, admitted);
        } catch (SqlSessionException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
        }
    }

    static SourceCatalogIntentCodec.DdlOwner requireOwner(ProcessAuthority process,
            ExecutionAnchor anchor, String queryId, Instant deadline) {
        if (!anchor.executionId().equals(queryId) || !anchor.expiresAt().isAfter(Instant.now())) {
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
        return new SourceCatalogIntentCodec.DdlOwner(anchor, certificate, enrollment.getEnrollmentRevision());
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
