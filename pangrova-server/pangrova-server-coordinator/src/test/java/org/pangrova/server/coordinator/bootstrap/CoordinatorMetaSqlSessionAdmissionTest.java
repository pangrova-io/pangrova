package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FrozenAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Issuer;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Property;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.PropertyName;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class CoordinatorMetaSqlSessionAdmissionTest {
    private static final String TENANT = "tenant-a";
    private static final String PRINCIPAL = "alice";
    private static final String QUERY_ID = "query-set-1";
    private static final UUID SESSION_ID = UUID.fromString("11111111-1111-1111-1111-111111111111");
    private static final byte[] CERT = java.util.HexFormat.of().parseHex("ab".repeat(32));
    private static final String RAW = Sha256Digests.sha256Hex("raw-request");

    @Test
    void independentAdmissionsHaveTheSameValueButCannotBorrowTheOriginal() {
        var admitted = session(2, Map.of("schema", "analytics")).sqlSessionAdmission().orElseThrow();
        var other = new SqlSessionAdmission(admitted.queryId(), admitted.state(), admitted.effectiveProperties(),
                admitted.foregroundProof(), admitted.rawRequestFingerprint(), admitted.scopedRequestFingerprint());
        var base = baseSession(QUERY_ID);
        var first = base.withSqlSessionAdmission(admitted);
        var second = base.withSqlSessionAdmission(other);
        var copy = first.withTraceContext(first.traceContext());
        assertThat(other).isNotSameAs(admitted).isEqualTo(admitted).hasSameHashCodeAs(admitted);
        assertThat(second).isEqualTo(first).hasSameHashCodeAs(first);
        assertThat(copy.sqlSessionAdmission()).containsSame(admitted);
        var originalHash = admitted.hashCode();
        var lookup = new HashMap<QuerySession, String>();
        lookup.put(first, "original");

        var now = Instant.now();
        var anchor = new ExecutionAnchor(QUERY_ID, "coordinator-a", "incarnation-a", 7L,
                now.minusSeconds(1), now.plusSeconds(60));
        var owner = new SourceCatalogIntentCodec.DdlOwner(anchor, "ab".repeat(32), 4);
        var issuer = new Issuer(new Owner(TENANT, PRINCIPAL), "cd".repeat(32), 9);
        var request = new FreezeQuery(issuer, QUERY_ID, new SourceIssuerIntentCodec.Session(SESSION_ID, 2), RAW,
                List.of(new Property(PropertyName.SCHEMA, "analytics")));
        var committed = frozen(request, now.minusSeconds(1), now.plusSeconds(60));
        var issued = new CoordinatorMetaSqlSessionAdmission.Admitted(owner, committed, now, admitted);
        var event = UUID.randomUUID();
        var acceptance = org.pangrova.metastore.client.QueryJournalIntentCodec
                .eventAcceptanceSha256(committed.admissionSha256(), event);
        assertThatThrownBy(() -> issued.bind(other, acceptance, event, 65_536))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> issued.bind(admitted, acceptance, UUID.randomUUID(), 65_536))
                .isInstanceOf(IllegalArgumentException.class);
        issued.bind(admitted, acceptance, event, 65_536);
        var original = admitted.acceptedQuery().orElseThrow();
        assertThatThrownBy(() -> other.bindAcceptedQuery(original)).isInstanceOf(IllegalArgumentException.class);
        assertThat(other.acceptedQuery()).isEmpty();
        assertThat(copy.sqlSessionAdmission().orElseThrow().acceptedQuery()).containsSame(original);
        assertThat(admitted.hashCode()).isEqualTo(originalHash);
        assertThat(admitted).isEqualTo(other).hasSameHashCodeAs(other);
        assertThat(lookup.get(second)).isEqualTo("original");
        var changed = new CoordinatorMetaSqlSessionAdmission.Admitted(
                owner, committed, now.plusSeconds(1), admitted);
        assertThatThrownBy(() -> changed.bind(admitted, acceptance, event, 65_536))
                .isInstanceOf(IllegalStateException.class);
        assertThat(admitted.acceptedQuery()).containsSame(original);
    }

    @Test
    void checksExactAnchorEnrollmentAndOriginalFreezeWithIndependentReadDeadline() {
        Instant now = Instant.now();
        var anchor = new ExecutionAnchor(QUERY_ID, "coordinator-a", "incarnation-a", 7L,
                now.minusSeconds(1), now.plusSeconds(60));
        var session = session(2, Map.of("catalog", "lake", "schema", "analytics"));
        var selected = session.sqlSessionAdmission().orElseThrow();
        var issuer = new Issuer(new Owner(TENANT, PRINCIPAL), "cd".repeat(32), 9);
        var request = new FreezeQuery(issuer, QUERY_ID, new SourceIssuerIntentCodec.Session(SESSION_ID, 2), RAW,
                List.of(new Property(PropertyName.CATALOG, "lake"), new Property(PropertyName.SCHEMA, "analytics")));
        Instant originalDeadline = now.minusSeconds(1);
        var committed = frozen(request, now.minusSeconds(2), now.plusSeconds(60));
        var issued = new CoordinatorMetaSqlSessionAdmission.Admitted(
                new SourceCatalogIntentCodec.DdlOwner(anchor, "ab".repeat(32), 4),
                committed, originalDeadline, selected);
        var event = UUID.randomUUID();
        var acceptance = org.pangrova.metastore.client.QueryJournalIntentCodec
                .eventAcceptanceSha256(committed.admissionSha256(), event);
        issued.bind(selected, acceptance, event, 65_536);
        assertThatThrownBy(() -> issued.bind(selected, acceptance, event, 65_536))
                .isInstanceOf(IllegalStateException.class);
        var admission = new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.of(anchor),
                (original, deadline, statusDeadline) -> {
                    assertThat(original).isEqualTo(request);
                    assertThat(deadline).isEqualTo(originalDeadline);
                    assertThat(statusDeadline).isAfter(now);
                    return committed;
                });

        var owner = admission.admit(session,
                new SqlSessionState.Mutation(QUERY_ID, new SqlSessionState.Selection(SESSION_ID, 2),
                        "schema", "analytics"));

        assertThat(owner.anchor()).isEqualTo(anchor);
        assertThat(owner.coordinatorCertificate()).isEqualTo("ab".repeat(32));
        assertThat(owner.enrollmentRevision()).isEqualTo(4);
        // A different but valid commitment for the same fields cannot replace the journal binding.
        var changed = new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.of(anchor),
                (original, deadline, statusDeadline) -> frozen(original, now.minusSeconds(1), now.plusSeconds(60)));
        assertRejected(changed, session,
                new SqlSessionState.Mutation(QUERY_ID, selected.state().selection(), "schema", "analytics"));
    }

    private static FrozenAdmission frozen(FreezeQuery original, Instant start, Instant end) {
        return new FrozenAdmission(original, start, end,
                SourceIssuerIntentCodec.admissionCommitment(original, start, end));
    }

    @Test
    void rejectsMissingExpiredForeignAnchorEnrollmentAndMismatchedSelection() {
        Instant now = Instant.now();
        var live = new ExecutionAnchor(QUERY_ID, "coordinator-a", "incarnation-a", 7L,
                now.minusSeconds(1), now.plusSeconds(60));
        var expired = new ExecutionAnchor(QUERY_ID, "coordinator-a", "incarnation-a", 7L,
                now.minusSeconds(60), now.minusSeconds(1));
        var foreign = new ExecutionAnchor(QUERY_ID, "other", "incarnation-a", 7L,
                now.minusSeconds(1), now.plusSeconds(60));
        CoordinatorMetaSqlSessionAdmission.QueryAdmissionReader issuer = (original, deadline, statusDeadline) -> {
            throw new AssertionError("issuer must not be called");
        };
        var session = session(2, Map.of("schema", "analytics"));
        var mutation = new SqlSessionState.Mutation(QUERY_ID,
                new SqlSessionState.Selection(SESSION_ID, 2), "schema", "analytics");

        assertRejected(new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.of(live), issuer),
                session, mutation);
        assertRejected(new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.empty(), issuer),
                session, mutation);
        assertRejected(new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.of(expired), issuer),
                session, mutation);
        assertRejected(new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.of(foreign), issuer),
                session, mutation);
        assertRejected(new CoordinatorMetaSqlSessionAdmission(new MetaQueryOwner() {
            @Override public CoordinatorProcessFence currentProcessFence() {
                return process().currentProcessFence();
            }
            @Override public CurrentCoordinatorEnrollment readEnrollment(Instant deadline) {
                return process().readEnrollment(deadline).toBuilder()
                        .setIdentity(CoordinatorProcessIdentity.newBuilder()
                                .setCoordinatorId("coordinator-a").setIncarnation("other")).build();
            }
        }, id -> Optional.of(live), issuer), session, mutation);
        assertThatThrownBy(() -> new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.of(live), issuer)
                .admit(session, new SqlSessionState.Mutation(QUERY_ID,
                        new SqlSessionState.Selection(SESSION_ID, 3), "schema", "analytics")))
                .isInstanceOf(SqlSessionException.class)
                .extracting(failure -> ((SqlSessionException) failure).reason())
                .isEqualTo(SqlSessionFailureReason.MUTATION_CONFLICT);
        assertThatThrownBy(() -> new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.of(live), issuer)
                .admit(withoutSqlSessionAdmission(), mutation))
                .isInstanceOf(SqlSessionException.class)
                .extracting(failure -> ((SqlSessionException) failure).reason())
                .isEqualTo(SqlSessionFailureReason.UNAVAILABLE);
    }

    private static void assertRejected(CoordinatorMetaSqlSessionAdmission admission, QuerySession session,
            SqlSessionState.Mutation mutation) {
        assertThatThrownBy(() -> admission.admit(session, mutation))
                .isInstanceOf(SqlSessionException.class)
                .extracting(failure -> ((SqlSessionException) failure).reason())
                .isEqualTo(SqlSessionFailureReason.UNAVAILABLE);
    }

    private static MetaQueryOwner process() {
        return new MetaQueryOwner() {
            @Override public CoordinatorProcessFence currentProcessFence() {
                return CoordinatorProcessFence.newBuilder().setIdentity(CoordinatorProcessIdentity.newBuilder()
                        .setCoordinatorId("coordinator-a").setIncarnation("incarnation-a"))
                        .setGeneration(1).setToken(1).build();
            }

            @Override public CurrentCoordinatorEnrollment readEnrollment(Instant deadline) {
                return CurrentCoordinatorEnrollment.newBuilder()
                        .setIdentity(CoordinatorProcessIdentity.newBuilder()
                                .setCoordinatorId("coordinator-a").setIncarnation("incarnation-a"))
                        .setMemberFence(currentProcessFence())
                        .setCertificateSha256(ByteString.copyFrom(CERT))
                        .setEnrollmentRevision(4).setRootApplied(RaftLogId.newBuilder()
                                .setTerm(1).setNodeId(0).setIndex(5))
                        .setObservedAt(org.pangrova.protocol.meta.v1.AnchorInstant.newBuilder()
                                .setEpochSecond(Instant.now().getEpochSecond()).setNano(0))
                        .build();
            }
        };
    }

    private static QuerySession session(long revision, Map<String, String> properties) {
        var state = new SqlSessionState(new SqlSessionState.Owner(TENANT, PRINCIPAL),
                new SqlSessionState.Selection(SESSION_ID, revision), properties,
                Instant.now().plusSeconds(300));
        String scoped = Sha256Digests.sha256Hex("pangrova-sql-session-v1\0" + TENANT + "\0" + SESSION_ID
                + "\0" + revision + "\0" + RAW);
        var admitted = new SqlSessionAdmission(QUERY_ID, state, properties, Optional.empty(), RAW, scoped);
        return baseSession(QUERY_ID).withSqlSessionAdmission(admitted);
    }

    private static QuerySession withoutSqlSessionAdmission() {
        return baseSession("other-query");
    }

    private static QuerySession baseSession(String queryId) {
        return new QuerySession(queryId, Map.of(),
                new UserIdentity(PRINCIPAL, java.util.Set.of(), Map.of(), Instant.now()), TENANT,
                Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }
}
