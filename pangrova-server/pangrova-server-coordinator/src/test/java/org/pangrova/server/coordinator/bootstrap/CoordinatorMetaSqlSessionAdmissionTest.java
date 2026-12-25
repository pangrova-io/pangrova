package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec;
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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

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
    void admitsExactAnchorEnrollmentAndFreezeQueryForTheSameRevision() {
        Instant now = Instant.now();
        var anchor = new ExecutionAnchor(QUERY_ID, "coordinator-a", "incarnation-a", 7L,
                now.minusSeconds(1), now.plusSeconds(60));
        var process = process();
        var frozenRequest = new AtomicReference<FreezeQuery>();
        var admission = new CoordinatorMetaSqlSessionAdmission(process, id -> Optional.of(anchor),
                (owner, queryId, sessionId, revision, raw, properties, deadline) -> {
                    assertThat(owner).isEqualTo(new Owner(TENANT, PRINCIPAL));
                    assertThat(queryId).isEqualTo(QUERY_ID);
                    assertThat(sessionId).isEqualTo(SESSION_ID);
                    assertThat(revision).isEqualTo(2);
                    assertThat(raw).isEqualTo(RAW);
                    assertThat(properties).extracting(Property::name)
                            .containsExactly(PropertyName.CATALOG, PropertyName.SCHEMA);
                    var issuer = new Issuer(owner, "cd".repeat(32), 9);
                    var original = new FreezeQuery(issuer, queryId, sessionId, revision, raw, properties);
                    frozenRequest.set(original);
                    Instant admittedAt = Instant.now().minusMillis(5);
                    Instant expiresAt = Instant.now().plusSeconds(60);
                    String commitment = org.pangrova.metastore.client.SourceIssuerIntentCodec.admissionCommitment(
                            original, admittedAt, expiresAt);
                    return new FrozenAdmission(original, admittedAt, expiresAt, commitment);
                });
        var session = session(2, Map.of("catalog", "lake", "schema", "analytics"));

        var owner = admission.admit(session,
                new SqlSessionState.Mutation(QUERY_ID, new SqlSessionState.Selection(SESSION_ID, 2),
                        "schema", "analytics"));

        assertThat(owner.anchor()).isEqualTo(anchor);
        assertThat(owner.coordinatorCertificate()).isEqualTo("ab".repeat(32));
        assertThat(owner.enrollmentRevision()).isEqualTo(4);
        var frozen = frozenRequest.get();
        assertThat(frozen.query()).isEqualTo(QUERY_ID);
        assertThat(frozen.revision()).isEqualTo(2);
        assertThat(frozen.effectiveProperties()).hasSize(2);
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
        var issuer = new CoordinatorMetaSqlSessionAdmission.QueryAdmissionIssuer() {
            @Override public FrozenAdmission freeze(Owner owner, String queryId, UUID sessionId, long revision,
                    String raw, List<Property> properties, Instant deadline) {
                throw new AssertionError("issuer must not be called");
            }
        };
        var session = session(2, Map.of("schema", "analytics"));
        var mutation = new SqlSessionState.Mutation(QUERY_ID,
                new SqlSessionState.Selection(SESSION_ID, 2), "schema", "analytics");

        assertRejected(new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.empty(), issuer),
                session, mutation);
        assertRejected(new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.of(expired), issuer),
                session, mutation);
        assertRejected(new CoordinatorMetaSqlSessionAdmission(process(), id -> Optional.of(foreign), issuer),
                session, mutation);
        assertRejected(new CoordinatorMetaSqlSessionAdmission(new CoordinatorMetaSqlSessionAdmission.ProcessAuthority() {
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

    private static CoordinatorMetaSqlSessionAdmission.ProcessAuthority process() {
        return new CoordinatorMetaSqlSessionAdmission.ProcessAuthority() {
            @Override public CoordinatorProcessFence currentProcessFence() {
                return CoordinatorProcessFence.newBuilder().setIdentity(CoordinatorProcessIdentity.newBuilder()
                        .setCoordinatorId("coordinator-a").setIncarnation("incarnation-a")).build();
            }

            @Override public CurrentCoordinatorEnrollment readEnrollment(Instant deadline) {
                return CurrentCoordinatorEnrollment.newBuilder()
                        .setIdentity(CoordinatorProcessIdentity.newBuilder()
                                .setCoordinatorId("coordinator-a").setIncarnation("incarnation-a"))
                        .setCertificateSha256(ByteString.copyFrom(CERT))
                        .setEnrollmentRevision(4).setRootApplied(RaftLogId.newBuilder()
                                .setTerm(1).setNodeId(0).setIndex(1))
                        .setObservedAt(org.pangrova.protocol.meta.v1.AnchorInstant.newBuilder()
                                .setEpochSecond(Instant.now().getEpochSecond()))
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
