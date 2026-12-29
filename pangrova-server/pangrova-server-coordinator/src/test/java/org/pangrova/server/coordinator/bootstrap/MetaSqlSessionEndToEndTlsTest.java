package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptedFrameRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptedFrameResponse;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptedFrameObservation;
import org.pangrova.query.lifecycle.TenantAdmissionPort.QueryAccess;
import org.pangrova.query.profiling.QueryProfileService;
import com.google.protobuf.ByteString;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SqlSessionProperties;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.api.journal.QueryTerminalOutcome;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metastore.client.TransferTarget;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.metastore.client.CoordinatorMembershipClient.ReadyEndpoint;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalAuthorityClient;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.metastore.client.TenantQueryLimits;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CurrentCoordinatorEnrollment;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.CurrentSourceActorObservation;
import org.pangrova.protocol.meta.v1.ExecutionCoordinatorWork;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ExecutionOwnershipObservation;
import org.pangrova.protocol.meta.v1.PersistedExecutionOwnership;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptedEvent;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptedFrameClaim;
import org.pangrova.protocol.meta.v1.QueryJournalAcceptanceObservation;
import org.pangrova.protocol.meta.v1.QueryJournalAction;
import org.pangrova.protocol.meta.v1.QueryJournalEntered;
import org.pangrova.protocol.meta.v1.QueryJournalMutationReceipt;
import org.pangrova.protocol.meta.v1.QueryJournalMutationRequest;
import org.pangrova.protocol.meta.v1.QueryJournalMutationResponse;
import org.pangrova.protocol.meta.v1.QueryJournalProgressOutcome;
import org.pangrova.protocol.meta.v1.QueryJournalProviderPolicyObservation;
import org.pangrova.protocol.meta.v1.QueryJournalRetainedCondition;
import org.pangrova.protocol.meta.v1.QueryJournalServiceGrpc;
import org.pangrova.protocol.meta.v1.QueryJournalTerminalEvent;
import org.pangrova.protocol.meta.v1.QueryJournalTransferObservation;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPhase;
import org.pangrova.protocol.meta.v1.QueryJournalTransferPurpose;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadCurrentJournalProviderActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorResponse;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipRequest;
import org.pangrova.protocol.meta.v1.ReadExecutionOwnershipResponse;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptanceRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptanceResponse;
import org.pangrova.protocol.meta.v1.ReadQueryJournalTransferRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalTransferResponse;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclRequest;
import org.pangrova.protocol.meta.v1.ReadSourceCatalogAclResponse;
import org.pangrova.protocol.meta.v1.ReadSourceQueryAdmissionRequest;
import org.pangrova.protocol.meta.v1.ReadSourceQueryAdmissionResponse;
import org.pangrova.protocol.meta.v1.ReadSourceSqlSessionRequest;
import org.pangrova.protocol.meta.v1.ReadSourceSqlSessionResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveQueryJournalRequest;
import org.pangrova.protocol.meta.v1.ResolveQueryJournalResponse;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.SourceQueryAdmissionObservation;
import org.pangrova.protocol.meta.v1.SourceQueryFrozenOutcome;
import org.pangrova.protocol.meta.v1.SourceQueryOrigin;
import org.pangrova.protocol.meta.v1.SourceSqlProperty;
import org.pangrova.protocol.meta.v1.SourceSqlSessionActiveHead;
import org.pangrova.protocol.meta.v1.SourceSqlSessionAssignmentReceipt;
import org.pangrova.protocol.meta.v1.SourceSqlSessionObservation;
import org.pangrova.protocol.meta.v1.SourceSqlSessionOpenReceipt;
import org.pangrova.protocol.meta.v1.SourceSqlSessionOutcome;
import org.pangrova.protocol.meta.v1.SourceSqlSessionRejected;
import org.pangrova.protocol.meta.v1.SourceSqlSessionRejection;
import org.pangrova.protocol.meta.v1.SourceTenantMembershipObservation;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.enums.SqlSessionFailureReason;
import org.pangrova.query.api.exception.IdempotencyConflictException;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.api.exception.SqlSessionException;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.lifecycle.QueryExecutionCleanup;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.lifecycle.QueryTerminalCleanup;
import org.pangrova.query.lifecycle.TenantAdmissionPort.LocalUsage;
import org.pangrova.query.lifecycle.TenantAdmissionPort.VerifiedTenant;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.authentication.AuthenticationResult;
import org.pangrova.security.api.authentication.Authenticator;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.auth.oauth2.OAuth2Authenticator;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.security.exception.TenantQuotaExceededException;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionHttp;
import org.pangrova.server.coordinator.http.endpoint.QueryPeerRouting;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.testinfra.StatusOnlyQueryManagerFixture;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionResource;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLSession;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Real pinned-mTLS Java clients driving the production Coordinator SQL session
 * authority against an in-process typed Meta protocol peer. The peer enforces
 * the same prerequisite chain as MetaServer: issuer/coordinator/provider
 * roles, live execution anchor, FreezeQuery admission, accepted QueryJournal
 * record + idempotency index + qualified provider policy, and immutable
 * provider object readback. It is not Rust server evidence.
 */
final class MetaSqlSessionEndToEndTlsTest {
    private static final byte[] CLUSTER = new byte[]{1, 2, 3};
    private static final byte[] GROUP = new byte[]{4, 5, 6};
    private static final byte[] SOURCE_SCOPE = "system/security-source-publication/v1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] EXECUTION_SCOPE = "system/execution-owner/v1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] ROOT_SCOPE = "system/root-directory/v1".getBytes(StandardCharsets.UTF_8);
    private static final String TENANT = "tenant-a";
    private static final String PRINCIPAL = "alice";
    private static final String COORDINATOR_ID = "coordinator-a";
    private static final String INCARNATION = "incarnation-a";
    private static final Context.Key<String> CLIENT_LEAF = Context.key("test-client-leaf");

    @TempDir Path temporary;

    private static QueryStateMachine resident(QueryManager manager, String id, String tenant) {
        var state = new QueryStateMachine(false, PRINCIPAL);
        state.bindSql("SHOW CATALOGS");
        state.setTenantId(tenant);
        manager.registerStateMachine(id, state);
        return state;
    }

    @Test
    void metaResidentQueriesUseCurrentTenantForEveryHttpSurface() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture()) {
            var manager = fixture.statusManager(issuer);
            var id = UUID.randomUUID().toString();
            var running = resident(manager, id, TENANT);
            var other = UUID.randomUUID().toString();
            resident(manager, other, "tenant-b");
            var completed = UUID.randomUUID().toString();
            resident(manager, completed, TENANT);
            assertThat(manager.cancelQuery(completed)).isTrue();
            var state = fixture.state;
            try (var http = fixture.http(issuer, manager, COORDINATOR_ID, null)) {
                var pages = List.of("/api/queries", "/v1/query-status");
                var reads = List.of("/v1/query/" + id + "/state", "/v1/query-status/" + id,
                        "/v1/query-status/" + id + "/stages", "/api/queries/" + completed + "/profile",
                        "/v1/query/profile/" + completed + "/json");
                for (String page : pages) {
                    var before = state.membershipReads.get();
                    var listed = http.get(page);
                    assertThat(listed.statusCode()).as(listed.body()).isEqualTo(200);
                    assertThat(listed.body()).contains(id).doesNotContain(other);
                    assertThat(state.membershipReads).hasValue(before + 1);
                }
                for (String path : reads) {
                    var read = http.get(path);
                    assertThat(read.statusCode()).as(path + " " + read.body()).isEqualTo(200);
                }
                assertThat(http.get("/v1/query/profile/" + id).statusCode()).isEqualTo(501);
                state.membershipTenant = "tenant-b";
                for (String page : pages) {
                    assertThat(http.get(page).body()).contains(other).doesNotContain(id, completed);
                }
                for (String path : reads) {
                    assertThat(http.get(path).statusCode()).as(path).isEqualTo(404);
                }
                assertThat(http.get("/v1/query/profile/" + id).statusCode()).isEqualTo(404);
                assertThat(http.cancel(id).statusCode()).isEqualTo(404);
                assertThat(running.isTerminal()).isFalse();
                state.tenantClaim = TENANT;
                assertThat(http.get("/v1/query-status/" + other).statusCode()).isEqualTo(403);
                state.tenantClaim = null;
                state.tenantActive = false;
                assertThat(http.get("/v1/query-status").statusCode()).isEqualTo(403);
                assertThat(http.cancel(other).statusCode()).isEqualTo(403);
                state.tenantActive = true;
                state.expiredMembership = true;
                assertThat(http.get("/v1/query-status/" + other).statusCode()).isEqualTo(503);
                state.expiredMembership = false;
                state.membershipTenant = TENANT;
                assertThat(http.cancel(id).statusCode()).isEqualTo(202);
                assertThat(running.getState()).isEqualTo(QueryState.CANCELLED);
            }
        }
    }

    @Test
    void deliveryRechecksMembershipAfterASuspendedObservation() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture()) {
            var manager = fixture.statusManager(issuer);
            var id = UUID.randomUUID().toString();
            var running = resident(manager, id, TENANT);
            try (var http = fixture.http(issuer, manager, COORDINATOR_ID, null)) {
                var observer = UUID.randomUUID().toString();
                long version = running.status().version();
                var first = http.waitForChange(id, version, observer);
                var second = http.waitForChange(id, version, observer);
                // A duplicate rejection confirms the original observer is attached, without polling or sleeping.
                var duplicate = first.applyToEither(second, response -> response).get(3, TimeUnit.SECONDS);
                assertThat(duplicate.statusCode()).as(duplicate.body()).isEqualTo(409);
                fixture.state.membershipTenant = "tenant-b";
                assertThat(running.tryTransition(QueryState.PLANNING)).isTrue();
                var delivered = (first.get(3, TimeUnit.SECONDS) == duplicate ? second : first)
                        .get(3, TimeUnit.SECONDS);
                assertThat(delivered.statusCode()).as(delivered.body()).isEqualTo(404);
                assertThat(fixture.state.membershipReads).hasValue(3);
            }
        }
    }

    @Test
    void relayedQueriesRecheckPrincipalAndClaimAtTheOwner() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture();
                var peers = new QueryPeerRouting(UUID.randomUUID().toString())) {
            var manager = fixture.statusManager(issuer);
            var id = UUID.randomUUID().toString();
            resident(manager, id, TENANT);
            var state = fixture.state;
            try (var local = fixture.http(issuer, manager, COORDINATOR_ID, peers);
                    var ingress = fixture.http(issuer, fixture.statusManager(issuer), "ingress", peers)) {
                var ticket = local.ticket(peers, COORDINATOR_ID, INCARNATION, id, PRINCIPAL);
                var path = "/v1/query/" + id + "/state";
                var initial = ingress.relay(path, ticket);
                assertThat(initial.statusCode()).as(initial.body()).isEqualTo(200);
                state.tenantClaim = "tenant-b";
                assertThat(ingress.relay(path, ticket).statusCode()).isEqualTo(403);
                state.tenantClaim = null;
                state.membershipTenant = "tenant-b";
                assertThat(ingress.relay(path, ticket).statusCode()).isEqualTo(404);
                state.tenantActive = false;
                assertThat(ingress.relay(path, ticket).statusCode()).isEqualTo(403);
                assertThat(state.membershipReads).hasValue(4);
            }
        }
    }

    @Test
    void openAndAssignmentReceiptsKeepTheirExactOwnerAcrossClients() throws Exception {
        try (var fixture = new Fixture()) {
            var another = new MetaSqlSessionStore(
                    SelectedMetaScope.bind(fixture.issuerClient, fixture.sourceRoute).sourceIssuerAuthority(),
                    ignored -> Optional.empty());
            var request = new SqlSessionState.Open("f".repeat(64), Map.of("catalog", "warehouse"), 300_000);
            var opened = fixture.store.openOrReplay(owner(), request);
            var session = opened.selection().sessionId();
            var query = applySessionChange(fixture, session, "schema", "analytics");
            var receipt = new SqlSessionState.ReceiptKey(session, query);
            var accepted = another.activeHead(owner(), session);
            assertThat(another.mutationReceipt(owner(), receipt)).contains(accepted);
            for (var foreign : List.of(new SqlSessionState.Owner(TENANT, "other-principal"),
                    new SqlSessionState.Owner("other-tenant", PRINCIPAL),
                    new SqlSessionState.Owner("甲".repeat(512), "乙".repeat(512)))) {
                var different = fixture.store.openOrReplay(foreign, request);
                assertThat(different.selection().sessionId()).isNotEqualTo(session);
                assertThat(another.openOrReplay(foreign, request)).isEqualTo(different);
                assertSqlSessionFailure(() -> another.activeHead(foreign, session), SqlSessionFailureReason.UNAVAILABLE);
                assertThat(another.mutationReceipt(foreign, receipt)).isEmpty();
                assertThat(another.mutationReceipt(owner(),
                        new SqlSessionState.ReceiptKey(different.selection().sessionId(), query))).isEmpty();
            }
            assertThat(another.openOrReplay(owner(), request)).isEqualTo(opened);
            another.close(owner(), session);
            assertThat(fixture.store.openOrReplay(owner(), request)).isEqualTo(opened);
            assertThat(fixture.store.mutationReceipt(owner(), receipt)).contains(accepted);
            var first = fixture.store.open(owner(), Map.of(), Duration.ofMinutes(1));
            var second = another.open(owner(), Map.of(), Duration.ofMinutes(1));
            assertThat(first.selection().sessionId()).isNotEqualTo(second.selection().sessionId());
            assertThat(another.activeHead(owner(), first.selection().sessionId())).isEqualTo(first);
            assertThatThrownBy(() -> new SqlSessionState.Open("D".repeat(64), Map.of(), 1000))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new SqlSessionState.Open("e".repeat(64), Map.of(), 999))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new SqlSessionState.Open("e".repeat(64), Map.of("tenant_id", "unknown"), 1000))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void exactLifecycleSurvivesHttpReplacementWithoutJdbc() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture()) {
            SqlSessionRevisionResponse opened;
            try (var first = fixture.http(issuer)) {
                opened = MetaSessionHttpChecks.open(first, TENANT, PRINCIPAL);
                fixture.state.tenantClaim = TENANT + "-other";
                MetaSessionHttpChecks.rejectedClaims(first, opened.sessionId());
                fixture.state.tenantClaim = null;
            }
            var queryId = applySessionChange(fixture, opened.sessionId(), "schema", "analytics");
            var path = "/v1/sql-sessions/" + opened.sessionId();
            try (var second = fixture.http(issuer)) {
                var saved = MetaSessionHttpChecks.success(second.get(path));
                assertThat(saved.properties()).containsEntry("schema", "analytics");
                assertThat(saved.revision()).isEqualTo(1);
                assertThat(saved.expiresAt()).isEqualTo(opened.expiresAt());
                MetaSessionHttpChecks.unauthenticated(fixture.sessionMembership(), PRINCIPAL, opened.sessionId(), queryId);
                assertThat(MetaSessionHttpChecks.success(second.get(path))).isEqualTo(saved);
                assertThat(fixture.state.sessions).hasSize(1);
                applySessionChange(fixture, opened.sessionId(), "timezone", "UTC");
                assertThat(MetaSessionHttpChecks.success(second.get(path)).revision()).isEqualTo(2);
                MetaSessionHttpChecks.close(second, opened, queryId, saved);
            }
        }
    }

    private String applySessionChange(Fixture fixture, UUID id, String key, String value) throws Exception {
        var current = fixture.store.activeHead(owner(), id);
        var query = UUID.randomUUID().toString();
        var sql = "SET '" + key + "' = '" + value + "'";
        var session = fixture.session(query, current, current.properties(), sql);
        fixture.provider.accept(query, sql, session, fixture.acceptanceRequest(session, "set-" + key),
                600_000L, fixture.registerAnchor(query), fixture::requireReady);
        var updated = fixture.store.set(session, new SqlSessionState.Mutation(query, current.selection(), key, value));
        assertThat(updated.selection().revision()).isEqualTo(current.selection().revision() + 1);
        return query;
    }

    @Test
    void simultaneousOpensAndOwnerQuotaAcrossIndependentHttpHosts() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture()) {
            var body = MetaSessionHttpChecks.OPEN;
            SqlSessionRevisionResponse original;
            try (var first = fixture.http(issuer); var second = fixture.http(issuer)) {
                MetaSessionHttpChecks.race(first, second, "shared", body);
                MetaSessionHttpChecks.race(first, second, "conflict", body.replace("sales", "analytics"));
                assertThat(fixture.state.sessions).hasSize(2);
                original = MetaSessionHttpChecks.success(first.post(body, "shared"));
                for (int i = 0; i < 6; i++) {
                    MetaSessionHttpChecks.success(first.post(body, "quota-extra-" + i));
                }
                MetaSessionHttpChecks.assertError(second.post(body, "pending"), 429, "SESSION_ACTIVE_QUOTA");
                assertThat(MetaSessionHttpChecks.success(second.post(body, "shared"))).isEqualTo(original);
            }
            try (var recovered = fixture.http(issuer)) {
                MetaSessionHttpChecks.assertError(recovered.post(body, "pending"), 429, "SESSION_ACTIVE_QUOTA");
                assertThat(fixture.state.sessions).hasSize(8);
                assertThat(recovered.delete("/v1/sql-sessions/" + original.sessionId()).statusCode()).isEqualTo(204);
                var next = MetaSessionHttpChecks.success(recovered.post(body, "pending"));
                assertThat(next.sessionId()).isNotEqualTo(original.sessionId());
                assertThat(MetaSessionHttpChecks.success(recovered.post(body, "shared"))).isEqualTo(original);
                MetaSessionHttpChecks.assertError(recovered.post(body, "final"), 429, "SESSION_ACTIVE_QUOTA");
                assertThat(fixture.state.sessions).hasSize(9);
            }
        }
    }

    @Test
    void authenticatedHttpSessionUsesMembershipWithoutCatalogRolesOrJdbc() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture();
                var http = fixture.http(issuer)) {
            var response = http.post("""
                    {"properties":{"catalog":"lake","schema":"sales"},"lifetime_ms":300000}
                    """, "session-membership");
            assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
            fixture.state.assertSessionDeadlines(true);
            var json = JsonMapperFactory.reader().forType(SqlSessionRevisionResponse.class);
            SqlSessionRevisionResponse opened = json.readValue(response.body());
            String path = "/v1/sql-sessions/" + opened.sessionId();
            var head = http.get(path);
            assertThat(head.statusCode()).isEqualTo(200);
            fixture.state.assertSessionDeadlines(false);
            assertThat(json.<SqlSessionRevisionResponse>readValue(head.body())).isEqualTo(opened);
            var current = fixture.store.activeHead(owner(), opened.sessionId());
            String queryId = UUID.randomUUID().toString();
            String sql = "SET 'schema' = 'analytics'";
            var session = fixture.session(queryId, current, current.properties(), sql);
            fixture.provider.accept(queryId, sql, session, fixture.acceptanceRequest(session, "membership-set"),
                    600_000L, fixture.registerAnchor(queryId), fixture::requireReady);
            var updated = fixture.store.set(session, new SqlSessionState.Mutation(
                    queryId, current.selection(), "schema", "analytics"));
            assertThat(http.delete(path).statusCode()).isEqualTo(204);
            fixture.state.assertSessionDeadlines(true);
            var receipt = http.get(path + "/receipts/" + queryId);
            assertThat(receipt.statusCode()).as(receipt.body()).isEqualTo(200);
            fixture.state.assertSessionDeadlines(false);
            SqlSessionRevisionResponse revision = json.readValue(receipt.body());
            assertThat(revision.revision()).isEqualTo(updated.selection().revision());
            assertThat(revision.properties()).containsEntry("schema", "analytics");
            assertThat(receipt.headers().firstValue("Cache-Control")).contains("no-store");
            assertThat(fixture.state.membershipReads).hasValue(4);
            assertThat(fixture.state.closeWrites).hasValue(1);
        }
    }

    @Test
    void metaQueryAndSessionAdmissionUseOneAuthorityWithoutJdbcTenantModules() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var factory = fixture.queryRuntime(issuer, UUID.randomUUID().toString());
            var journal = new InMemoryQueryStateJournal();
            assertThat(factory.createSqlSessionStore(true)).isSameAs(fixture.store);
            var config = fixture.queryConfig(issuer, UUID.randomUUID().toString());
            var missingMembership = new QueryRuntimeFactory(new QueryRuntimeFactory.Dependencies(config, null,
                    null, null, null, Optional.empty(),
                    Optional.empty(), Optional.empty()));
            assertThatThrownBy(() -> missingMembership.createSqlSessionStore(true))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("Meta SQL session membership");
            assertThatThrownBy(() -> factory.createSqlSessionStore(false))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("durable statement");
            assertThatThrownBy(() -> fixture.queryRuntime(issuer, null).createSqlSessionStore(true))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("peer key");
            assertThatThrownBy(() -> factory.buildQueryManager(null, journal, null, Optional.empty(), null))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("selected Meta SQL session");
            assertThatThrownBy(() -> factory.buildQueryManager(null, journal, null, Optional.empty(), fixture.store))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("selected Meta journal");
            var port = factory.tenantAdmission();
            var state = fixture.state;
            var lookups = new AtomicLong();
            assertThatThrownBy(() -> port.resolveTenant(null, ignored -> {
                throw new AssertionError("Anonymous query reached local quota");
            })).isInstanceOf(AuthorizationDeniedException.class);
            assertThat(state.membershipReads).hasValue(0);
            var user = fixture.authenticatedUser(issuer);
            state.queryLimits = new TenantQueryLimits(3, 2, 100, 10_000);
            var verified = port.resolveTenant(user, tenant -> {
                assertThat(tenant).isEqualTo(TENANT);
                lookups.incrementAndGet();
                return new LocalUsage(2, 1);
            });
            verified.requireCurrent();
            assertThat(verified.tenantId()).isEqualTo(TENANT);
            assertThat(verified.maxConcurrentQueries()).isEqualTo(3);
            assertThatThrownBy(verified::requireClusterContext).isInstanceOf(IllegalStateException.class);
            assertThat(lookups).hasValue(0);
            verified.requireQuota();
            assertThat(lookups).hasValue(1);
            assertThat(state.membershipReads).hasValue(1);
            state.membershipTenant = "moved-tenant";
            state.queryLimits = new TenantQueryLimits(1, 1, 100, 10_000);
            var moved = port.resolveTenant(user, ignored -> new LocalUsage(1, 0));
            assertThat(moved.tenantId()).isEqualTo("moved-tenant");
            assertThat(moved.maxConcurrentQueries()).isOne();
            assertThatThrownBy(moved::requireQuota).isInstanceOf(TenantQuotaExceededException.class);
            assertThat(state.membershipReads).hasValue(2);
        }
    }

    @Test
    void activeTenantSelectionDoesNotOpenSessionsOrReserveQueries() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var resolver = fixture.sessionMembership();
            var user = fixture.authenticatedUser(issuer);
            var state = fixture.state;
            assertThatThrownBy(() -> resolver.requireActiveTenant(null))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThat(state.membershipReads).hasValue(0);
            assertThat(resolver.requireActiveTenant(user)).isEqualTo(TENANT);
            state.membershipTenant = "moved";
            assertThat(resolver.requireActiveTenant(user)).isEqualTo("moved");
            var previous = new UserIdentity(user.principal(), user.groups(), Map.of("tenant_id", TENANT),
                    user.authenticatedAt());
            assertThatThrownBy(() -> resolver.requireActiveTenant(previous))
                    .isInstanceOf(AuthorizationDeniedException.class);
            assertThat(state.membershipReads).hasValue(3);
            assertThat(state.issuerReads).hasValue(0);
            assertThat(state.initialReservations).hasValue(0);
        }
    }

    @Test
    void activeTenantSelectionRejectsInactiveExpiredAndDrainingAuthority() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var resolver = fixture.sessionMembership();
            var user = fixture.authenticatedUser(issuer);
            var state = fixture.state;
            state.tenantActive = false;
            assertThatThrownBy(() -> resolver.requireActiveTenant(user))
                    .isInstanceOf(AuthorizationDeniedException.class);
            state.tenantActive = true;
            state.expiredMembership = true;
            assertThatThrownBy(() -> resolver.requireActiveTenant(user)).isInstanceOf(QueryRejectedException.class);
            state.expiredMembership = false;
            assertThat(resolver.requireActiveTenant(user)).isEqualTo(TENANT);
            state.membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
            assertThatThrownBy(() -> resolver.requireActiveTenant(user)).isInstanceOf(QueryRejectedException.class);
            assertThat(state.membershipReads).hasValue(3);
        }
    }

    @Test
    void zeroCeilingsAndOccupiedLocalSlotsDenyOnlyNewQueryCapacity() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var port = fixture.queryRuntime(issuer, UUID.randomUUID().toString()).tenantAdmission();
            var user = fixture.authenticatedUser(issuer);
            var state = fixture.state;
            for (var limits : List.of(new TenantQueryLimits(0, 2, 1, 1), new TenantQueryLimits(3, 0, 1, 1),
                    new TenantQueryLimits(3, 2, 0, 1), new TenantQueryLimits(3, 2, 1, 0))) {
                state.queryLimits = limits;
                var verified = port.resolveTenant(user, ignored -> new LocalUsage(0, 0));
                verified.requireCurrent();
                assertThat(verified.maxConcurrentQueries()).isEqualTo(limits.maxConcurrentQueries());
                assertThatThrownBy(verified::requireQuota).isInstanceOf(TenantQuotaExceededException.class);
            }
            state.queryLimits = new TenantQueryLimits(3, 2, 1, 1);
            for (var usage : List.of(new LocalUsage(3, 0), new LocalUsage(4, 0), new LocalUsage(2, 2))) {
                var verified = port.resolveTenant(user, ignored -> usage);
                assertThatThrownBy(verified::requireQuota).isInstanceOf(TenantQuotaExceededException.class);
            }
            for (var invalid : Arrays.asList(new LocalUsage(-1, 0), new LocalUsage(0, -1),
                    new LocalUsage(1, 2), null)) {
                var verified = port.resolveTenant(user, ignored -> invalid);
                assertThatThrownBy(verified::requireQuota).isInstanceOf(QueryRejectedException.class);
            }
            assertThat(state.membershipReads).hasValue(11);
            assertThat(state.anchors).isEmpty();
            assertThat(state.freezeWrites).hasValue(0);
        }
    }

    @Test
    void queryMembershipRejectsUnverifiedOrExpiredLimitsAndLossOfReadiness() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var port = fixture.queryRuntime(issuer, UUID.randomUUID().toString()).tenantAdmission();
            var user = fixture.authenticatedUser(issuer);
            var state = fixture.state;
            Runnable read = () -> port.resolveTenant(user, ignored -> {
                throw new AssertionError("Invalid membership reached local quota");
            });
            state.tenantActive = false;
            assertThatThrownBy(read::run).isInstanceOf(AuthorizationDeniedException.class);
            state.tenantActive = true;
            state.coordinatorEnrolled = false;
            assertThatThrownBy(read::run).isInstanceOf(QueryRejectedException.class);
            state.coordinatorEnrolled = true;
            state.expiredMembership = true;
            assertThatThrownBy(read::run).isInstanceOf(QueryRejectedException.class);
            state.expiredMembership = false;
            state.omitScanLimit = true;
            assertThatThrownBy(read::run).isInstanceOf(QueryRejectedException.class);
            state.omitScanLimit = false;
            state.membershipTenant = "租".repeat(43);
            assertThatThrownBy(read::run).isInstanceOf(QueryRejectedException.class)
                    .hasMessageContaining("execution ownership");
            state.membershipTenant = "租".repeat(42) + "xx";
            state.queryLimits = new TenantQueryLimits(3, 2, 1, 1);
            var selected = port.resolveTenant(user, tenant -> {
                assertThat(tenant).isEqualTo(state.membershipTenant);
                state.membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
                return new LocalUsage(0, 0);
            });
            selected.requireCurrent();
            assertThatThrownBy(selected::requireQuota).isInstanceOf(QueryRejectedException.class);
            assertThatThrownBy(selected::requireCurrent).isInstanceOf(QueryRejectedException.class);
            assertThatThrownBy(read::run).isInstanceOf(QueryRejectedException.class);
            assertThat(state.membershipReads).hasValue(6);
            assertThat(state.anchors).isEmpty();
            assertThat(state.freezeWrites).hasValue(0);
        }
    }

    @Test
    void sessionMembershipSeparatesDenialFromUnavailableAndFencesPublication() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture();
                var http = fixture.http(issuer)) {
            assertThatThrownBy(() -> QueryBootstrap.sessionMembership(null, fixture.store))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> QueryBootstrap.sessionMembership(fixture.sessionMembership(), null))
                    .isInstanceOf(IllegalStateException.class);
            var state = fixture.state;
            var opened = fixture.openSession();
            String path = "/v1/sql-sessions/" + opened.selection().sessionId();
            state.tenantActive = false;
            assertThat(http.get(path).statusCode()).isEqualTo(403);
            state.tenantActive = true;
            state.tenantClaim = "wrong-tenant";
            assertThat(http.delete(path).statusCode()).isEqualTo(403);
            state.tenantClaim = TENANT;
            state.coordinatorEnrolled = false;
            assertThat(http.get(path).statusCode()).isEqualTo(503);
            state.coordinatorEnrolled = true;
            state.expiredMembership = true;
            assertThat(http.get(path).statusCode()).isEqualTo(503);
            state.expiredMembership = false;
            assertThat(state.sessionReads).hasValue(0);
            assertThat(state.closeWrites).hasValue(0);

            state.tenantClaim = null;
            state.membershipTenant = "moved-tenant";
            assertThat(http.get(path).statusCode()).isEqualTo(404);
            state.membershipTenant = TENANT;
            state.tenantClaim = TENANT;
            state.beforeActiveHeadReply = () ->
                    state.membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
            var fenced = http.get(path);
            assertThat(fenced.statusCode()).isEqualTo(503);
            assertThat(fenced.body()).doesNotContain(opened.selection().sessionId().toString());
            assertThat(state.membershipReads).hasValue(6);
            assertThat(state.sessionReads).hasValue(2);
            assertThat(http.delete(path).statusCode()).isEqualTo(503);
            assertThat(state.membershipReads).hasValue(6);
            assertThat(state.closeWrites).hasValue(0);
        }
    }

    @Test
    void drainingDuringIssuerSelectionCannotCloseAnActiveSession() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture();
                var http = fixture.http(issuer)) {
            var opened = fixture.openSession();
            var state = fixture.state;
            state.beforeIssuerReply = () -> state.membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
            var close = http.delete("/v1/sql-sessions/" + opened.selection().sessionId());
            assertThat(close.statusCode()).isEqualTo(503);
            assertThat(state.membershipReads).hasValue(1);
            assertThat(state.issuerDeadline).isEqualTo(state.membershipExpiry);
            assertThat(state.closeWrites).hasValue(0);
            assertThat(state.sessions.get(opened.selection().sessionId()).closed()).isFalse();
        }
    }

    @Test
    void closingTheSameSessionTwiceRequiresAnOwnerBoundClosedHead() throws Exception {
        try (var fixture = new Fixture()) {
            var opened = fixture.store.open(owner(), Map.of("catalog", "lake"), Duration.ofMinutes(5));
            UUID session = opened.selection().sessionId();
            fixture.store.close(owner(), session);
            fixture.store.close(owner(), session);
            assertThat(fixture.state.closeWrites.get()).isOne();
            assertThat(fixture.state.closedReads.get()).isOne();
            fixture.state.competingClose = true;
            fixture.store.close(owner(), session);
            assertThat(fixture.state.closedReads.get()).isEqualTo(2);
            assertThat(fixture.state.closeWrites.get()).isOne();
            assertSqlSessionFailure(() -> fixture.store.activeHead(owner(), session),
                    SqlSessionFailureReason.UNAVAILABLE);
            assertSqlSessionFailure(() -> fixture.store.close(new SqlSessionState.Owner(TENANT, "other"), session),
                    SqlSessionFailureReason.UNAVAILABLE);
            assertSqlSessionFailure(() -> fixture.store.close(owner(), UUID.randomUUID()),
                    SqlSessionFailureReason.UNAVAILABLE);
            fixture.state.tenantActive = false;
            assertSqlSessionFailure(() -> fixture.store.close(owner(), session), SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.state.closeWrites.get()).isOne();
        }
    }

    @Test
    void setReplayRequiresTheOriginalPropertyEvenWhenBothValuesAreUnchanged() throws Exception {
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            String queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            String sql = "SET 'schema' = 'sales'";
            var session = fixture.session(queryId, opened, opened.properties(), sql);
            var request = fixture.acceptanceRequest(session, "same-value-set");
            fixture.provider.accept(queryId, sql, session, request, 600_000L, anchor, fixture::requireReady);

            var original = new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "sales");
            var other = new SqlSessionState.Mutation(queryId, opened.selection(), "catalog", "lake");
            var committed = fixture.store.set(session, original);
            assertThat(committed.properties()).isEqualTo(opened.properties());
            assertThat(committed.selection().revision()).isEqualTo(1);
            assertThat(fixture.store.set(session, original)).isEqualTo(committed);
            assertSqlSessionFailure(() -> fixture.store.set(session, other),
                    SqlSessionFailureReason.MUTATION_CONFLICT);

            // Historical recovery must not depend on a live DDL owner or a local request cache.
            fixture.state.anchors.remove(queryId);
            assertThat(fixture.store.set(owner(), original)).isEqualTo(committed);
            assertSqlSessionFailure(() -> fixture.store.set(owner(), other),
                    SqlSessionFailureReason.MUTATION_CONFLICT);
            assertThat(fixture.store.activeHead(owner(), opened.selection().sessionId())).isEqualTo(committed);
            assertThat(fixture.objects.puts.get()).isEqualTo(1);
        }
    }

    @Test
    void setAtRevisionLimitChecksAdmissionAndHistoryWithoutSendingAnotherWrite() throws Exception {
        try (var fixture = new Fixture()) {
            var id = fixture.openSession().selection().sessionId();
            // Seed only the penultimate head. Both queries use normal admission and journal acceptance.
            fixture.state.sessions.computeIfPresent(id, (ignored, head) ->
                    head.with(SqlSessionState.MAX_REVISION - 1, head.properties(), false));
            var previous = fixture.store.activeHead(owner(), id);
            var lastQuery = UUID.randomUUID().toString();
            var lastAnchor = fixture.registerAnchor(lastQuery);
            String sql = "SET 'schema' = 'analytics'";
            var lastSession = fixture.session(lastQuery, previous, previous.properties(), sql);
            fixture.provider.accept(lastQuery, sql, lastSession,
                    fixture.acceptanceRequest(lastSession, "last-set"), 600_000L, lastAnchor,
                    fixture::requireReady);
            var last = new SqlSessionState.Mutation(lastQuery, previous.selection(), "schema", "analytics");
            var committed = fixture.store.set(lastSession, last);
            assertThat(committed.selection().revision()).isEqualTo(SqlSessionState.MAX_REVISION);
            assertThat(fixture.state.setRequests.get()).isOne();
            assertThat(fixture.store.set(owner(), last)).isEqualTo(committed);

            var query = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(query);
            var session = fixture.session(query, committed, committed.properties(), sql);
            fixture.provider.accept(query, sql, session,
                    fixture.acceptanceRequest(session, "full-session"), 600_000L, anchor,
                    fixture::requireReady);
            var next = new SqlSessionState.Mutation(query, committed.selection(), "schema", "analytics");
            assertSqlSessionFailure(() -> fixture.store.set(session, next), SqlSessionFailureReason.REVISION_LIMIT);

            var execution = fixture.admission.admit(lastSession, last);
            var withOwner = new MetaSqlSessionStore(
                    SelectedMetaScope.bind(fixture.issuerClient, fixture.sourceRoute).sourceIssuerAuthority(),
                    key -> Optional.of(execution).filter(value -> key.equals(value.anchor().executionId())));
            var reused = new SqlSessionState.Mutation(lastQuery, committed.selection(), "schema", "analytics");
            assertSqlSessionFailure(() -> withOwner.set(owner(), reused), SqlSessionFailureReason.MUTATION_CONFLICT);
            fixture.state.tenantActive = false;
            assertSqlSessionFailure(() -> fixture.store.set(session, next), SqlSessionFailureReason.UNAVAILABLE);
            fixture.state.tenantActive = true;
            assertThat(fixture.store.activeHead(owner(), id)).isEqualTo(committed);
            fixture.store.close(owner(), id);
            assertSqlSessionFailure(() -> fixture.store.set(session, next), SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.store.set(owner(), last)).isEqualTo(committed);
            assertThat(fixture.state.assignmentReceipts).hasSize(1);
            assertThat(fixture.state.setRequests.get()).isOne();
        }
    }

    @Test
    void ordinaryPreparationRejectsMissingChangedAndForeignForegroundProofBeforeMeta() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)));
                var foreign = new AuthenticationManager(List.of(oauth(issuer)))) {
            var journal = new InMemoryQueryStateJournal();
            var lifecycle = fixture.lifecycle(journal);
            String queryId = UUID.randomUUID().toString();
            var request = ordinaryRequest(fixture, "SELECT 1");
            String raw = request.requestFingerprint();
            var changed = proof(issuer, fixture.authentication, queryId, ordinaryRequest(fixture, "SELECT 2")
                    .requestFingerprint());
            var moved = proof(issuer, fixture.authentication, UUID.randomUUID().toString(), raw);
            var wrongIssuer = proof(issuer, foreign, queryId, raw);
            assertThatThrownBy(() -> lifecycle.prepareOrdinary(ordinarySession(queryId, changed), request,
                    Optional.empty(), false)).isInstanceOf(SecurityException.class);
            for (var invalid : List.of(changed, moved, wrongIssuer)) {
                var session = ordinarySession(queryId, invalid);
                assertThatThrownBy(() -> lifecycle.prepareOrdinary(session, request, Optional.of(invalid), false))
                        .isInstanceOf(SecurityException.class);
            }
            assertThat(fixture.state.acceptanceReads).hasValue(0);
            assertThat(fixture.state.freezeWrites).hasValue(0);
            assertThat(fixture.state.journals).isEmpty();
            assertThat(fixture.state.anchors).isEmpty();
            assertThat(fixture.objects.puts).hasValue(0);
            assertThat(journal.latestQueryEvent(queryId)).isEmpty();
        }
    }

    @Test
    void ordinaryAdmissionChecksMembershipAfterEachReadUntilTheOriginalReservation() throws Exception {
        verifyMembershipUntilReservation(false);
    }

    @Test
    void sqlSessionAdmissionChecksMembershipAfterEachReadUntilTheOriginalReservation() throws Exception {
        verifyMembershipUntilReservation(true);
    }

    private void verifyMembershipUntilReservation(boolean selectedSession) throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var journal = new InMemoryQueryStateJournal();
            var lifecycle = fixture.lifecycle(journal);
            var facts = fixture.state;
            facts.queryLimits = new TenantQueryLimits(4, 4, 100, 10_000);
            for (var cutoff : List.of(facts.acceptanceReads, facts.issuerReads,
                    facts.providerReads, facts.initialReservations)) {
                long memberships = facts.membershipReads.get();
                long receipts = facts.acceptanceReads.get();
                long freezes = facts.freezeWrites.get();
                long providers = facts.providerReads.get();
                String queryId = UUID.randomUUID().toString();
                String sql = "SELECT 1";
                var state = fixture.admissionOwner(queryId);
                state.bindSql(sql);
                var anchor = fixture.registerAnchor(queryId);
                state.bindJournalGrant(anchor);
                java.util.function.Supplier<QueryAcceptanceAdmission> submit;
                if (selectedSession) {
                    var selection = fixture.openSession().selection();
                    var selected = selectedRequest(issuer, fixture.authentication, queryId, selection, sql);
                    var query = selected.query().withSqlSessionAdmission(selected.freeze(fixture.store));
                    var request = fixture.acceptanceRequest(query, queryId);
                    var tenant = fixture.tenantUntil(query.userIdentity(), cutoff);
                    submit = () -> lifecycle.acceptSession(queryId, sql, query, state, request,
                            QueryAcceptance.DEFAULT_RETENTION_MS, anchor, tenant);
                } else {
                    var request = ordinaryRequest(fixture, sql);
                    var proof = proof(issuer, fixture.authentication, queryId, request.requestFingerprint());
                    var prepared = lifecycle.prepareOrdinary(ordinarySession(queryId, proof), request,
                            Optional.of(proof), false);
                    var tenant = fixture.tenantUntil(proof.identity(), cutoff);
                    submit = () -> prepared.accept(state, anchor, QueryAcceptance.DEFAULT_RETENTION_MS,
                            Optional.of(tenant));
                }

                // Explicit-key receipt lookup reads both actors before the absence proof.
                long issuers = facts.issuerReads.get();
                if (cutoff == facts.initialReservations) {
                    assertThat(submit.get().newExecution()).isTrue();
                    assertThat(facts.initialReservations).hasValue(1);
                    assertThat(facts.journals.get(queryId).accepted).isTrue();
                    assertThat(fixture.objects.puts).hasValue(1);
                } else {
                    assertThatThrownBy(submit::get).isInstanceOf(QueryRejectedException.class)
                            .hasMessageContaining("membership authority");
                    assertThat(facts.initialReservations).hasValue(0);
                    assertThat(facts.journals).isEmpty();
                    assertThat(fixture.objects.puts).hasValue(0);
                    assertThat(journal.latestQueryEvent(queryId)).isEmpty();
                }
                assertThat(facts.membershipReads).hasValue(memberships + 1);
                assertThat(facts.acceptanceReads).hasValue(receipts + 1);
                assertThat(facts.issuerReads).hasValue(issuers + (cutoff == facts.acceptanceReads ? 1 : 2));
                boolean freeze = cutoff == facts.providerReads || cutoff == facts.initialReservations;
                assertThat(facts.freezeWrites).hasValue(freezes + (freeze ? 1 : 0));
                assertThat(facts.providerReads).hasValue(providers + (freeze ? 2 : 1));
            }
        }
    }

    @Test
    void journalReadSeparatesOrdinaryOutageFromSessionPrivacyAndQuota() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var lifecycle = fixture.lifecycle(new InMemoryQueryStateJournal());
            String sql = "SELECT 1";
            String queryId = UUID.randomUUID().toString();
            var request = ordinaryRequest(fixture, sql);
            var proof = proof(issuer, fixture.authentication, queryId, request.requestFingerprint());
            var ordinary = lifecycle.prepareOrdinary(ordinarySession(queryId, proof), request,
                    Optional.of(proof), false);
            var selected = selectedRequest(issuer, fixture.authentication, UUID.randomUUID().toString(),
                    fixture.openSession().selection(), sql);
            var session = new QueryAcceptanceRequest(PRINCIPAL, QueryRequestFingerprint.keyDigest("selected-key"),
                    selected.scopedRequestFingerprint(), null, true);

            fixture.state.acceptanceOutage = SourceAuthorityUnavailable.Reason.NO_QUORUM;
            assertJournalUnavailable(ordinary::retained);
            assertSqlSessionFailure(() -> lifecycle.findSessionAcceptance(selected, selected.query(), session, sql),
                    SqlSessionFailureReason.UNAVAILABLE);
            fixture.state.acceptanceOutage = SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
            assertSqlSessionFailure(ordinary::retained, SqlSessionFailureReason.UNAVAILABLE);
            fixture.state.acceptanceOutage = SourceAuthorityUnavailable.Reason.CAPACITY;
            assertJournalUnavailable(ordinary::retained);
            assertJournalUnavailable(() -> lifecycle.findSessionAcceptance(selected, selected.query(), session, sql));
            assertThat(fixture.state.acceptanceReads).hasValue(5);
            fixture.state.acceptanceOutage = null;
            fixture.state.admissionFull = true;
            assertJournalUnavailable(ordinary::retained);
            assertJournalUnavailable(() -> lifecycle.findSessionAcceptance(selected, selected.query(), session, sql));
            assertThat(fixture.state.acceptanceReads).hasValue(7);

            fixture.state.admissionFull = false;
            fixture.state.freezeFull = true;
            var state = fixture.admissionOwner(queryId);
            state.bindSql(sql);
            var anchor = fixture.registerAnchor(queryId);
            state.bindJournalGrant(anchor);
            var tenant = fixture.tenant(proof.identity());
            assertJournalUnavailable(() -> ordinary.accept(state, anchor, QueryAcceptance.DEFAULT_RETENTION_MS,
                    Optional.of(tenant)));
            assertThat(state.hasJournalOwnership()).isFalse();
            assertThat(fixture.state.rejectedFreezes).hasValue(1);
            assertThat(fixture.state.initialReservations).hasValue(0);
            assertThat(fixture.state.freezeWrites).hasValue(0);
            assertThat(fixture.objects.puts).hasValue(0);
        }
    }

    @Test
    void unresolvedOrdinaryReservationIsUnavailableAndCannotBeIssuedTwice() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var lifecycle = fixture.lifecycle(new InMemoryQueryStateJournal());
            String sql = "SELECT 1";
            String queryId = UUID.randomUUID().toString();
            var request = ordinaryRequest(fixture, sql);
            var proof = proof(issuer, fixture.authentication, queryId, request.requestFingerprint());
            var prepared = lifecycle.prepareOrdinary(ordinarySession(queryId, proof), request,
                    Optional.of(proof), false);
            var state = fixture.admissionOwner(queryId);
            state.bindSql(sql);
            var anchor = fixture.registerAnchor(queryId);
            state.bindJournalGrant(anchor);
            fixture.state.loseInitialReservationReceipt = true;

            var tenant = fixture.tenant(proof.identity());
            assertJournalUnavailable(() -> prepared.accept(state, anchor, QueryAcceptance.DEFAULT_RETENTION_MS,
                    Optional.of(tenant)));
            assertThat(state.hasJournalOwnership()).isFalse();
            assertThat(fixture.state.journals).containsOnlyKeys(queryId);
            assertThat(fixture.state.journal(queryId).accepted).isFalse();

            // The same explicit key now selects the unresolved reservation, not a new execution.
            String retryId = UUID.randomUUID().toString();
            var replay = proof(issuer, fixture.authentication, retryId, request.requestFingerprint());
            var retry = lifecycle.prepareOrdinary(ordinarySession(retryId, replay), request,
                    Optional.of(replay), false);
            assertJournalUnavailable(retry::retained);
            assertThat(fixture.state.initialReservations).hasValue(1);
            assertThat(fixture.state.freezeWrites).hasValue(1);
            assertThat(fixture.objects.puts).hasValue(0);
            assertThat(fixture.state.sessions).isEmpty();
        }
    }

    private static void assertJournalUnavailable(org.assertj.core.api.ThrowableAssert.ThrowingCallable call) {
        var failure = org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, () -> call.call());
        var mapper = new org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper();
        try (var response = mapper.toResponse(failure)) {
            assertThat(response.getStatus()).isEqualTo(503);
            var error = (org.pangrova.common.client.error.ErrorDetail) response.getEntity();
            assertThat(error.errorCode()).isEqualTo("COORDINATOR-0002");
            assertThat(error.message()).doesNotContain("session", "SELECT", PRINCIPAL, TENANT);
        }
    }

    @Test
    void ordinaryReservationDoesNotOutliveFrozenAdmission() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var process = new ProcessIncarnationStore.Identity(UUID.randomUUID().toString(), INCARNATION);
            var anchors = new MetaExecutionAnchorStore(workflow -> new MetaExecutionAnchorStore.Authority(
                    SelectedMetaScope.bind(fixture.coordinatorClient, fixture.executionRoute)
                            .executionOwner(fixture.state.currentFence, 8),
                    fixture.state.currentFence, Optional.empty(), budget -> fixture.requireReady()), 8, process);
            var local = org.pangrova.coordinator.query.QueryManagerCollaborators.journal(
                    new InMemoryQueryStateJournal(), null);
            var lifecycle = new MetaQueryJournalLifecycle.Authority(fixture.provider,
                    id -> Optional.ofNullable(fixture.state.anchors.get(id)), fixture.authentication,
                    anchors::reserveCoordinatorStatement, fixture.exits::add).open(local, null);
            lifecycle.setOwner(COORDINATOR_ID);
            String queryId = UUID.randomUUID().toString();
            String sql = "SELECT 1";
            var request = ordinaryRequest(fixture, sql);
            var proof = proof(issuer, fixture.authentication, queryId, request.requestFingerprint());
            var prepared = lifecycle.prepareOrdinary(ordinarySession(queryId, proof), request,
                    Optional.of(proof), false);
            var state = fixture.admissionOwner(queryId);
            state.bindSql(org.pangrova.parser.syntax.SqlDiagnostics.forReporting(sql));
            var anchor = fixture.registerAnchor(queryId);
            state.bindJournalGrant(anchor);
            assertThat(prepared.accept(state, anchor, QueryAcceptance.DEFAULT_RETENTION_MS,
                    Optional.of(fixture.tenant(proof.identity()))).newExecution()).isTrue();
            var frozen = fixture.state.admissions.get(queryId);
            assertThat(anchor.expiresAt()).isAfter(frozen.expiresAt());
            assertThat(lifecycle.reserveCoordinatorStatement(state)).isTrue();
            assertThat(fixture.work.reserved.getAbsoluteDeadline()).isEqualTo(at(frozen.expiresAt()));
        }
    }

    @Test
    void largeFailureStillPublishesUnderTheSelectedProviderLimit() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var lifecycle = fixture.lifecycle(new InMemoryQueryStateJournal());
            String queryId = UUID.randomUUID().toString();
            String sql = "SELECT 1";
            var request = ordinaryRequest(fixture, sql);
            var proof = proof(issuer, fixture.authentication, queryId, request.requestFingerprint());
            var prepared = lifecycle.prepareOrdinary(ordinarySession(queryId, proof), request, Optional.of(proof), false);
            var state = fixture.admissionOwner(queryId);
            state.bindSql(org.pangrova.parser.syntax.SqlDiagnostics.forReporting(sql));
            var anchor = fixture.registerAnchor(queryId);
            state.bindJournalGrant(anchor);
            assertThat(prepared.accept(state, anchor, QueryAcceptance.DEFAULT_RETENTION_MS,
                    Optional.of(fixture.tenant(proof.identity()))).newExecution()).isTrue();
            var branch = new org.pangrova.query.api.session.BranchSelection("sales.table", "界".repeat(25_000));
            assertThatThrownBy(() -> state.selectBranch(branch)).isInstanceOf(IllegalArgumentException.class);
            assertThat(state.branchSelection()).isNull();
            var error = new QueryFailure("EXECUTION_FAILED", "USER_ERROR", "界".repeat(25_000));
            assertThat(state.tryTransitionToFailed(error)).isTrue();
            var context = new QueryTerminalCleanup.Context(queryId, state, "failure");
            lifecycle.terminal(context);
            lifecycle.terminal(context);
            var initial = fixture.state.journal(queryId);
            assertCommittedInOrder(initial.terminal, initial.committedRevision);
            assertThat(fixture.state.terminalCommits).hasValue(1);
            assertThat(state.getError()).contains(error);
            assertThat(lifecycle.lookupForPrincipal(queryId, PRINCIPAL, TENANT)).contains(QueryState.FAILED);
        }
    }

    @Test
    void signedOrdinaryQueryPublishesOneOriginalPairAndReplaysWithoutASession() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var journal = new InMemoryQueryStateJournal();
            var lifecycle = fixture.lifecycle(journal);
            String sql = "SELECT 1";
            String queryId = UUID.randomUUID().toString();
            var request = ordinaryRequest(fixture, sql);
            String raw = request.requestFingerprint();
            String scoped = SourceIssuerIntentCodec.scopedRequestCommitment(
                    new SourceIssuerIntentCodec.Owner(TENANT, PRINCIPAL), new SourceIssuerIntentCodec.Ordinary(), raw);
            assertThat(scoped).isNotEqualTo(raw);
            var proof = proof(issuer, fixture.authentication, queryId, raw);
            var session = ordinarySession(queryId, proof);
            var prepared = lifecycle.prepareOrdinary(session, request, Optional.of(proof), false);
            assertThat(prepared.request()).isEqualTo(new QueryAcceptanceRequest(PRINCIPAL,
                    request.idempotencyKeyDigest(), scoped, request.ownerEndpoint(), true));
            assertThat(prepared.retained()).isEmpty();
            assertThat(fixture.state.anchors).isEmpty();
            assertThat(fixture.state.freezeWrites).hasValue(0);

            var state = fixture.admissionOwner(queryId);
            state.bindSql(org.pangrova.parser.syntax.SqlDiagnostics.forReporting(sql));
            var anchor = fixture.registerAnchor(queryId);
            state.bindJournalGrant(anchor);
            var accepted = prepared.accept(state, anchor, QueryAcceptance.DEFAULT_RETENTION_MS,
                    Optional.of(fixture.tenant(proof.identity())));
            assertThat(accepted.newExecution()).isTrue();
            assertThat(accepted.acceptance().receipt().queryId()).isEqualTo(queryId);
            assertThat(accepted.acceptance().requestFingerprint()).isEqualTo(scoped);
            assertThat(state.hasJournalOwnership()).isTrue();
            var admission = state.journalEvent(QueryState.QUEUED, () -> {
                throw new AssertionError("Missing ordinary acceptance fact");
            });
            var initial = fixture.state.journal(queryId);
            assertThat(admission.acceptance()).isEqualTo(accepted.acceptance());
            assertThat(admission.context().eventId()).isEqualTo(initial.event.eventId());
            assertThat(initial.draft().assignmentStatementSha()).isEmpty();
            assertThat(initial.draft().requestFingerprint()).isEqualTo(scoped);
            var frozen = fixture.state.admissions.get(queryId);
            assertThat(frozen.origin()).isEqualTo(new SourceIssuerIntentCodec.Ordinary());
            assertThat(frozen.properties()).isEmpty();
            assertThat(frozen.rawFingerprint()).isEqualTo(raw);
            assertThat(frozen.scopedFingerprint()).isEqualTo(scoped);
            assertThat(frozen.admissionSha()).isEqualTo(initial.draft().admissionSha());
            assertThat(at(frozen.expiresAt())).isEqualTo(frozen.original().getAbsoluteDeadline());
            requireOrdinaryObservation(fixture, frozen);
            assertThat(lifecycle.lookupForPrincipal(queryId, PRINCIPAL, TENANT)).contains(QueryState.QUEUED);
            assertThat(lifecycle.lookupForPrincipal(UUID.randomUUID().toString(), PRINCIPAL, null)).isEmpty();
            long before = fixture.state.acceptanceReads.get();
            assertThatThrownBy(() -> lifecycle.lookupForPrincipal(queryId, PRINCIPAL, "foreign-tenant"))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            assertThat(fixture.state.acceptanceReads).hasValue(before);
            assertThat(journal.latestQueryEvent(queryId)).isEmpty();
            assertThat(journal.findAcceptance(PRINCIPAL, request.idempotencyKeyDigest())).isEmpty();

            state.toFinisher().run();
            var context = new QueryTerminalCleanup.Context(queryId, state, "finished");
            lifecycle.terminal(context);
            lifecycle.terminal(context);
            assertCommittedInOrder(initial, 0);
            assertCommittedInOrder(initial.terminal, initial.committedRevision);
            assertThat(initial.terminal.event.terminalState()).isEqualTo(1);
            assertThat(fixture.state.terminalCommits).hasValue(1);

            assertThat(lifecycle.latestQueryStateForPrincipal(queryId, PRINCIPAL)).contains("FINISHED");
            assertThat(lifecycle.lookupForPrincipal(queryId, PRINCIPAL, TENANT)).contains(QueryState.FINISHED);
            assertThat(journal.latestQueryEvent(queryId)).isEmpty();

            var profiles = new QueryProfileService(fixture.provider::profileHistory, null);
            var access = QueryAccess.scoped(PRINCIPAL, TENANT, fixture::requireReady);
            int readsBefore = fixture.objects.reads.get();
            var restored = profiles.getVisibleProfile(queryId, access, null, true).orElseThrow();
            assertThat(restored.queryId()).isEqualTo(queryId);
            assertThat(restored.sql()).isEqualTo(sql);
            assertThat(restored.success()).isTrue();
            assertThat(restored.totals().wallTimeMs()).isEqualTo(state.terminalAudit().orElseThrow().wallTimeMs());
            assertThat(restored.totals().nativeCpuTimeMs()).isNull();
            assertThat(fixture.objects.reads).hasValue(readsBefore + 1);
            var changedTenant = QueryAccess.scoped(PRINCIPAL, "moved", fixture::requireReady);
            assertThatThrownBy(() -> profiles.getVisibleProfile(queryId, changedTenant, null, true))
                    .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
            var revoked = QueryAccess.scoped(PRINCIPAL, TENANT, () -> { throw new SecurityException("revoked"); });
            assertThatThrownBy(() -> profiles.getVisibleProfile(queryId, revoked, null, true))
                    .isInstanceOf(SecurityException.class);
            assertThat(profiles.getVisibleProfile(UUID.randomUUID().toString(), access, null, true)).isEmpty();
            assertThat(fixture.objects.reads).hasValue(readsBefore + 1);
            fixture.objects.failOpen = true;
            try {
                assertThatThrownBy(() -> profiles.getVisibleProfile(queryId, access, null, true))
                        .isInstanceOf(QueryRejectedException.class);
            } finally {
                fixture.objects.failOpen = false;
            }

            // A retry is a new authenticated HTTP request. Its candidate ID must never be admitted.
            String retryId = UUID.randomUUID().toString();
            var replayProof = proof(issuer, fixture.authentication, retryId, raw);
            var retry = lifecycle.prepareOrdinary(ordinarySession(retryId, replayProof), request,
                    Optional.of(replayProof), false);
            var retained = retry.retained().orElseThrow();
            assertThat(retained).isEqualTo(accepted.acceptance());
            assertThat(retained.receipt().queryId()).isEqualTo(queryId).isNotEqualTo(retryId);

            var original = fixture.state.currentFence;
            fixture.state.currentFence = original.toBuilder()
                    .setIdentity(original.getIdentity().toBuilder().setIncarnation("restarted")).build();
            assertThatThrownBy(retry::retained).isInstanceOf(QueryRejectedException.class)
                    .hasMessageContaining("Original Meta query owner is unavailable");

            var router = fixture.state;
            router.currentFence = original.toBuilder()
                    .setIdentity(original.getIdentity().toBuilder().setCoordinatorId("router")).build();
            var endpoint = retained.receipt().ownerEndpoint();
            long revision = router.coordinatorEnrollmentRevision;
            var live = Instant.now().plusSeconds(30);
            router.peer = Optional.of(new ReadyEndpoint(endpoint, 1, 1, -1, live, router.coordinatorLeaf, revision));
            assertThat(retry.retained()).contains(retained);
            router.peer = Optional.of(new ReadyEndpoint(endpoint, 1, 1, -1, live, router.issuerLeaf, revision));
            assertThatThrownBy(retry::retained).isInstanceOf(QueryRejectedException.class);
            router.peer = Optional.of(new ReadyEndpoint(endpoint, 1, 1, -1, live, router.coordinatorLeaf, revision + 1));
            assertThatThrownBy(retry::retained).isInstanceOf(QueryRejectedException.class);
            router.peer = Optional.of(new ReadyEndpoint(endpoint, 1, 1, -1, Instant.now().minusSeconds(1),
                    router.coordinatorLeaf, revision));
            assertThatThrownBy(retry::retained).isInstanceOf(QueryRejectedException.class);
            router.peer = Optional.of(new ReadyEndpoint(endpoint, 1, 1, -1, live, router.coordinatorLeaf, revision));
            router.afterEnrollment = () -> router.currentFence = original;
            assertThatThrownBy(retry::retained).isInstanceOf(QueryRejectedException.class);
            router.afterEnrollment = () -> {};
            var changed = ordinaryRequest(fixture, "SELECT 2");
            String changedId = UUID.randomUUID().toString();
            var changedProof = proof(issuer, fixture.authentication, changedId, changed.requestFingerprint());
            var conflict = lifecycle.prepareOrdinary(ordinarySession(changedId, changedProof), changed,
                    Optional.of(changedProof), false);
            assertThatThrownBy(conflict::retained).isInstanceOf(IdempotencyConflictException.class);
            assertThat(fixture.state.freezeWrites).hasValue(1);
            assertThat(fixture.state.admissions).containsOnlyKeys(queryId);
            assertThat(fixture.state.journals).containsOnlyKeys(queryId);
            assertThat(fixture.state.anchors).containsOnlyKeys(queryId);
            assertThat(fixture.objects.puts).hasValue(2);
            assertThat(fixture.state.sessions).isEmpty();
            assertThat(fixture.state.assignmentReceipts).isEmpty();
            assertThat(fixture.state.setRequests).hasValue(0);
            assertThat(journal.latestQueryEvent(queryId)).isEmpty();
            assertThat(journal.findAcceptance(PRINCIPAL, request.idempotencyKeyDigest())).isEmpty();
        }
    }

    private static void requireOrdinaryObservation(Fixture fixture, FreezeRecord frozen) {
        var authority = SelectedMetaScope.bind(fixture.issuerClient, fixture.sourceRoute).sourceIssuerAuthority();
        var deadline = frozen.expiresAt();
        var workflow = MetaCallDeadline.start(deadline, Duration.ofSeconds(5));
        var actor = authority.currentIssuerActor(deadline, workflow);
        var subject = new SourceIssuerIntentCodec.Owner(TENANT, PRINCIPAL);
        var issuer = authority.requireIssuerActor(subject, actor, workflow);
        var original = new SourceIssuerIntentCodec.FreezeQuery(issuer, frozen.query(),
                new SourceIssuerIntentCodec.Ordinary(), frozen.rawFingerprint(), List.of());
        var read = authority.readAdmission(original, deadline, deadline, workflow);
        assertThat(read).isInstanceOfSatisfying(SourceIssuerAuthorityClient.VerifiedAdmission.class, selected -> {
            selected.requireLive(workflow);
            assertThat(selected.admission().original()).isEqualTo(original);
            assertThat(selected.admission().admissionSha256()).isEqualTo(frozen.admissionSha());
            assertThat(selected.admission().expiresAt()).isEqualTo(deadline);
        });
    }

    private static OAuth2Authenticator oauth(SignedOidcIssuer issuer) {
        var authenticator = new OAuth2Authenticator();
        authenticator.init(Map.of("issuerUri", issuer.uri(), "audience", "pangrova"));
        return authenticator;
    }

    private static QueryAcceptanceRequest ordinaryRequest(Fixture fixture, String sql) {
        return new QueryAcceptanceRequest(PRINCIPAL, QueryRequestFingerprint.keyDigest("ordinary-key"),
                QueryRequestFingerprint.request(new SubmitQueryRequest(sql, Map.of())), fixture.state.readyQueryOwner(),
                true);
    }

    private static ForegroundAuthenticationProof proof(SignedOidcIssuer issuer, AuthenticationManager manager,
            String queryId, String raw) throws Exception {
        var result = manager.authenticateForeground(new AuthenticationRequest(null, null,
                issuer.token("pangrova", true, PRINCIPAL), null, Map.of(), "127.0.0.1"));
        var proof = result.proof().orElseThrow();
        proof.bindRequest(new ForegroundAuthenticationProof.ForegroundQueryRequest(
                queryId, PRINCIPAL, Optional.empty(), raw));
        return proof;
    }

    private static SqlSessionAdmission.Request selectedRequest(SignedOidcIssuer issuer, AuthenticationManager manager,
            String queryId, SqlSessionState.Selection selection, String sql) throws Exception {
        var result = manager.authenticateForeground(new AuthenticationRequest(null, null,
                issuer.token("pangrova", true, PRINCIPAL), null, Map.of(), "127.0.0.1"));
        var proof = result.proof().orElseThrow();
        var selected = new ForegroundAuthenticationProof.ForegroundSessionRevision(
                selection.sessionId(), selection.revision());
        var raw = QueryRequestFingerprint.request(new SubmitQueryRequest(sql, Map.of()));
        proof.bindRequest(new ForegroundAuthenticationProof.ForegroundQueryRequest(
                queryId, PRINCIPAL, Optional.of(selected), raw));
        return new SqlSessionAdmission.Request(ordinarySession(queryId, proof), selection, Optional.of(proof), raw);
    }

    @Test
    void sessionReceiptRejectsMissingForeignExpiredAndMismatchedProofBeforeLookup() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)));
                var foreign = new AuthenticationManager(List.of(oauth(issuer)))) {
            var lifecycle = fixture.lifecycle(new InMemoryQueryStateJournal());
            var selection = fixture.openSession().selection();
            String sql = "SELECT 1";
            String id = UUID.randomUUID().toString();
            var valid = selectedRequest(issuer, fixture.authentication, id, selection, sql);
            var request = new QueryAcceptanceRequest(PRINCIPAL, QueryRequestFingerprint.keyDigest("selected-key"),
                    valid.scopedRequestFingerprint(), null, true);
            var missing = new SqlSessionAdmission.Request(valid.query(), selection,
                    Optional.empty(), valid.rawRequestFingerprint());
            var otherIssuer = selectedRequest(issuer, foreign, id, selection, sql);
            var changed = selectedRequest(issuer, fixture.authentication, id,
                    new SqlSessionState.Selection(selection.sessionId(), selection.revision() + 1), sql);
            var otherSession = selectedRequest(issuer, fixture.authentication, id,
                    new SqlSessionState.Selection(UUID.randomUUID(), selection.revision()), sql);
            var otherStatement = selectedRequest(issuer, fixture.authentication, id, selection, "SELECT 2");
            for (var bad : List.of(missing, otherIssuer, changed, otherSession, otherStatement)) {
                assertThatThrownBy(() -> lifecycle.findSessionAcceptance(bad, bad.query(), request, sql))
                        .isInstanceOf(SecurityException.class);
            }
            assertThatThrownBy(() -> lifecycle.findSessionAcceptance(valid, valid.query().withTenantId("moved"),
                    request, sql)).isInstanceOf(SecurityException.class);
            assertThatThrownBy(() -> lifecycle.findSessionAcceptance(valid, valid.query(), request, "SELECT 2"))
                    .isInstanceOf(SecurityException.class);
            fixture.authentication.close();
            assertThatThrownBy(() -> lifecycle.findSessionAcceptance(valid, valid.query(), request, sql))
                    .isInstanceOf(SecurityException.class);
            assertThat(fixture.state.acceptanceReads).hasValue(0);
            assertThat(fixture.state.freezeWrites).hasValue(0);
            assertThat(fixture.objects.puts).hasValue(0);
        }
    }

    private static QuerySession ordinarySession(String queryId, ForegroundAuthenticationProof proof) {
        return new QuerySession(queryId, Map.of(), proof.identity(), TENANT, Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    @Test
    void metaSqlSessionSetRequiresEnrollmentAnchorFreezeAndAcceptedJournalAndReplays() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var opened = fixture.store.openOrReplay(owner(),
                    new SqlSessionState.Open(Sha256Digests.sha256Hex("open-key-1"),
                            Map.of("catalog", "lake", "schema", "sales"), 300_000L));
            assertThat(opened.selection().revision()).isZero();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            var selected = selectedRequest(issuer, fixture.authentication, queryId, opened.selection(),
                    "SET 'schema' = 'analytics'");
            var session = selected.query().withSqlSessionAdmission(selected.freeze(fixture.store));
            var request = fixture.acceptanceRequest(session, "session-key-1");
            String sql = "SET 'schema' = 'analytics'";
            var state = fixture.admissionOwner(queryId);
            state.bindSql(org.pangrova.parser.syntax.SqlDiagnostics.forReporting(sql));
            state.bindJournalGrant(anchor);
            var journal = new org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal();
            var local = org.pangrova.coordinator.query.QueryManagerCollaborators.journal(journal, null);
            var reservation = new java.util.concurrent.atomic.AtomicReference<ExecutionAnchor>();
            var lifecycle = new MetaQueryJournalLifecycle.Authority(fixture.provider,
                    id -> Optional.ofNullable(fixture.state.anchors.get(id)), fixture.authentication,
                    (grant, expiry) -> {
                        var frozen = fixture.state.admissions.get(queryId);
                        assertThat(expiry).isEqualTo(frozen.expiresAt());
                        assertThat(at(expiry)).isNotEqualTo(frozen.original().getAbsoluteDeadline());
                        return reservation.compareAndSet(null, grant);
                    }, fixture.exits::add).open(local, null);
            lifecycle.setOwner(COORDINATOR_ID);
            QueryAcceptanceAdmission accepted = lifecycle.acceptSession(queryId, sql, session, state,
                    request, 600_000L, anchor, fixture.tenant(session.userIdentity()));
            // Reservation, START, original PUT, readback and commit share the original request budget.
            assertThat(fixture.admissionChecks).hasSizeGreaterThanOrEqualTo(5)
                    .allSatisfy(check -> assertThat(check).isSameAs(fixture.admissionChecks.get(0)));
            assertThat(lifecycle.reserveCoordinatorStatement(state)).isTrue();
            assertThat(reservation.get()).isSameAs(anchor);
            assertThat(lifecycle.reserveCoordinatorStatement(state)).isFalse();
            assertThat(state.journalEvent(QueryState.QUEUED, () -> {
                throw new AssertionError("Missing original admission fact");
            }).sql()).isEqualTo("SET [redacted]");
            assertThat(journal.latestQueryEvent(queryId)).isEmpty();
            assertThat(state.hasJournalOwnership()).isTrue();
            assertThat(fixture.state.journal(queryId).draft().assignmentStatementSha()).isPresent();
            assertThat(accepted.newExecution()).isTrue();
            assertThat(accepted.acceptance().receipt().queryId()).isEqualTo(queryId);
            assertThat(fixture.objects.puts.get()).isEqualTo(1);
            assertThat(fixture.objects.putBudget).isPositive().isLessThan(Duration.ofSeconds(3));
            assertThat(fixture.objects.statBudget).isPositive().isLessThan(Duration.ofSeconds(3));
            assertThat(fixture.objects.readBudget).isPositive().isLessThanOrEqualTo(fixture.objects.statBudget);
            assertThat(fixture.state.journal(queryId).acknowledgedReads).isEqualTo(1);
            assertThat(fixture.state.journal(queryId).accepted).isTrue();

            var committed = fixture.store.set(session,
                    new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "analytics"));
            assertThat(committed.selection().revision()).isEqualTo(1);
            assertThat(committed.properties()).containsEntry("schema", "analytics");
            assertThat(fixture.store.activeHead(owner(), opened.selection().sessionId())).isEqualTo(committed);
            assertThat(fixture.store.mutationReceipt(owner(),
                    new SqlSessionState.ReceiptKey(opened.selection().sessionId(), queryId)))
                    .contains(committed);

            // Exact SET replay returns the original revision without mutating twice.
            var replayedSet = fixture.store.set(session,
                    new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "analytics"));
            assertThat(replayedSet).isEqualTo(committed);
            assertSqlSessionFailure(() -> fixture.store.set(session,
                    new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "other")),
                    SqlSessionFailureReason.MUTATION_CONFLICT);
            assertSqlSessionFailure(() -> fixture.store.current(owner(), opened.selection()),
                    SqlSessionFailureReason.REVISION_CONFLICT);

            // Meta retained acceptance replays the original query identity without executing again.
            var replay = fixture.provider.accept(queryId,
                    "SET 'schema' = 'analytics'", session, request, 600_000L, anchor, fixture::requireReady);
            assertThat(replay.newExecution()).isFalse();
            assertThat(replay.acceptance().receipt().queryId()).isEqualTo(queryId);
            assertThat(replay.acceptance().receipt().ownerEndpoint()).isEqualTo(fixture.state.readyQueryOwner());
            assertThat(replay.acceptance().requestFingerprint()).isEqualTo(request.requestFingerprint());
            assertThatThrownBy(() -> fixture.provider.accept(queryId,
                    "SET 'schema' = 'other'", session, request, 600_000L, anchor, fixture::requireReady))
                    .isInstanceOf(IdempotencyConflictException.class);

            var retry = selectedRequest(issuer, fixture.authentication, UUID.randomUUID().toString(),
                    opened.selection(), sql);
            var record = lifecycle.findSessionAcceptance(retry, retry.query(), request, sql).orElseThrow();
            assertThat(record.receipt().queryId()).isEqualTo(queryId);
            assertThat(fixture.objects.puts).hasValue(1);
            assertThat(fixture.state.freezeWrites).hasValue(1);

            // The same registered process can lose its projection while the session head advances.
            var retained = fixture.provider.replayRetained(session, request, "SET 'schema' = 'analytics'");
            assertThat(retained).isPresent();
            assertThat(retained.orElseThrow().receipt().queryId()).isEqualTo(queryId);
            assertThat(retained.orElseThrow().receipt().ownerEndpoint()).isEqualTo(fixture.state.readyQueryOwner());
            assertThat(retained.orElseThrow().requestFingerprint()).isEqualTo(request.requestFingerprint());
            assertThatThrownBy(() -> fixture.provider.replayRetained(session, request, "SET 'schema' = 'other'"))
                    .isInstanceOf(IdempotencyConflictException.class);
            assertThat(fixture.provider.replayRetained(session,
                    new QueryAcceptanceRequest(PRINCIPAL, Sha256Digests.sha256Hex("absent-key"),
                            request.requestFingerprint(), null, true),
                    "SET 'schema' = 'analytics'")).isEmpty();

            state.toFinisher().run();
            var context = new QueryTerminalCleanup.Context(queryId, state, "finished");
            // A lost foreground lease before reserve keeps the first attempt available.
            fixture.objects.loseForegroundOnPut = true;
            assertSqlSessionFailure(() -> lifecycle.terminal(context), SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.state.terminalReservations).hasValue(0);
            fixture.objects.loseForegroundOnPut = false;
            // The second lease check follows provider selection, immediately before dispatch.
            fixture.objects.liveChecksBeforeInterrupt = 2;
            try {
                assertThatThrownBy(() -> lifecycle.terminal(context))
                        .isInstanceOfSatisfying(StatusRuntimeException.class,
                                failure -> assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.CANCELLED));
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
            } finally {
                Thread.interrupted();
            }
            assertThat(fixture.state.terminalReservations).hasValue(0);
            assertThat(fixture.state.terminalStarts).hasValue(0);
            lifecycle.terminal(context);
            var admission = fixture.state.journal(queryId);
            var terminal = admission.terminal;
            var fact = state.journalEvent(QueryState.FINISHED, () -> {
                throw new AssertionError("Missing original terminal fact");
            });
            assertThat(terminal.phase).isEqualTo("TERMINAL");
            assertThat(terminal.accepted).isTrue();
            assertThat(terminal.event.terminalState()).isEqualTo(1);
            assertThat(terminal.event.eventId()).isEqualTo(fact.context().eventId()).isNotEqualTo(admission.event.eventId());
            assertThat(terminal.event.timestampMillis()).isEqualTo(fact.context().timestampMs());
            assertThat(terminal.acknowledgedReads).isEqualTo(1);
            assertThat(terminal.acknowledged.objectKey()).isNotEqualTo(admission.acknowledged.objectKey());
            assertCommittedInOrder(admission, 0);
            assertCommittedInOrder(terminal, admission.committedRevision);
            lifecycle.terminal(context);
            assertThat(fixture.state.terminalReservations).hasValue(1);
            assertThat(fixture.state.terminalStarts).hasValue(1);
            assertThat(fixture.state.terminalCommits).hasValue(1);
            assertThat(fixture.objects.puts).hasValue(2);
            assertThat(journal.latestQueryEvent(queryId)).isEmpty();
        }
    }

    private static CurrentSourceActorObservation boundedActor(CurrentSourceActorObservation actor,
            AnchorInstant deadline) {
        var expires = actor.getExpiresAt();
        if (Instant.ofEpochSecond(expires.getEpochSecond(), expires.getNano())
                .isAfter(Instant.ofEpochSecond(deadline.getEpochSecond(), deadline.getNano()))) {
            return actor.toBuilder().setExpiresAt(deadline).build();
        }
        return actor;
    }

    private static void assertCommittedInOrder(JournalState journal, long previous) {
        assertThat(journal.reservedRevision).isGreaterThan(previous);
        assertThat(journal.startedRevision).isGreaterThan(journal.reservedRevision);
        assertThat(journal.acknowledgedRevision).isGreaterThan(journal.startedRevision);
        assertThat(journal.verifiedRevision).isGreaterThan(journal.acknowledgedRevision);
        assertThat(journal.committedRevision).isGreaterThan(journal.verifiedRevision);
        assertThat(journal.primaryRevision).isEqualTo(journal.committedRevision);
    }

    @Test
    void drainCompletesOnlyTheOriginalAcceptedExecution() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var opened = fixture.openSession();
            String queryId = UUID.randomUUID().toString();
            String sql = "SELECT 1";
            var anchor = fixture.registerAnchor(queryId);
            var selected = selectedRequest(issuer, fixture.authentication, queryId, opened.selection(), sql);
            var session = selected.query().withSqlSessionAdmission(selected.freeze(fixture.store));
            var request = fixture.acceptanceRequest(session, "draining-" + queryId);
            var journal = new InMemoryQueryStateJournal();
            var lifecycle = fixture.lifecycle(journal);
            var state = fixture.admissionOwner(queryId);
            state.bindSql(org.pangrova.parser.syntax.SqlDiagnostics.forReporting(sql));
            state.bindJournalGrant(anchor);
            assertThat(lifecycle.acceptSession(queryId, sql, session, state, request, 600_000L, anchor,
                    fixture.tenant(session.userIdentity()))
                    .newExecution()).isTrue();
            var original = fixture.state.journal(queryId);
            assertCommittedInOrder(original, 0);

            String next = UUID.randomUUID().toString();
            var nextAnchor = fixture.registerAnchor(next);
            var nextSession = fixture.session(next, opened, opened.properties(), sql);
            fixture.state.membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
            assertAcceptedDenied(fixture, next, nextSession, nextAnchor, sql);
            assertSqlSessionFailure(() -> fixture.provider.replayRetained(session, request, sql),
                    SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.state.freezeWrites).hasValue(1);
            assertThat(fixture.state.journals).containsOnlyKeys(queryId);

            state.toFinisher().run();
            var context = new QueryTerminalCleanup.Context(queryId, state, "finished");
            fixture.state.coordinatorEnrolled = false;
            assertSqlSessionFailure(() -> lifecycle.terminal(context), SqlSessionFailureReason.UNAVAILABLE);
            fixture.state.coordinatorEnrolled = true;
            fixture.state.currentEnrollmentLeaf = fixture.state.issuerLeaf;
            assertThatThrownBy(() -> lifecycle.terminal(context)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("terminal owner differs");
            fixture.state.currentEnrollmentLeaf = fixture.state.coordinatorLeaf;
            fixture.state.coordinatorEnrollmentRevision++;
            assertThatThrownBy(() -> lifecycle.terminal(context)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("terminal owner differs");
            fixture.state.coordinatorEnrollmentRevision--;
            var fence = fixture.state.currentFence;
            fixture.state.afterEnrollment = () -> fixture.state.currentFence = fence.toBuilder().setToken(2).build();
            assertThatThrownBy(() -> lifecycle.terminal(context)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("terminal owner differs");
            fixture.state.currentFence = fence;
            fixture.state.afterEnrollment = () -> { };
            fixture.state.anchors.put(queryId, new ExecutionAnchor(queryId, COORDINATOR_ID, INCARNATION,
                    anchor.fencingToken() + 1, anchor.acquiredAt(), anchor.expiresAt()));
            assertThatThrownBy(() -> lifecycle.terminal(context)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("terminal owner differs");
            fixture.state.anchors.put(queryId, new ExecutionAnchor(queryId, COORDINATOR_ID, INCARNATION,
                    anchor.fencingToken(), anchor.acquiredAt(), Instant.now().minusMillis(1)));
            assertSqlSessionFailure(() -> lifecycle.terminal(context), SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.state.terminalReservations).hasValue(0);
            assertThat(fixture.objects.puts).hasValue(1);

            fixture.state.anchors.put(queryId, new ExecutionAnchor(queryId, COORDINATOR_ID, INCARNATION,
                    anchor.fencingToken(), anchor.acquiredAt(), anchor.expiresAt().plusSeconds(10)));
            lifecycle.terminal(context);
            lifecycle.terminal(context);
            assertCommittedInOrder(original.terminal, original.committedRevision);
            assertThat(fixture.state.terminalReservations).hasValue(1);
            assertThat(fixture.state.terminalStarts).hasValue(1);
            assertThat(fixture.state.terminalCommits).hasValue(1);
            assertThat(fixture.objects.puts).hasValue(2);
            assertThat(journal.latestQueryEvent(queryId)).isEmpty();
        }
    }

    @Test
    void expiredGrantStillDrainsOriginalWorkWhileTerminalStaysPending() throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var opened = fixture.openSession();
            String queryId = UUID.randomUUID().toString();
            String sql = "SET 'schema' = 'analytics'";
            var anchor = fixture.registerAnchor(queryId);
            var selected = selectedRequest(issuer, fixture.authentication, queryId, opened.selection(), sql);
            var session = selected.query().withSqlSessionAdmission(selected.freeze(fixture.store));
            var request = fixture.acceptanceRequest(session, "expired-" + queryId);
            var journal = new InMemoryQueryStateJournal();
            var lifecycle = fixture.lifecycle(journal);
            var state = fixture.admissionOwner(queryId);
            state.bindSql(org.pangrova.parser.syntax.SqlDiagnostics.forReporting(sql));
            state.bindJournalGrant(anchor);
            var tracker = new CoordinatorTaskTracker();
            var scope = state.bindConnectorAuthority(tracker.openQueryIssuance(queryId));
            assertThat(lifecycle.acceptSession(queryId, sql, session, state, request, 600_000L, anchor,
                    fixture.tenant(session.userIdentity()))
                    .newExecution()).isTrue();
            assertThat(lifecycle.reserveCoordinatorStatement(state)).isTrue();
            var progress = new ArrayList<String>();
            var execution = new QueryExecutionCleanup() {
                @Override public void cancelDispatchedTasks(String id) {
                    assertThat(tracker.sealQueryIssuance(id)).isEmpty();
                    progress.add("cancel");
                }

                @Override public boolean tryCleanupQuery(String id, ExecutionAnchor grant) {
                    assertThat(grant).isSameAs(anchor);
                    if (!tracker.tryClaimQueryCleanup(id)) return false;
                    scope.cleanupMetadata().requireSuccess();
                    progress.add("drain");
                    return true;
                }

                @Override public boolean tryCleanupUnadmittedQuery(String id) {
                    throw new AssertionError("Accepted query requires its original execution");
                }
            };
            var cleanup = new QueryTerminalCleanup(execution, lifecycle::terminal,
                    ignored -> progress.add("published"), ignored -> progress.add("retired"), System::nanoTime);
            try (var operation = scope.enterOperation()) {
                // An expired lease disappears from the live-owner projection.
                fixture.state.anchors.remove(queryId);
                assertThat(state.tryTransition(QueryState.CANCELLED)).isTrue();
                assertThatThrownBy(() -> cleanup.complete(queryId, state, "expired"))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("live original grant");
                assertThat(progress).containsExactly("cancel");
                assertThat(fixture.exits).isEmpty();
            }
            assertThatThrownBy(() -> cleanup.complete(queryId, state, "expired"))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("live original grant");
            assertThat(fixture.exits).containsExactly(anchor);
            assertThatThrownBy(() -> cleanup.complete(queryId, state, "expired"))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("live original grant");
            assertThat(fixture.exits).containsExactly(anchor);
            assertThat(progress).containsExactly("cancel", "cancel", "drain");
            assertThat(cleanup.isPending(queryId)).isTrue();
            assertThat(state.terminalEffectsApplied()).isFalse();
            assertThat(state.physicalCleanupApplied()).isFalse();
            assertThat(state.status().drained()).isFalse();
            assertThat(fixture.state.terminalReservations).hasValue(0);
            assertThat(fixture.objects.puts).hasValue(1);
            assertThat(journal.latestQueryEvent(queryId)).isEmpty();
        }
    }

    @Test
    void missingTerminalAckCannotReenterProviderTransfer() throws Exception {
        checkTerminalRecovery(TerminalFault.MISSING_ACK, "STARTED");
    }

    @Test
    void rejectedTerminalVerificationCannotReenterProviderTransfer() throws Exception {
        checkTerminalRecovery(TerminalFault.REJECT_VERIFY, "ACKNOWLEDGED");
    }

    @Test
    void lostTerminalCommitReceiptIsConfirmedOnlyByTheOriginalPair() throws Exception {
        checkTerminalRecovery(TerminalFault.LOST_COMMIT_RECEIPT, "TERMINAL");
    }

    private void checkTerminalRecovery(TerminalFault fault, String expectedPhase) throws Exception {
        try (var issuer = new SignedOidcIssuer(); var fixture = new Fixture(List.of(oauth(issuer)))) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            String sql = "SET 'schema' = 'analytics'";
            var selected = selectedRequest(issuer, fixture.authentication, queryId, opened.selection(), sql);
            var session = selected.query().withSqlSessionAdmission(selected.freeze(fixture.store));
            var request = fixture.acceptanceRequest(session, "session-" + queryId);
            var state = fixture.admissionOwner(queryId);
            state.bindSql(org.pangrova.parser.syntax.SqlDiagnostics.forReporting(sql));
            state.bindJournalGrant(anchor);
            var live = new java.util.concurrent.atomic.AtomicReference<>(state);
            java.util.function.Function<String, QueryStateMachine> states = id -> queryId.equals(id) ? live.get() : null;
            var tasks = CoordinatorBootstrap.metaTaskSelectionEmitter(() -> {
                throw new AssertionError("SET cannot dispatch a Worker task");
            }, fixture.location, fixture.objects, new org.pangrova.coordinator.task.CoordinatorTaskTracker(),
                    new org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker(), states, temporary);
            var factory = fixture.queryRuntime(issuer, UUID.randomUUID().toString());
            var journal = factory.createStateJournal(new org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity(
                    "domain", INCARNATION), tasks, ignored -> null, states);
            var local = org.pangrova.coordinator.query.QueryManagerCollaborators.journal(journal, null);
            var lifecycle = fixture.journalAuthority().open(local, null);
            lifecycle.setOwner(COORDINATOR_ID);
            assertThat(lifecycle.acceptSession(queryId, sql, session, state, request, 600_000L, anchor,
                    fixture.tenant(session.userIdentity()))
                    .newExecution()).isTrue();
            state.toFinisher().run();
            var context = new QueryTerminalCleanup.Context(queryId, state, "finished");
            fixture.state.terminalFault = fault;
            assertSqlSessionFailure(() -> lifecycle.terminal(context), SqlSessionFailureReason.UNAVAILABLE);
            var admission = journal.latestQueryEvent(queryId).orElseThrow();
            assertThat(admission.state()).isEqualTo("QUEUED");
            assertThatThrownBy(() -> journal.appendQueryEventSync(admission))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("original Meta admission");
            var terminal = fixture.state.journal(queryId).terminal;
            assertThat(terminal.phase).isEqualTo(expectedPhase);
            assertThat(terminal.acknowledgedReads).isEqualTo(fault == TerminalFault.MISSING_ACK ? 0 : 1);
            assertThat(fixture.state.terminalResolutions).hasValue(fault == TerminalFault.REJECT_VERIFY ? 0 : 1);

            // Even after the fault clears, the only permissible retry is a read of the accepted pair.
            long reads = fixture.state.acceptanceReads.get();
            fixture.state.terminalFault = TerminalFault.NONE;
            boolean committed = fault == TerminalFault.LOST_COMMIT_RECEIPT;
            if (committed) {
                lifecycle.terminal(context);
            } else {
                assertThatThrownBy(() -> lifecycle.terminal(context))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("terminal event remains unconfirmed");
            }
            assertThat(fixture.state.acceptanceReads).hasValue(reads + 1);
            assertThat(terminal.phase).isEqualTo(expectedPhase);
            assertThat(terminal.accepted).isEqualTo(committed);
            assertThat(fixture.state.terminalReservations).hasValue(1);
            assertThat(fixture.state.terminalStarts).hasValue(1);
            assertThat(fixture.state.terminalCommits).hasValue(committed ? 1 : 0);
            assertThat(fixture.objects.puts).hasValue(2);
            assertThat(journal.latestQueryEvent(queryId).orElseThrow().state())
                    .isEqualTo(committed ? "FINISHED" : "QUEUED");
            live.set(null);
            assertThat(journal.latestQueryEvent(queryId)).isEmpty();
            lifecycle.close();
            assertThat(journal.isDrained()).isTrue();
            assertThatThrownBy(() -> journal.latestQueryEvent(queryId)).isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void sourceCapacityStopsSetAdmissionBeforeMutation() throws Exception {
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            String sql = "SET 'schema' = 'analytics'";
            var session = fixture.session(queryId, opened, opened.properties(), sql);
            var mutation = new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "analytics");
            fixture.provider.accept(queryId, sql, session,
                    fixture.acceptanceRequest(session, "capacity-freeze"), 600_000L, anchor,
                    fixture::requireReady);
            fixture.state.admissionCapacity = true;
            assertJournalUnavailable(() -> fixture.store.set(session, mutation));
            assertThat(fixture.state.freezeWrites).hasValue(1);
            assertThat(fixture.state.admissionReads).hasValue(1);
            fixture.state.admissionCapacity = false;
            fixture.state.admissionFull = true;
            assertJournalUnavailable(() -> fixture.store.set(session, mutation));
            assertThat(fixture.state.freezeWrites).hasValue(1);
            assertThat(fixture.state.admissionReads).hasValue(2);
            assertThat(fixture.state.assignmentReceipts).isEmpty();
        }
    }

    @Test
    void setChecksTheExactFrozenOriginalWithoutIssuingAnotherAdmission() throws Exception {
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            String sql = "SET 'schema' = 'analytics'";
            var session = fixture.session(queryId, opened, opened.properties(), sql);
            var mutation = new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "analytics");
            fixture.provider.accept(queryId, sql, session,
                    fixture.acceptanceRequest(session, "check-freeze"), 600_000L, anchor,
                    fixture::requireReady);
            assertThat(fixture.state.freezeWrites.get()).isEqualTo(1);
            var frozen = fixture.state.admissions.get(queryId);

            var committed = fixture.store.set(session, mutation);
            assertThat(committed.selection().revision()).isEqualTo(1);
            assertThat(fixture.state.freezeWrites.get()).isEqualTo(1);
            assertThat(fixture.state.admissionReads.get()).isEqualTo(1);
            assertThat(fixture.state.admissions.get(queryId)).isSameAs(frozen);
            assertThat(fixture.state.assignmentReceipts).hasSize(1);
        }
    }

    @Test
    void setCannotReplaceAnIssuerOrRestoreAMissingFreeze() throws Exception {
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            String sql = "SET 'schema' = 'analytics'";
            var session = fixture.session(queryId, opened, opened.properties(), sql);
            var mutation = new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "analytics");
            fixture.provider.accept(queryId, sql, session,
                    fixture.acceptanceRequest(session, "missing-freeze"), 600_000L, anchor,
                    fixture::requireReady);
            long revision = fixture.state.issuerEnrollmentRevision;
            fixture.state.issuerEnrollmentRevision++;
            assertSqlSessionFailure(() -> fixture.store.set(session, mutation), SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.state.admissionReads.get()).isZero();
            fixture.state.issuerEnrollmentRevision = revision;
            fixture.state.admissions.remove(queryId);
            assertSqlSessionFailure(() -> fixture.store.set(session, mutation), SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.state.admissionReads.get()).isEqualTo(1);
            assertThat(fixture.state.freezeWrites.get()).isEqualTo(1);
            assertThat(fixture.state.admissions).isEmpty();
            assertThat(fixture.state.assignmentReceipts).isEmpty();
        }
    }

    @Test
    void replayUsesOnlyTheReadyOriginalCoordinatorAndNeverIssuesASecondAssignment() throws Exception {
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            String sql = "SET 'schema' = 'analytics'";
            String id = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(id);
            var session = fixture.session(id, opened, opened.properties(), sql);
            var request = fixture.acceptanceRequest(session, "exact-owner");
            assertThat(fixture.provider.accept(id, sql, session, request, 600_000L, anchor,
                    fixture::requireReady).newExecution()).isTrue();

            var state = fixture.state;
            var original = state.currentFence;
            var spoof = new QueryOwnerEndpoint(COORDINATOR_ID, INCARNATION, "other.example", 9000, "foreign");
            var forged = new QueryAcceptanceRequest(request.principal(), request.idempotencyKeyDigest(),
                    request.requestFingerprint(), spoof, true);
            var retained = fixture.provider.replayRetained(session, forged, sql).orElseThrow();
            assertThat(retained.receipt().ownerEndpoint()).isEqualTo(state.readyQueryOwner());
            assertThat(retained.receipt().ownerEndpoint().routeTicket()).isNull();
            assertThat(retained.receipt().queryId()).isEqualTo(id);
            var verified = new QueryAcceptanceRequest(request.principal(), request.idempotencyKeyDigest(),
                    request.requestFingerprint(), state.readyQueryOwner(), true);
            org.assertj.core.api.ThrowableAssert.ThrowingCallable replay =
                    () -> fixture.provider.replayRetained(session, verified, sql);
            for (var identity : List.of(original.getIdentity().toBuilder().setCoordinatorId("coordinator-b"),
                    original.getIdentity().toBuilder().setIncarnation("restarted"))) {
                state.currentFence = original.toBuilder().setIdentity(identity).build();
                assertSqlSessionFailure(replay, SqlSessionFailureReason.UNAVAILABLE);
                assertSqlSessionFailure(() -> fixture.provider.accept(id, sql, session, verified, 600_000L, anchor,
                        fixture::requireReady),
                        SqlSessionFailureReason.UNAVAILABLE);
            }
            state.currentFence = original;
            state.coordinatorEnrolled = false;
            assertSqlSessionFailure(replay, SqlSessionFailureReason.UNAVAILABLE);
            state.coordinatorEnrolled = true;
            state.currentEnrollmentLeaf = state.issuerLeaf;
            assertSqlSessionFailure(replay, SqlSessionFailureReason.UNAVAILABLE);
            state.currentEnrollmentLeaf = state.coordinatorLeaf;
            state.coordinatorEnrollmentRevision++;
            assertSqlSessionFailure(replay, SqlSessionFailureReason.UNAVAILABLE);
            state.coordinatorEnrollmentRevision--;
            state.membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED;
            assertSqlSessionFailure(replay, SqlSessionFailureReason.UNAVAILABLE);
            state.membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY;
            state.afterEnrollment = () -> state.currentFence = original.toBuilder().setToken(2).build();
            assertSqlSessionFailure(replay, SqlSessionFailureReason.UNAVAILABLE);
            assertThat(state.freezeWrites).hasValue(1);
            assertThat(fixture.objects.puts).hasValue(1);
            assertThat(state.journals).containsOnlyKeys(id);
        }
    }

    @Test
    void failedReadbackRetainsExactAcknowledgmentAndReplayCannotUploadAgain() throws Exception {
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            String sql = "SET 'schema' = 'analytics'";
            var session = fixture.session(queryId, opened, opened.properties(), sql);
            var request = fixture.acceptanceRequest(session, "readback-key");
            fixture.objects.failOpen = true;
            assertThatThrownBy(() -> fixture.provider.accept(queryId, sql, session, request, 600_000L, anchor,
                    fixture::requireReady))
                    .isInstanceOf(IllegalStateException.class)
                    .hasRootCauseMessage("fixture readback failed");
            var journal = fixture.state.journal(queryId);
            assertThat(journal.phase).isEqualTo("ACKNOWLEDGED");
            assertThat(journal.acknowledged.version()).isEqualTo("journal-v1");
            assertThat(journal.accepted).isFalse();
            assertThat(journal.acknowledgedReads).isEqualTo(1);
            assertThat(fixture.objects.readBudget).isPositive();
            fixture.objects.failOpen = false;
            assertSqlSessionFailure(() -> fixture.provider.accept(queryId, sql, session, request, 600_000L, anchor,
                    fixture::requireReady),
                    SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.objects.puts.get()).isEqualTo(1);
            assertThat(journal.phase).isEqualTo("ACKNOWLEDGED");
        }
    }

    @Test
    void drainDuringInitialPutPreservesOnlyOriginalCustody() throws Exception {
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            String queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            String sql = "SELECT 1";
            var session = fixture.session(queryId, opened, opened.properties(), sql);
            var request = fixture.acceptanceRequest(session, "drain-in-flight");
            fixture.objects.afterPut = () ->
                    fixture.state.membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
            assertThatThrownBy(() -> fixture.provider.accept(queryId, sql, session, request, 600_000L, anchor,
                    fixture::requireReady))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("Coordinator is not ready");
            var original = fixture.state.journal(queryId);
            assertThat(original.phase).isEqualTo("ACKNOWLEDGED");
            assertThat(original.acknowledged.version()).isEqualTo("journal-v1");
            assertThat(original.acknowledgedReads).isZero();
            assertThat(original.accepted).isFalse();
            assertThat(fixture.objects.puts).hasValue(1);
        }
    }

    @Test
    void losingForegroundDuringPutStillAcknowledgesWithoutReadback() throws Exception {
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            String sql = "SET 'schema' = 'analytics'";
            var session = fixture.session(queryId, opened, opened.properties(), sql);
            fixture.objects.loseForegroundOnPut = true;
            assertAcceptedDenied(fixture, queryId, session, anchor, sql);
            var journal = fixture.state.journal(queryId);
            assertThat(journal.phase).isEqualTo("ACKNOWLEDGED");
            assertThat(journal.acknowledged.version()).isEqualTo("journal-v1");
            assertThat(journal.accepted).isFalse();
            assertThat(journal.acknowledgedReads).isZero();
            assertThat(fixture.objects.statBudget).isNull();
            assertThat(fixture.objects.puts.get()).isEqualTo(1);
        }
    }

    @Test
    void acknowledgedSelectionMustMatchOriginalVersionAndRevisionBeforeIo() throws Exception {
        try (var fixture = new Fixture()) {
            for (boolean changeVersion : List.of(true, false)) {
                fixture.state.changedVersion = changeVersion;
                fixture.state.changedRevision = !changeVersion;
                var opened = fixture.openSession();
                var queryId = UUID.randomUUID().toString();
                var anchor = fixture.registerAnchor(queryId);
                String sql = "SET 'schema' = 'analytics'";
                var session = fixture.session(queryId, opened, opened.properties(), sql);
                var request = fixture.acceptanceRequest(session, "different-" + queryId);
                assertThatThrownBy(() -> fixture.provider.accept(queryId, sql, session, request, 600_000L, anchor,
                        fixture::requireReady))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("ACK does not match");
                var journal = fixture.state.journal(queryId);
                assertThat(journal.phase).isEqualTo("ACKNOWLEDGED");
                assertThat(journal.acknowledgedReads).isEqualTo(1);
                assertThat(fixture.objects.statBudget).isNull();
                assertThat(fixture.objects.readBudget).isNull();
            }
            assertThat(fixture.objects.puts.get()).isEqualTo(2);
        }
    }

    @Test
    void metaSqlSessionSetFailsClosedForEachMissingPrerequisite() throws Exception {
        // Missing coordinator enrollment.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            fixture.state.coordinatorEnrolled = false;
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertAcceptedDenied(fixture, queryId, session, anchor, "SET 'schema' = 'analytics'");
            assertThat(fixture.state.journal(queryId)).isNull();
        }
        // Missing Coordinator membership Ready lease.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            fixture.state.membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED;
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertAcceptedDenied(fixture, queryId, session, anchor, "SET 'schema' = 'analytics'");
            assertThat(fixture.state.journal(queryId)).isNull();
        }
        // Missing dedicated AuthenticationIssuer enrollment/channel authority.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            fixture.state.issuerEnrolled = false;
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertAcceptedDenied(fixture, queryId, session, anchor, "SET 'schema' = 'analytics'");
        }
        // Missing execution anchor.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = new ExecutionAnchor(queryId, COORDINATOR_ID, INCARNATION, 7L,
                    Instant.now().minusSeconds(1), Instant.now().plusSeconds(60));
            fixture.state.anchors.remove(queryId);
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertAcceptedDenied(fixture, queryId, session, anchor, "SET 'schema' = 'analytics'");
            assertSqlSessionFailure(() -> fixture.store.set(session,
                    new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "analytics")),
                    SqlSessionFailureReason.UNAVAILABLE);
        }
        // Missing SourceAuthority FreezeQuery admission.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            fixture.state.denyFreeze = true;
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertAcceptedDenied(fixture, queryId, session, anchor, "SET 'schema' = 'analytics'");
            assertThat(fixture.state.journal(queryId)).isNull();
        }
        // SET cannot create a new FreezeQuery, even with an active execution anchor.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            String sql = "SET 'schema' = 'analytics'";
            var session = fixture.session(queryId, opened, opened.properties(), sql);
            var mutation = new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "analytics");
            assertSqlSessionFailure(() -> fixture.store.set(session, mutation), SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.state.freezeWrites.get()).isZero();
            assertThat(fixture.state.admissions).isEmpty();

            // Missing QueryJournal accepted record: even an exact live FreezeQuery cannot authorize SET.
            fixture.provider.accept(queryId, sql, session,
                    fixture.acceptanceRequest(session, "missing-journal"), 600_000L, anchor,
                    fixture::requireReady);
            assertThat(fixture.state.journals.remove(queryId).accepted).isTrue();
            assertSqlSessionFailure(() -> fixture.store.set(session, mutation), SqlSessionFailureReason.UNAVAILABLE);
            assertThat(fixture.state.admissions).containsKey(queryId);
            assertThat(fixture.state.admissionReads.get()).isEqualTo(1);
            assertThat(fixture.state.assignmentReceipts).isEmpty();
            assertThat(fixture.state.journal(queryId)).isNull();
        }
        // Missing dedicated QueryJournalProvider enrollment.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            fixture.state.providerEnrolled = false;
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertAcceptedDenied(fixture, queryId, session, anchor, "SET 'schema' = 'analytics'");
        }
        // Missing provisioned execution-owner budget/journal provider policy qualification.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            fixture.state.budgetProvisioned = false;
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertAcceptedDenied(fixture, queryId, session, anchor, "SET 'schema' = 'analytics'");
        }
        // Qualified policy differs from configured storage route.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            fixture.state.policyScopeOverride = "99".repeat(32);
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertThatThrownBy(() -> fixture.provider.accept(queryId, "SET 'schema' = 'analytics'",
                    session, fixture.acceptanceRequest(session, "policy-key"), 600_000L, anchor,
                    fixture::requireReady))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("provider policy differs");
            assertThat(fixture.objects.puts.get()).isZero();
            assertThat(fixture.state.journal(queryId).accepted).isFalse();
        }
        // Missing active tenant membership.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            fixture.state.tenantActive = false;
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertAcceptedDenied(fixture, queryId, session, anchor, "SET 'schema' = 'analytics'");
        }
        // Missing durable object write path fails closed before ACK/commit.
        try (var fixture = new Fixture()) {
            var opened = fixture.openSession();
            var queryId = UUID.randomUUID().toString();
            var anchor = fixture.registerAnchor(queryId);
            fixture.objects.failPut = true;
            var session = fixture.session(queryId, opened, opened.properties(), "SET 'schema' = 'analytics'");
            assertThatThrownBy(() -> fixture.provider.accept(queryId, "SET 'schema' = 'analytics'",
                    session, fixture.acceptanceRequest(session, "io-key"), 600_000L, anchor,
                    fixture::requireReady))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("provider I/O");
            assertThat(fixture.state.journal(queryId).accepted).isFalse();
            assertSqlSessionFailure(() -> fixture.store.set(session,
                    new SqlSessionState.Mutation(queryId, opened.selection(), "schema", "analytics")),
                    SqlSessionFailureReason.UNAVAILABLE);
        }
    }

    private static void assertAcceptedDenied(Fixture fixture, String queryId, QuerySession session,
            ExecutionAnchor anchor, String sql) {
        assertThatThrownBy(() -> fixture.provider.accept(queryId, sql, session,
                fixture.acceptanceRequest(session, "key-" + queryId), 600_000L, anchor,
                fixture::requireReady))
                .isInstanceOf(SqlSessionException.class)
                .extracting(failure -> ((SqlSessionException) failure).reason())
                .isEqualTo(SqlSessionFailureReason.UNAVAILABLE);
    }

    private static SqlSessionState.Owner owner() {
        return new SqlSessionState.Owner(TENANT, PRINCIPAL);
    }

    private static void assertSqlSessionFailure(org.assertj.core.api.ThrowableAssert.ThrowingCallable call,
            SqlSessionFailureReason reason) {
        assertThatThrownBy(call).isInstanceOf(SqlSessionException.class)
                .extracting(failure -> ((SqlSessionException) failure).reason()).isEqualTo(reason);
    }

    private static AnchorInstant at(Instant instant) {
        return AnchorInstant.newBuilder().setEpochSecond(instant.getEpochSecond())
                .setNano(instant.getNano()).build();
    }

    private static RaftLogId log(long index) {
        return RaftLogId.newBuilder().setTerm(1).setNodeId(0).setIndex(index).build();
    }

    private static ByteString bytes(byte[] value) { return ByteString.copyFrom(value); }
    private static ByteString hexBytes(String hex) { return ByteString.copyFrom(HexFormat.of().parseHex(hex)); }
    private static String hex(byte[] value) { return HexFormat.of().formatHex(value); }
    private static byte[] uuidBytes(UUID id) {
        return ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).array();
    }
    private static UUID uuid(byte[] value) {
        var buffer = ByteBuffer.wrap(value);
        return new UUID(buffer.getLong(), buffer.getLong());
    }
    private static byte[] fixed(int tag) { byte[] v = new byte[32]; Arrays.fill(v, (byte) tag); return v; }
    private static String leafHex(Path pem) throws Exception {
        try (var in = Files.newInputStream(pem)) {
            return Sha256Digests.sha256Hex(CertificateFactory.getInstance("X.509")
                    .generateCertificate(in).getEncoded());
        }
    }

    private final class Fixture implements AutoCloseable {
        QueryStateMachine admissionOwner(String id) {
            var owner = new QueryStateMachine(false, PRINCIPAL);
            owner.setTenantId(TENANT);
            state.terminalOwners.put(id, owner);
            return owner;
        }

        private final List<MetaCallDeadline> admissionChecks = new java.util.concurrent.CopyOnWriteArrayList<>();
        final TestTlsAuthority authority;
        final TestTlsAuthority.Identity serverId;
        final TestTlsAuthority.Identity coordinatorId;
        final TestTlsAuthority.Identity issuerId;
        final TestTlsAuthority.Identity providerId;
        final State state;
        final Server server;
        final MetaClient coordinatorClient;
        final MetaClient issuerClient;
        final MetaClient providerClient;
        final ObjectLocation location;
        final MemoryObjects objects = new MemoryObjects();
        final ReadRoute sourceRoute;
        final ReadRoute executionRoute;
        final CoordinatorMetaSqlSessionAdmission admission;
        final MetaSqlSessionStore store;
        final MetaQueryJournalPublisher provider;
        final AuthenticationManager authentication;
        final List<ExecutionAnchor> exits = new ArrayList<>();
        final WorkService work;

        Fixture() throws Exception {
            this(List.of());
        }

        Fixture(List<Authenticator> authenticators) throws Exception {
            authority = new TestTlsAuthority(temporary);
            var serverIdentity = authority.issue("meta", "localhost", false);
            var coordinator = authority.issue("coordinator", "localhost", false);
            var issuerIdentity = authority.issue("authentication-issuer", "localhost", false);
            var providerIdentity = authority.issue("query-journal-provider", "localhost", false);
            serverId = serverIdentity;
            coordinatorId = coordinator;
            issuerId = issuerIdentity;
            providerId = providerIdentity;
            sourceRoute = ReadRoute.newBuilder().setClusterIncarnation(bytes(CLUSTER)).setGroupId(bytes(GROUP))
                    .setScopeId(bytes(SOURCE_SCOPE)).setOwnerEpoch(1).setDirectoryRevision(1)
                    .setAuthorityEpoch(1).build();
            executionRoute = sourceRoute.toBuilder().setScopeId(bytes(EXECUTION_SCOPE)).build();
            location = ObjectLocation.forRoot("query-journal", StorageType.S3,
                    "s3://bucket/private/query-journal", "https://storage.invalid", "region",
                    Map.of(), Map.of());
            state = new State(leafHex(coordinator.certificateChain()),
                    leafHex(issuerIdentity.certificateChain()), leafHex(providerIdentity.certificateChain()),
                    location, sourceRoute, executionRoute);
            work = new WorkService(state);
            var ssl = GrpcSslContexts.forServer(serverIdentity.certificateChain().toFile(),
                    serverIdentity.privateKey().toFile()).trustManager(authority.root().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                    .sslContext(ssl)
                    .intercept(new LeafInterceptor())
                    .addService(new SourceService(state))
                    .addService(work)
                    .addService(new JournalService(state, objects))
                    .build().start();
            String serverPin = leafHex(serverIdentity.certificateChain());
            coordinatorClient = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost", CLUSTER,
                    GROUP, authority.root(), coordinator.certificateChain(), coordinator.privateKey(), serverPin));
            issuerClient = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost", CLUSTER,
                    GROUP, authority.root(), issuerIdentity.certificateChain(), issuerIdentity.privateKey(),
                    serverPin));
            providerClient = new MetaClient(new MetaClientConfig("localhost", server.getPort(), "localhost", CLUSTER,
                    GROUP, authority.root(), providerIdentity.certificateChain(), providerIdentity.privateKey(),
                    serverPin));
            var process = new MetaQueryOwner() {
                @Override public CoordinatorProcessFence currentProcessFence() {
                    return state.currentFence;
                }
                @Override public CurrentCoordinatorEnrollment readEnrollment(Instant deadline) {
                    if (!state.coordinatorEnrolled) {
                        return CurrentCoordinatorEnrollment.getDefaultInstance();
                    }
                    var enrollment = CurrentCoordinatorEnrollment.newBuilder()
                            .setRoute(sourceRoute)
                            .setIdentity(state.currentFence.getIdentity()).setMemberFence(state.currentFence)
                            .setCertificateSha256(hexBytes(state.currentEnrollmentLeaf))
                            .setEnrollmentRevision(state.coordinatorEnrollmentRevision)
                            .setRootApplied(log(100))
                            .setObservedAt(at(Instant.now().minusMillis(10))).build();
                    state.afterEnrollment.run();
                    return enrollment;
                }
            };
            var issuer = SelectedMetaScope.bind(issuerClient, sourceRoute).sourceIssuerAuthority();
            admission = new CoordinatorMetaSqlSessionAdmission(process,
                    id -> Optional.ofNullable(state.anchors.get(id)),
                    CoordinatorMetaSqlSessionAdmission.issuerClient(issuer));
            store = new MetaSqlSessionStore(issuer, ignored -> Optional.empty(), admission);
            provider = new MetaQueryJournalPublisher(
                    new MetaQueryJournalPublisher.Authorities(process, workflow -> {
                        workflow.requireLive();
                        admissionChecks.add(workflow);
                        requireReady();
                    },
                            this::requireExistingExecution, ignored -> state.readyQueryOwner(),
                            (requester, target, deadline, workflow) -> {
                                assertThat(requester).isEqualTo(state.currentFence);
                                assertThat(target.ownerId()).isEqualTo(COORDINATOR_ID);
                                assertThat(target.incarnation()).isEqualTo(INCARNATION);
                                state.afterEnrollment.run();
                                return state.peer.orElseThrow(() -> new IllegalStateException("Peer not Ready"));
                            }, issuer,
                            new MetaTenantMembership(SelectedMetaScope.bind(coordinatorClient, sourceRoute)
                                    .sourceCatalogAuthority(),
                                    ignored -> requireReady()),
                            SelectedMetaScope.bind(coordinatorClient, executionRoute).queryJournalAuthority(),
                            SelectedMetaScope.bind(issuerClient, executionRoute).queryJournalAuthority(),
                            SelectedMetaScope.bind(providerClient, executionRoute).queryJournalAuthority()),
                    location, objects, Duration.ofSeconds(5));
            authentication = new AuthenticationManager(authenticators);
        }

        UserIdentity authenticatedUser(SignedOidcIssuer issuer) throws Exception {
            return authentication.authenticateForeground(new AuthenticationRequest(null, null,
                    issuer.token("pangrova", true, PRINCIPAL), null, Map.of(), "127.0.0.1"))
                    .proof().orElseThrow().identity();
        }

        // The original membership authority loses readiness exactly at the selected mTLS boundary.
        // The journal and execution lease remain live to distinguish the two authorizations.
        private VerifiedTenant tenantUntil(UserIdentity identity, AtomicLong cutoff) {
            // The first actor proof is used to read the receipt. The second authorizes a fresh write.
            long lastLive = cutoff.get() + (cutoff == state.issuerReads || cutoff == state.providerReads ? 1 : 0);
            var source = SelectedMetaScope.bind(coordinatorClient, sourceRoute).sourceCatalogAuthority();
            var membership = new MetaTenantMembership(source, ignored -> {
                requireReady();
                if (cutoff.get() > lastLive) throw new IllegalStateException("Membership no longer current");
            });
            return new MetaTenantAdmission(membership, store.callTimeout())
                    .resolveTenant(identity, ignored -> new LocalUsage(0, 0));
        }

        private VerifiedTenant tenant(UserIdentity identity) {
            return new MetaTenantAdmission(sessionMembership().tenants(), store.callTimeout())
                    .resolveTenant(identity, ignored -> new LocalUsage(0, 0));
        }

        private MetaSqlSessionMembership sessionMembership() {
            var source = SelectedMetaScope.bind(coordinatorClient, sourceRoute).sourceCatalogAuthority();
            return new MetaSqlSessionMembership(store, new MetaTenantMembership(source, ignored -> requireReady()));
        }

        CoordinatorBootstrapConfig queryConfig(SignedOidcIssuer issuer, String peerKey) {
            var core = new CoordinatorBootstrapConfig.CoreConfig(COORDINATOR_ID, 0,
                    CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, CoordinatorDeploymentRole.QUERY,
                    "127.0.0.1");
            var defaults = CoordinatorBootstrapConfig.FeatureFlags.allDisabled();
            var flags = new CoordinatorBootstrapConfig.FeatureFlags(false, true, true, false, false, false,
                    true, false, false, false, false, false, false, defaults.shuffleMode(), List.of(),
                    defaults.shuffleProvider(), Map.of());
            var security = new CoordinatorBootstrapConfig.SecurityConfig(
                    Optional.of(CoordinatorAuthenticatorFactories.select("OAUTH2")),
                    "query-admission-test-internal-secret", Map.of("issuerUri", issuer.uri(), "audience", "pangrova"),
                    peerKey);
            return new CoordinatorBootstrapConfig(core, flags, CoordinatorBootstrapConfig.QueryConfig.defaults(),
                    CoordinatorBootstrapConfig.TransportConfig.defaults(),
                    CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), null, security, null);
        }

        QueryRuntimeFactory queryRuntime(SignedOidcIssuer issuer, String peerKey) {
            var config = queryConfig(issuer, peerKey);
            return new QueryRuntimeFactory(new QueryRuntimeFactory.Dependencies(
                    config, null, null, null, null, Optional.of(sessionMembership()),
                    Optional.of(new InMemoryWorkerRegistry()), Optional.of(journalAuthority())));
        }

        QueryManager statusManager(SignedOidcIssuer issuer) {
            return StatusOnlyQueryManagerFixture.create(
                    new org.pangrova.coordinator.worker.WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry()),
                    new org.pangrova.coordinator.task.CoordinatorTaskTracker(), new InMemoryQueryStateJournal(),
                    queryRuntime(issuer, UUID.randomUUID().toString()).tenantAdmission());
        }

        SqlSessionHttp http(SignedOidcIssuer issuer) throws Exception {
            return http(issuer, null, null, null);
        }

        SqlSessionHttp http(SignedOidcIssuer issuer, QueryManager queries, String id, QueryPeerRouting peers)
                throws Exception {
            var membership = QueryBootstrap.sessionMembership(sessionMembership(), store);
            // An authenticator may assert tenant_id only after the actual signed token has been verified.
            var authenticator = new OAuth2Authenticator() {
                @Override public AuthenticationResult authenticate(AuthenticationRequest request) {
                    var original = super.authenticate(request);
                    String claim = state.tenantClaim;
                    if (!original.success() || claim == null) return original;
                    var user = original.userIdentity();
                    return AuthenticationResult.success(new UserIdentity(user.principal(), user.groups(),
                            Map.of("tenant_id", claim), user.authenticatedAt()));
                }
            };
            authenticator.init(Map.of("issuerUri", issuer.uri(), "audience", "pangrova"));
            var manager = new AuthenticationManager(List.of(authenticator));
            return new SqlSessionHttp(manager, new SqlSessionResource(membership, manager),
                    issuer.token("pangrova", true, PRINCIPAL), queries, id, INCARNATION, peers);
        }

        private void requireReady() {
            if (!state.ready()) throw new IllegalStateException("Coordinator is not ready");
            objects.requireLive();
        }

        private void requireExistingExecution(MetaCallDeadline workflow) {
            workflow.requireLive();
            if (!state.existingExecutionLive()) throw new IllegalStateException("Coordinator hard lease unavailable");
            objects.requireLive();
        }

        private MetaQueryJournalLifecycle.Authority journalAuthority() {
            return new MetaQueryJournalLifecycle.Authority(provider,
                    id -> Optional.ofNullable(state.anchors.get(id)), authentication,
                    (grant, expiry) -> grant.equals(state.anchors.get(grant.executionId())), exits::add);
        }

        MetaQueryJournalLifecycle lifecycle(InMemoryQueryStateJournal journal) {
            var local = org.pangrova.coordinator.query.QueryManagerCollaborators.journal(journal, null);
            var lifecycle = journalAuthority().open(local, null);
            lifecycle.setOwner(COORDINATOR_ID);
            return lifecycle;
        }

        SqlSessionState openSession() {
            return store.openOrReplay(owner(), new SqlSessionState.Open(
                    Sha256Digests.sha256Hex("open-" + UUID.randomUUID()),
                    Map.of("catalog", "lake", "schema", "sales"), 300_000L));
        }

        ExecutionAnchor registerAnchor(String queryId) {
            var now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            var anchor = new ExecutionAnchor(queryId, COORDINATOR_ID, INCARNATION, 7L,
                    now.minusSeconds(1), now.plusSeconds(120));
            state.anchors.put(queryId, anchor);
            return anchor;
        }

        QuerySession session(String queryId, SqlSessionState stateValue, Map<String, String> effective,
                String sql) {
            String raw = Sha256Digests.sha256Hex("raw-" + queryId + "-" + sql);
            String scoped = Sha256Digests.sha256Hex("pangrova-sql-session-v1\0" + TENANT + "\0"
                    + stateValue.selection().sessionId() + "\0" + stateValue.selection().revision() + "\0" + raw);
            var admitted = new SqlSessionAdmission(queryId, stateValue, effective, Optional.empty(), raw, scoped);
            return new QuerySession(queryId, effective,
                    new UserIdentity(PRINCIPAL, Set.of(), Map.of(), Instant.now()), TENANT, Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                    OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.of(admitted));
        }

        QueryAcceptanceRequest acceptanceRequest(QuerySession session, String key) {
            var admitted = session.sqlSessionAdmission().orElseThrow();
            return new QueryAcceptanceRequest(PRINCIPAL, Sha256Digests.sha256Hex(key),
                    admitted.scopedRequestFingerprint(), null, true);
        }

        @Override public void close() throws Exception {
            authentication.close();
            coordinatorClient.close();
            issuerClient.close();
            providerClient.close();
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            authority.close();
        }
    }

    private static final class LeafInterceptor implements ServerInterceptor {
        @Override public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
                Metadata headers, ServerCallHandler<ReqT, RespT> next) {
            String leaf = "";
            SSLSession session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
            try {
                Certificate peer = session == null ? null : session.getPeerCertificates()[0];
                if (peer != null) leaf = Sha256Digests.sha256Hex(peer.getEncoded());
            } catch (Exception ignored) {
                leaf = "invalid";
            }
            return Contexts.interceptCall(Context.current().withValue(CLIENT_LEAF, leaf), call, headers, next);
        }
    }

    private static final class State {
        final String coordinatorLeaf;
        final String issuerLeaf;
        final String providerLeaf;
        final ObjectLocation location;
        final ReadRoute sourceRoute;
        final ReadRoute executionRoute;
        final AtomicLong applied = new AtomicLong(100);
        final AtomicLong revision = new AtomicLong(100);
        final AtomicLong issuerReads = new AtomicLong();
        final AtomicLong providerReads = new AtomicLong();
        final AtomicLong initialReservations = new AtomicLong();
        final AtomicLong freezeWrites = new AtomicLong();
        final AtomicLong admissionReads = new AtomicLong();
        final AtomicLong setRequests = new AtomicLong();
        volatile Optional<ReadyEndpoint> peer = Optional.empty();
        volatile boolean coordinatorEnrolled = true;
        volatile String currentEnrollmentLeaf;
        volatile CoordinatorProcessFence currentFence = CoordinatorProcessFence.newBuilder()
                .setIdentity(CoordinatorProcessIdentity.newBuilder()
                        .setCoordinatorId(COORDINATOR_ID).setIncarnation(INCARNATION))
                .setGeneration(1).setToken(1).build();
        volatile Runnable afterEnrollment = () -> { };
        volatile long coordinatorEnrollmentRevision = 4L;
        volatile boolean issuerEnrolled = true;
        volatile long issuerEnrollmentRevision = 7L;
        volatile boolean providerEnrolled = true;
        volatile long providerEnrollmentRevision = 9L;
        volatile CoordinatorMemberLifecycle membership = CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY;
        volatile SourceAuthorityUnavailable.Reason acceptanceOutage;
        volatile boolean admissionCapacity;
        volatile boolean admissionFull;
        volatile boolean freezeFull;
        final AtomicLong rejectedFreezes = new AtomicLong();
        volatile boolean loseInitialReservationReceipt;
        volatile boolean budgetProvisioned = true;
        volatile boolean journalPolicyQualified = true;
        volatile boolean competingClose;
        final java.util.concurrent.atomic.AtomicInteger closeWrites = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicInteger closedReads = new java.util.concurrent.atomic.AtomicInteger();
        final Map<ByteString, SourceAuthorityMutationRequest> closeRequests = new ConcurrentHashMap<>();
        volatile boolean tenantActive = true;
        final AtomicLong membershipReads = new AtomicLong();
        final AtomicLong sessionReads = new AtomicLong();
        volatile String membershipTenant = TENANT;
        volatile TenantQueryLimits queryLimits = new TenantQueryLimits(0, 64, 10_000, 1L << 40);
        volatile boolean omitScanLimit;
        volatile String tenantClaim;
        volatile boolean expiredMembership;
        volatile AnchorInstant membershipExpiry;
        volatile AnchorInstant issuerDeadline;
        volatile AnchorInstant sessionReadDeadline;
        volatile AnchorInstant sessionWriteDeadline;
        volatile Runnable beforeIssuerReply = () -> { };
        volatile Runnable beforeActiveHeadReply = () -> { };
        volatile boolean denyFreeze;
        volatile String policyScopeOverride;
        volatile boolean changedVersion;
        volatile boolean changedRevision;
        volatile TerminalFault terminalFault = TerminalFault.NONE;
        final AtomicLong terminalReservations = new AtomicLong();
        final AtomicLong terminalStarts = new AtomicLong();
        final AtomicLong terminalCommits = new AtomicLong();
        final AtomicLong acceptanceReads = new AtomicLong();
        final AtomicLong terminalResolutions = new AtomicLong();
        final Map<String, ExecutionAnchor> anchors = new ConcurrentHashMap<>();
        final Map<UUID, SessionRecord> sessions = new ConcurrentHashMap<>();
        final Map<OpenIdentity, SessionRecord> openReceipts = new ConcurrentHashMap<>();
        final Map<String, Assignment> assignmentReceipts = new ConcurrentHashMap<>();
        final Map<String, FreezeRecord> admissions = new ConcurrentHashMap<>();
        final Map<String, JournalState> journals = new ConcurrentHashMap<>();
        final Map<String, String> idempotency = new ConcurrentHashMap<>();

        boolean ready() {
            return membership == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY;
        }

        boolean existingExecutionLive() {
            return ready() || membership == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING;
        }

        QueryOwnerEndpoint readyQueryOwner() {
            if (!ready()) throw new IllegalStateException("Coordinator is not ready");
            var identity = currentFence.getIdentity();
            return new QueryOwnerEndpoint(identity.getCoordinatorId(), identity.getIncarnation(),
                    "coordinator.example", 18080);
        }

        State(String coordinatorLeaf, String issuerLeaf, String providerLeaf, ObjectLocation location,
                ReadRoute sourceRoute, ReadRoute executionRoute) {
            this.coordinatorLeaf = coordinatorLeaf;
            this.currentEnrollmentLeaf = coordinatorLeaf;
            this.issuerLeaf = issuerLeaf;
            this.providerLeaf = providerLeaf;
            this.location = location;
            this.sourceRoute = sourceRoute;
            this.executionRoute = executionRoute;
        }

        JournalState journal(String queryId) { return journals.get(queryId); }
        JournalState transfer(String queryId, boolean terminal) {
            var original = journals.get(queryId);
            return terminal && original != null ? original.terminal : original;
        }
        ReadRoute rootRoute(ReadRoute route) { return route.toBuilder().setScopeId(bytes(ROOT_SCOPE)).build(); }
        void assertSessionDeadlines(boolean mutation) {
            assertThat(membershipExpiry).isNotNull();
            assertThat(issuerDeadline).isEqualTo(membershipExpiry);
            assertThat(mutation ? sessionWriteDeadline : sessionReadDeadline).isEqualTo(membershipExpiry);
        }

        CurrentSourceActorObservation issuerActor(ReadRoute route) {
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            return CurrentSourceActorObservation.newBuilder().setRoute(route).setRootRoute(rootRoute(route))
                    .setRegistryRoute(route).setApplied(log(100))
                    .setObservedAt(at(now.minusMillis(10))).setExpiresAt(at(now.plusSeconds(2)))
                    .setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER)
                    .setCertificateSha256(hexBytes(issuerLeaf))
                    .setEnrollmentRevision(issuerEnrollmentRevision)
                    .setEnrollmentSha256(bytes(fixed(0x11)))
                    .setPermanentProcessSha256(bytes(fixed(0x22))).build();
        }
        CurrentSourceActorObservation providerActor(ReadRoute route) {
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            return CurrentSourceActorObservation.newBuilder().setRoute(route).setRootRoute(rootRoute(route))
                    .setRegistryRoute(route).setApplied(log(100))
                    .setObservedAt(at(now.minusMillis(10))).setExpiresAt(at(now.plusSeconds(2)))
                    .setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_QUERY_JOURNAL_PROVIDER)
                    .setCertificateSha256(hexBytes(providerLeaf))
                    .setEnrollmentRevision(providerEnrollmentRevision)
                    .setEnrollmentSha256(bytes(fixed(0x33)))
                    .setPermanentProcessSha256(bytes(fixed(0x44))).build();
        }
        long nextApplied() { return applied.incrementAndGet(); }
        long nextRevision() { return revision.incrementAndGet(); }
        final Map<String, QueryStateMachine> terminalOwners = new ConcurrentHashMap<>();
        QueryJournalProviderPolicyObservation policy() {
            String scope = policyScopeOverride == null ? location.revisionScopeSha256() : policyScopeOverride;
            return QueryJournalProviderPolicyObservation.newBuilder()
                    .setProvider(RootScopeArchivePolicy.Provider.S3)
                    .setProviderScopeSha256(hexBytes(scope))
                    .setExactKeyPrefix(location.baseKey())
                    .setSignerSha256(bytes(fixed(0x55)))
                    .setMaximumEventBytes(65_536)
                    .setProviderPolicySha256(bytes(fixed(0x66)))
                    .setProviderAcceptanceSha256(bytes(fixed(0x77))).build();
        }
    }

    private record Assignment(SessionRecord revision, SourceSqlProperty property) {}

    private record OpenIdentity(String tenant, String principal, String key) {}

    private record SessionRecord(UUID id, long revision, Instant expiresAt, long lifetimeMillis,
            List<SourceSqlProperty> properties, boolean closed, String openKeyHex, String tenant,
            String principal) {
        SessionRecord with(long nextRevision, List<SourceSqlProperty> nextProperties, boolean nextClosed) {
            return new SessionRecord(id, nextRevision, expiresAt, lifetimeMillis, nextProperties,
                    nextClosed, openKeyHex, tenant, principal);
        }
    }

    private record FreezeRecord(String query, String tenant, String principal,
            SourceIssuerIntentCodec.QueryOrigin origin, String rawFingerprint, String scopedFingerprint,
            String admissionSha, Instant admittedAt,
            Instant expiresAt, List<SourceIssuerIntentCodec.Property> properties,
            SourceAuthorityMutationRequest original, long cellRevision) {}

    private record ObjectRefData(int provider, String scopeHex, String objectKey, String version,
            long size, String contentSha) {}

    private record DraftRecord(String executionId, String ownerId, String ownerIncarnation, long fence,
            String coordinatorCert, long coordinatorRevision, String tenant, String principal,
            String idempotencySha, String requestFingerprint, String admissionSha,
            Optional<String> assignmentStatementSha, boolean explicitKey, long retentionMillis,
            UUID eventId, long timestampMillis, String acceptanceSha, int provider, String scopeHex,
            String objectKey, long size, String contentSha, String draftSha, byte[] reserveBody,
            byte[] targetBytes) {
        List<SourceSqlProperty> sourceProperties() { return List.of(); }
    }

    private enum TerminalFault { NONE, MISSING_ACK, REJECT_VERIFY, LOST_COMMIT_RECEIPT }

    private record TransferEvent(int terminalState, UUID eventId, long timestampMillis, String draftSha,
            byte[] reserveBody, byte[] targetBytes, TransferTarget target) {}

    private static final class JournalState {
        final DraftRecord draft;
        final TransferEvent event;
        volatile JournalState terminal;
        String phase = "RESERVED";
        String startSha;
        AnchorInstant startDeadline;
        QueryJournalMutationReceipt reservation;
        QueryJournalMutationReceipt started;
        long primaryRevision;
        long reservedRevision;
        long startedRevision;
        long acknowledgedRevision;
        long verifiedRevision;
        long committedRevision;
        int acknowledgedReads;
        ObjectRefData acknowledged;
        boolean accepted;

        JournalState(DraftRecord draft, TransferEvent event) {
            this.draft = draft;
            this.event = event;
        }

        void advance(QueryJournalMutationResponse result) {
            var receipt = result.hasEntered() ? result.getEntered().getReceipt() : result.getReceipt();
            if (receipt.getAppliedRevision() <= primaryRevision) {
                throw new IllegalStateException("Journal transition did not advance the selected primary");
            }
            primaryRevision = receipt.getAppliedRevision();
            switch (receipt.getProgress().getActionValue()) {
                case 2, 7 -> {
                    reservation = receipt;
                    reservedRevision = primaryRevision;
                }
                case 3, 8 -> {
                    started = receipt;
                    startedRevision = primaryRevision;
                }
                case 4, 9 -> acknowledgedRevision = primaryRevision;
                case 5, 10 -> verifiedRevision = primaryRevision;
                case 6, 11 -> committedRevision = primaryRevision;
                default -> throw new IllegalStateException("Unknown journal transition");
            }
        }

        DraftRecord draft() { return draft; }
    }

    private static final class ByteReader {
        private final byte[] data;
        private int offset;
        ByteReader(byte[] data) { this.data = data; }
        int u8() { return data[offset++] & 0xff; }
        long i64() {
            long value = ByteBuffer.wrap(data, offset, 8).getLong();
            offset += 8;
            return value;
        }
        byte[] bytes(int count) {
            if (count < 0 || offset + count > data.length) throw new IllegalArgumentException("truncated");
            byte[] value = Arrays.copyOfRange(data, offset, offset + count);
            offset += count;
            return value;
        }
        String text() { return new String(bytes(shortValue()), StandardCharsets.UTF_8); }
        int shortValue() {
            int value = ((data[offset] & 0xff) << 8) | (data[offset + 1] & 0xff);
            offset += 2;
            return value;
        }
        int remaining() { return data.length - offset; }
        byte[] rest() { return bytes(remaining()); }
    }

    /** One accepted execution on the same controlled mTLS peer as the issued admission. */
    private static final class WorkService extends ExecutionOwnerServiceGrpc.ExecutionOwnerServiceImplBase {
        private final State state;
        private volatile ExecutionOwnerMutationRequest reserved;

        WorkService(State state) { this.state = state; }

        private PersistedExecutionOwnership.Builder owner(String id) {
            var anchor = state.anchors.get(id);
            return PersistedExecutionOwnership.newBuilder().setVersion(1).setRetired(false)
                    .setQueryTenant(state.admissions.get(id).tenant())
                    .setRecoveryDrainState(0).setAnchor(CurrentExecutionAnchor.newBuilder()
                            .setExecutionId(id).setOwnerId(anchor.ownerId())
                            .setOwnerIncarnation(anchor.ownerIncarnation())
                            .setFencingToken(anchor.fencingToken()).setAcquiredAt(at(anchor.acquiredAt()))
                            .setExpiresAt(at(anchor.expiresAt())));
        }

        @Override
        public void readExecutionOwnership(ReadExecutionOwnershipRequest request,
                StreamObserver<ReadExecutionOwnershipResponse> out) {
            var observation = ExecutionOwnershipObservation.newBuilder().setRoute(request.getRoute())
                    .setApplied(log(state.nextApplied())).setExecutionId(request.getExecutionId())
                    .setObservedAt(at(Instant.now().truncatedTo(ChronoUnit.MICROS)))
                    .setOwner(owner(request.getExecutionId())).setRetirementReady(false);
            out.onNext(ReadExecutionOwnershipResponse.newBuilder().setObservation(observation).build());
            out.onCompleted();
        }

        @Override
        public void mutateExecutionOwner(ExecutionOwnerMutationRequest request,
                StreamObserver<ExecutionOwnerMutationResponse> out) {
            var response = ExecutionOwnerMutationResponse.newBuilder();
            var frozen = state.admissions.get(request.getExecutionId());
            var deadline = request.getAbsoluteDeadline();
            var end = Instant.ofEpochSecond(deadline.getEpochSecond(), deadline.getNano());
            if (!state.coordinatorLeaf.equals(CLIENT_LEAF.get()) || !state.currentFence.equals(request.getOwner())
                    || !request.hasReserveCoordinatorWork() || reserved != null || frozen == null
                    || end.isAfter(frozen.expiresAt())) {
                response.setRejected(ExecutionOwnerRejected.newBuilder()
                        .setReason(ExecutionOwnerRejected.Reason.PERMISSION_DENIED));
            } else {
                reserved = request;
                var action = request.getReserveCoordinatorWork();
                var expected = action.getExpected();
                var work = ExecutionCoordinatorWork.newBuilder().setDomainId(action.getDomainId())
                        .setToken(expected.getFencingToken()).setIncarnationId(expected.getOwnerIncarnation())
                        .setExited(false);
                response.setReceipt(ExecutionOwnerMutationReceipt.newBuilder().setOwner(request.getOwner())
                        .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256())
                        .setOriginalDeadline(deadline).setAppliedRevision(state.nextApplied())
                        .setAnchor(owner(request.getExecutionId()).setVersion(2).setCoordinatorWork(work)));
            }
            out.onNext(response.build());
            out.onCompleted();
        }
    }

    private static final class SourceService extends SourceAuthorityServiceGrpc.SourceAuthorityServiceImplBase {
        private final State state;
        SourceService(State state) { this.state = state; }

        private boolean issuerCall() { return state.issuerLeaf.equals(CLIENT_LEAF.get()) && state.issuerEnrolled; }

        @Override public void readSourceCatalogAcl(ReadSourceCatalogAclRequest request,
                StreamObserver<ReadSourceCatalogAclResponse> out) {
            state.membershipReads.incrementAndGet();
            var expected = ReadSourceCatalogAclRequest.newBuilder().setRoute(state.sourceRoute)
                    .setPrincipal(PRINCIPAL).setAbsoluteDeadline(request.getAbsoluteDeadline())
                    .setResolveTenantFromPrincipal(true).setMembershipOnly(true).build();
            if (!state.coordinatorLeaf.equals(CLIENT_LEAF.get()) || !state.coordinatorEnrolled
                    || !state.ready() || !request.equals(expected)) {
                out.onNext(ReadSourceCatalogAclResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build());
            } else {
                Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
                state.membershipExpiry = at(state.expiredMembership ? now.minusMillis(1) : now.plusSeconds(2));
                var observed = SourceTenantMembershipObservation.newBuilder()
                        .setRoute(request.getRoute()).setApplied(log(100))
                        .setObservedAt(at(now.minusMillis(50)))
                        .setObservationExpiresAt(state.membershipExpiry)
                        .setAuthorizationRevision(50).setPrincipal(PRINCIPAL);
                if (state.tenantActive) {
                    var limits = state.queryLimits;
                    observed.setTenant(state.membershipTenant).setMaxConcurrentQueries(limits.maxConcurrentQueries())
                            .setMaxQueuedQueries(limits.maxQueuedQueries())
                            .setMaxDailyQueryCount(limits.maxDailyQueryCount());
                    if (!state.omitScanLimit) observed.setMaxDailyScanBytes(limits.maxDailyScanBytes());
                }
                out.onNext(ReadSourceCatalogAclResponse.newBuilder().setMembership(observed).build());
            }
            out.onCompleted();
        }

        @Override public void readCurrentSourceActor(ReadCurrentSourceActorRequest request,
                StreamObserver<ReadCurrentSourceActorResponse> out) {
            if (!issuerCall() || request.getExpectedRole()
                    != RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER) {
                out.onNext(ReadCurrentSourceActorResponse.getDefaultInstance());
                out.onCompleted();
                return;
            }
            state.issuerDeadline = request.getAbsoluteDeadline();
            state.issuerReads.incrementAndGet();
            state.beforeIssuerReply.run();
            out.onNext(ReadCurrentSourceActorResponse.newBuilder().setObservation(
                    boundedActor(state.issuerActor(request.getRoute()), request.getAbsoluteDeadline())).build());
            out.onCompleted();
        }

        @Override public void mutateSourceAuthority(SourceAuthorityMutationRequest request,
                StreamObserver<SourceAuthorityMutationResponse> out) {
            try {
                if (!issuerCall()) { unavailable(out, SourceAuthorityUnavailable.Reason.PERMISSION_DENIED); return; }
                if (state.freezeFull && request.hasFreezeQuery()) {
                    state.rejectedFreezes.incrementAndGet();
                    out.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
                    return;
                }
                var result = switch (request.getActionCase()) {
                    case SESSION -> sessionMutation(request);
                    case FREEZE_QUERY -> freezeMutation(request);
                    default -> SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                            SourceAuthorityUnavailable.newBuilder()
                                    .setReason(SourceAuthorityUnavailable.Reason.UNSUPPORTED)).build();
                };
                out.onNext(result);
            } catch (RuntimeException failure) {
                out.onNext(SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
            }
            out.onCompleted();
        }

        private synchronized SourceAuthorityMutationResponse sessionMutation(SourceAuthorityMutationRequest request) {
            state.sessionWriteDeadline = request.getAbsoluteDeadline();
            byte[] body = request.getSession().getCanonicalOriginalBody().toByteArray();
            if (body.length == 0) return unavailableReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE);
            ByteReader reader = new ByteReader(body);
            String tenant = reader.text();
            String principal = reader.text();
            byte[] cert = reader.bytes(32);
            long certRevision = reader.i64();
            int action = reader.u8();
            if (!state.tenantActive || !Arrays.equals(cert, hexBytes(state.issuerLeaf).toByteArray())
                    || certRevision != state.issuerEnrollmentRevision) {
                return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            long revision = state.nextRevision();
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            if (action == 1) {
                UUID sessionId = uuid(reader.bytes(16));
                byte[] key = reader.bytes(32);
                String keyHex = hex(key);
                List<SourceSqlProperty> properties = readProperties(reader);
                long lifetime = reader.i64();
                var keyOwner = new OpenIdentity(tenant, principal, keyHex);
                var existing = state.openReceipts.get(keyOwner);
                if (existing != null) {
                    if (!existing.properties().equals(properties) || existing.lifetimeMillis() != lifetime) {
                        return unavailableReason(SourceAuthorityUnavailable.Reason.CONFLICT);
                    }
                    return sessionReceipt(request, revision, existing);
                }
                if (state.sessions.values().stream().filter(s -> tenant.equals(s.tenant())
                        && principal.equals(s.principal()) && !s.closed() && now.isBefore(s.expiresAt())).count() >= 8) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.SQL_SESSION_ACTIVE_QUOTA);
                }
                var record = new SessionRecord(sessionId, 0L, now.plusMillis(lifetime), lifetime,
                        properties, false, keyHex, tenant, principal);
                state.sessions.put(sessionId, record);
                state.openReceipts.put(keyOwner, record);
                return sessionReceipt(request, revision, record);
            }
            if (action == 2) {
                state.setRequests.incrementAndGet();
                UUID sessionId = uuid(reader.bytes(16));
                long expectedRevision = reader.i64();
                byte[] operation = reader.bytes(reader.shortValue());
                String executionId = reader.text();
                String ownerId = reader.text();
                String ownerIncarnation = reader.text();
                long fence = reader.i64();
                byte[] coordinatorCert = reader.bytes(32);
                long coordinatorRevision = reader.i64();
                int propertyTag = reader.u8();
                String value = reader.text();
                var current = state.sessions.get(sessionId);
                if (current == null || current.closed() || current.revision() != expectedRevision) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.CONFLICT);
                }
                if (!state.coordinatorEnrolled || !state.ready() || !state.budgetProvisioned
                        || !state.journalPolicyQualified
                        || !Arrays.equals(coordinatorCert, hexBytes(state.coordinatorLeaf).toByteArray())
                        || coordinatorRevision != state.coordinatorEnrollmentRevision) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                }
                var anchor = state.anchors.get(executionId);
                if (anchor == null || !anchor.ownerId().equals(ownerId)
                        || !anchor.ownerIncarnation().equals(ownerIncarnation)
                        || anchor.fencingToken() != fence || !anchor.expiresAt().isAfter(now)) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                }
                var freeze = state.admissions.get(executionId);
                if (freeze == null || !freeze.tenant().equals(tenant) || !freeze.principal().equals(principal)
                        || !freeze.origin().equals(new SourceIssuerIntentCodec.Session(sessionId, expectedRevision))
                        || now.isBefore(freeze.admittedAt()) || !now.isBefore(freeze.expiresAt())) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                }
                var journal = state.journal(executionId);
                if (journal == null || !journal.accepted) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                }
                String operationText = new String(operation, StandardCharsets.UTF_8);
                if (!journal.draft().executionId().equals(executionId)
                        || !journal.draft().tenant().equals(tenant)
                        || !journal.draft().principal().equals(principal)
                        || !journal.draft().admissionSha().equals(freeze.admissionSha())
                        || !journal.draft().requestFingerprint().equals(freeze.scopedFingerprint())
                        || !state.idempotency.containsKey(principal + ":" + journal.draft().idempotencySha())) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                }
                SourceIssuerIntentCodec.Property property = metaProperty(propertyTag, value);
                String statement = SourceIssuerIntentCodec.assignmentStatementCommitment(
                        freeze.admissionSha(), property);
                if (!journal.draft().assignmentStatementSha().equals(Optional.of(statement))) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                }
                var assigned = wireProperty(propertyTag, value);
                var updated = current.with(expectedRevision + 1, mergeProperty(current.properties(), assigned), false);
                state.sessions.put(sessionId, updated);
                state.assignmentReceipts.put(sessionId + ":" + hex(operation), new Assignment(updated, assigned));
                return sessionReceipt(request, revision, updated);
            }
            if (action == 3) {
                UUID sessionId = uuid(reader.bytes(16));
                var current = state.sessions.get(sessionId);
                if (current == null || !current.tenant().equals(tenant) || !current.principal().equals(principal)) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE);
                }
                var prior = state.closeRequests.putIfAbsent(request.getOperationId(), request);
                if (prior != null) {
                    if (!prior.getIntentSha256().equals(request.getIntentSha256())
                            || !prior.getAbsoluteDeadline().equals(request.getAbsoluteDeadline())) {
                        return unavailableReason(state.competingClose ? SourceAuthorityUnavailable.Reason.CONFLICT
                                : SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                    }
                    return sessionReceipt(request, revision, current);
                }
                state.closeWrites.incrementAndGet();
                var closed = current.with(current.revision(), current.properties(), true);
                state.sessions.put(sessionId, closed);
                return sessionReceipt(request, revision, closed);
            }
            return unavailableReason(SourceAuthorityUnavailable.Reason.UNSUPPORTED);
        }

        private SourceAuthorityMutationResponse freezeMutation(SourceAuthorityMutationRequest request) {
            state.freezeWrites.incrementAndGet();
            if (state.denyFreeze) return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            byte[] body = request.getFreezeQuery().getCanonicalOriginalBody().toByteArray();
            ByteReader reader = new ByteReader(body);
            String tenant = reader.text();
            String principal = reader.text();
            byte[] cert = reader.bytes(32);
            long certRevision = reader.i64();
            String query = reader.text();
            SourceIssuerIntentCodec.QueryOrigin origin = switch (reader.u8()) {
                case 1 -> new SourceIssuerIntentCodec.Session(uuid(reader.bytes(16)), reader.i64());
                case 2 -> new SourceIssuerIntentCodec.Ordinary();
                default -> throw new IllegalArgumentException("unknown query origin");
            };
            String rawFingerprint = hex(reader.bytes(32));
            List<SourceSqlProperty> wireProperties = readProperties(reader);
            if (reader.remaining() != 0) throw new IllegalArgumentException("trailing freeze body");
            if (!state.tenantActive || !Arrays.equals(cert, hexBytes(state.issuerLeaf).toByteArray())
                    || certRevision != state.issuerEnrollmentRevision) {
                return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            var deadline = request.getAbsoluteDeadline();
            var absolute = Instant.ofEpochSecond(deadline.getEpochSecond(), deadline.getNano());
            if (!now.isBefore(absolute)) return unavailableReason(SourceAuthorityUnavailable.Reason.DEADLINE);
            List<SourceIssuerIntentCodec.Property> properties = javaProperties(wireProperties);
            var existing = state.admissions.get(query);
            FreezeRecord admission;
            if (existing != null) {
                // A changed deadline changes the original digest, even if the SQL body is identical.
                if (!request.equals(existing.original())) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                }
                if (!existing.tenant().equals(tenant) || !existing.principal().equals(principal)
                        || !existing.origin().equals(origin)
                        || !existing.rawFingerprint().equals(rawFingerprint)
                        || !existing.properties().equals(properties)) {
                    return unavailableReason(SourceAuthorityUnavailable.Reason.CONFLICT);
                }
                admission = existing;
            } else {
                Instant expiresAt;
                if (origin instanceof SourceIssuerIntentCodec.Session session) {
                    var current = state.sessions.get(session.session());
                    if (current == null || !current.tenant().equals(tenant) || !current.principal().equals(principal)
                            || current.closed() || current.revision() != session.revision()
                            || !now.isBefore(current.expiresAt())
                            || !sameProperties(current.properties(), wireProperties)) {
                        return unavailableReason(SourceAuthorityUnavailable.Reason.CONFLICT);
                    }
                    expiresAt = current.expiresAt();
                } else {
                    if (!TENANT.equals(tenant) || !PRINCIPAL.equals(principal) || !properties.isEmpty()) {
                        return unavailableReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
                    }
                    expiresAt = absolute;
                }
                Instant admittedAt = now.minusMillis(1).truncatedTo(ChronoUnit.MICROS);
                var subject = new SourceIssuerIntentCodec.Owner(tenant, principal);
                String scoped = SourceIssuerIntentCodec.scopedRequestCommitment(subject, origin, rawFingerprint);
                String sha = SourceIssuerIntentCodec.admissionCommitment(subject, query, origin,
                        rawFingerprint, properties, admittedAt, expiresAt);
                admission = new FreezeRecord(query, tenant, principal, origin, rawFingerprint,
                        scoped, sha, admittedAt, expiresAt, properties, request, state.nextRevision());
                state.admissions.put(query, admission);
            }
            var receipt = SourceAuthorityMutationReceipt.newBuilder()
                    .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256())
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(admission.cellRevision())
                    .setQueryFrozen(SourceQueryFrozenOutcome.newBuilder()
                            .setAdmissionSha256(hexBytes(admission.admissionSha()))
                            .setAdmittedAt(at(admission.admittedAt()))
                            .setExpiresAt(at(admission.expiresAt()))).build();
            return SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt).build();
        }

        private static SourceAuthorityMutationResponse sessionReceipt(SourceAuthorityMutationRequest request,
                long revision, SessionRecord record) {
            var outcome = SourceSqlSessionOutcome.newBuilder().setSessionId(bytes(uuidBytes(record.id())))
                    .setRevision(record.revision()).setExpiresAt(at(record.expiresAt()))
                    .addAllProperties(record.properties()).setClosed(record.closed()).build();
            var receipt = SourceAuthorityMutationReceipt.newBuilder()
                    .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256())
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(revision)
                    .setSqlSession(outcome).build();
            return SourceAuthorityMutationResponse.newBuilder().setReceipt(receipt).build();
        }

        private static SourceAuthorityMutationResponse unavailableReason(SourceAuthorityUnavailable.Reason reason) {
            return SourceAuthorityMutationResponse.newBuilder().setUnavailable(
                    SourceAuthorityUnavailable.newBuilder().setReason(reason)).build();
        }

        private static void unavailable(StreamObserver<SourceAuthorityMutationResponse> out,
                SourceAuthorityUnavailable.Reason reason) {
            out.onNext(unavailableReason(reason));
            out.onCompleted();
        }

        @Override public void readSourceQueryAdmission(ReadSourceQueryAdmissionRequest request,
                StreamObserver<ReadSourceQueryAdmissionResponse> out) {
            state.admissionReads.incrementAndGet();
            if (state.admissionFull) {
                out.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
                return;
            }
            if (state.admissionCapacity) {
                out.onNext(ReadSourceQueryAdmissionResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.CAPACITY)).build());
                out.onCompleted();
                return;
            }
            var selected = state.admissions.values().stream()
                    .filter(value -> value.original().equals(request.getOriginal())).findFirst();
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            var status = request.getStatusDeadline();
            if (!issuerCall() || !state.tenantActive || selected.isEmpty()
                    || !now.isBefore(Instant.ofEpochSecond(status.getEpochSecond(), status.getNano()))
                    || now.isBefore(selected.orElseThrow().admittedAt())
                    || !now.isBefore(selected.orElseThrow().expiresAt())) {
                out.onNext(ReadSourceQueryAdmissionResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build());
            } else {
                var frozen = selected.orElseThrow();
                var observation = SourceQueryAdmissionObservation.newBuilder()
                        .setRoute(frozen.original().getRoute()).setApplied(log(state.revision.get()))
                        .setCellRevision(frozen.cellRevision()).setObservedAt(at(now))
                        .setTenant(frozen.tenant()).setPrincipal(frozen.principal())
                        .setQueryOperationId(ByteString.copyFromUtf8(frozen.query()))
                        .setAdmittedAt(at(frozen.admittedAt())).setExpiresAt(at(frozen.expiresAt()))
                        .setRawRequestFingerprint(hexBytes(frozen.rawFingerprint()))
                        .setScopedRequestFingerprint(hexBytes(frozen.scopedFingerprint()))
                        .setEffectivePropertiesSha256(hexBytes(
                                SourceIssuerIntentCodec.propertiesCommitment(frozen.properties())))
                        .setAdmissionSha256(hexBytes(frozen.admissionSha()));
                if (frozen.origin() instanceof SourceIssuerIntentCodec.Session session) {
                    observation.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_SESSION)
                            .setSessionId(bytes(uuidBytes(session.session()))).setSessionRevision(session.revision());
                } else {
                    observation.setOrigin(SourceQueryOrigin.SOURCE_QUERY_ORIGIN_ORDINARY);
                }
                out.onNext(ReadSourceQueryAdmissionResponse.newBuilder().setObservation(observation).build());
            }
            out.onCompleted();
        }

        @Override public void readSourceSqlSession(ReadSourceSqlSessionRequest request,
                StreamObserver<ReadSourceSqlSessionResponse> out) {
            state.sessionReads.incrementAndGet();
            state.sessionReadDeadline = request.getAbsoluteDeadline();
            if (!issuerCall() || !state.tenantActive) {
                out.onNext(ReadSourceSqlSessionResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
                out.onCompleted();
                return;
            }
            Instant deadline = Instant.ofEpochSecond(request.getAbsoluteDeadline().getEpochSecond(),
                    request.getAbsoluteDeadline().getNano());
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            Instant observed = now.minusMillis(10);
            Instant cutExpires = deadline.isBefore(now.plusSeconds(2)) ? deadline : now.plusSeconds(2);
            long applied = 100L;
            long rowRevision = 50L;
            switch (request.getPurposeCase()) {
                case CLOSED_HEAD -> {
                    state.closedReads.incrementAndGet();
                    var record = state.sessions.get(uuid(request.getSessionId().toByteArray()));
                    if (record == null || !record.closed() || !record.tenant().equals(request.getTenant())
                            || !record.principal().equals(request.getPrincipal())) {
                        sessionUnavailable(out);
                        return;
                    }
                    out.onNext(ReadSourceSqlSessionResponse.newBuilder().setObservation(
                            observation(request, applied, rowRevision, observed, cutExpires, record)
                                    .setClosedHead(request.getClosedHead())).build());
                }
                case ACTIVE_HEAD -> {
                    var record = state.sessions.get(uuid(request.getSessionId().toByteArray()));
                    if (record == null || record.closed() || !record.tenant().equals(request.getTenant())
                            || !record.principal().equals(request.getPrincipal())) {
                        sessionUnavailable(out);
                        return;
                    }
                    state.beforeActiveHeadReply.run();
                    out.onNext(ReadSourceSqlSessionResponse.newBuilder().setObservation(
                            observation(request, applied, rowRevision, observed, cutExpires, record)
                                    .setActiveHead(SourceSqlSessionActiveHead.getDefaultInstance())).build());
                }
                case ASSIGNMENT_RECEIPT -> {
                    var assignment = state.assignmentReceipts.get(uuid(request.getSessionId().toByteArray())
                            + ":" + hex(request.getAssignmentReceipt().getOriginalOperationId().toByteArray()));
                    if (assignment == null || !assignment.revision().tenant().equals(request.getTenant())
                            || !assignment.revision().principal().equals(request.getPrincipal())) {
                        sessionUnavailable(out);
                        return;
                    }
                    out.onNext(ReadSourceSqlSessionResponse.newBuilder().setObservation(
                            observation(request, applied, rowRevision, observed, cutExpires, assignment.revision())
                                    .setAssignedProperty(assignment.property())
                                    .setAssignmentReceipt(request.getAssignmentReceipt())).build());
                }
                case OPEN_RECEIPT -> {
                    String keyHex = hex(request.getOpenReceipt().getOriginalKeySha256().toByteArray());
                    var record = state.openReceipts.get(new OpenIdentity(
                            request.getTenant(), request.getPrincipal(), keyHex));
                    if (record == null) { sessionUnavailable(out); return; }
                    if (record.lifetimeMillis() != request.getOpenReceipt().getOriginalLifetimeMs()
                            || !record.properties().equals(request.getOpenReceipt().getOriginalPropertiesList())) {
                        out.onNext(ReadSourceSqlSessionResponse.newBuilder().setRejected(
                                SourceSqlSessionRejected.newBuilder().setReason(
                                        SourceSqlSessionRejection
                                                .SOURCE_SQL_SESSION_REJECTION_OPEN_CONFLICT)).build());
                        out.onCompleted();
                        return;
                    }
                    out.onNext(ReadSourceSqlSessionResponse.newBuilder().setObservation(
                            observation(request, applied, rowRevision, observed, cutExpires, record)
                                    .setOpenReceipt(request.getOpenReceipt())).build());
                }
                default -> {
                    sessionUnavailable(out);
                    return;
                }
            }
            out.onCompleted();
        }

        private static void sessionUnavailable(StreamObserver<ReadSourceSqlSessionResponse> out) {
            out.onNext(ReadSourceSqlSessionResponse.newBuilder().setUnavailable(
                    SourceAuthorityUnavailable.newBuilder()
                            .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
            out.onCompleted();
        }

        private static SourceSqlSessionObservation.Builder observation(ReadSourceSqlSessionRequest request,
                long applied, long rowRevision, Instant observed, Instant cutExpires, SessionRecord record) {
            return SourceSqlSessionObservation.newBuilder()
                    .setRoute(request.getRoute()).setApplied(log(applied))
                    .setObservedAt(at(observed)).setObservationExpiresAt(at(cutExpires))
                    .setTenant(request.getTenant()).setPrincipal(request.getPrincipal())
                    .setSessionId(bytes(uuidBytes(record.id()))).setRevision(record.revision())
                    .addAllProperties(record.properties()).setExpiresAt(at(record.expiresAt()))
                    .setRowRevision(rowRevision);
        }

        private static List<SourceSqlProperty> readProperties(ByteReader reader) {
            int count = reader.u8();
            var values = new ArrayList<SourceSqlProperty>(count);
            for (int i = 0; i < count; i++) values.add(readProperty(reader));
            return List.copyOf(values);
        }

        private static SourceSqlProperty readProperty(ByteReader reader) {
            int tag = reader.u8();
            String value = reader.text();
            return switch (tag) {
                case 1 -> SourceSqlProperty.newBuilder().setCatalog(value).build();
                case 2 -> SourceSqlProperty.newBuilder().setSchema(value).build();
                case 3 -> SourceSqlProperty.newBuilder().setTimezone(value).build();
                case 4 -> SourceSqlProperty.newBuilder().setLocale(value).build();
                default -> throw new IllegalArgumentException("property tag " + tag);
            };
        }

        private static SourceIssuerIntentCodec.Property metaProperty(int tag, String value) {
            return new SourceIssuerIntentCodec.Property(switch (tag) {
                case 1 -> SourceIssuerIntentCodec.PropertyName.CATALOG;
                case 2 -> SourceIssuerIntentCodec.PropertyName.SCHEMA;
                case 3 -> SourceIssuerIntentCodec.PropertyName.TIMEZONE;
                case 4 -> SourceIssuerIntentCodec.PropertyName.LOCALE;
                default -> throw new IllegalArgumentException("property tag " + tag);
            }, value);
        }

        private static List<SourceIssuerIntentCodec.Property> javaProperties(List<SourceSqlProperty> values) {
            var result = new ArrayList<SourceIssuerIntentCodec.Property>(values.size());
            for (var value : values) {
                switch (value.getValueCase()) {
                    case CATALOG -> result.add(metaProperty(1, value.getCatalog()));
                    case SCHEMA -> result.add(metaProperty(2, value.getSchema()));
                    case TIMEZONE -> result.add(metaProperty(3, value.getTimezone()));
                    case LOCALE -> result.add(metaProperty(4, value.getLocale()));
                    default -> throw new IllegalArgumentException("missing property");
                }
            }
            return List.copyOf(result);
        }

        private static boolean sameProperties(List<SourceSqlProperty> left, List<SourceSqlProperty> right) {
            return left.equals(right);
        }

        private static SourceSqlProperty wireProperty(int tag, String value) {
            return switch (tag) {
                case 1 -> SourceSqlProperty.newBuilder().setCatalog(value).build();
                case 2 -> SourceSqlProperty.newBuilder().setSchema(value).build();
                case 3 -> SourceSqlProperty.newBuilder().setTimezone(value).build();
                case 4 -> SourceSqlProperty.newBuilder().setLocale(value).build();
                default -> throw new IllegalArgumentException("property tag " + tag);
            };
        }

        private static List<SourceSqlProperty> mergeProperty(List<SourceSqlProperty> existing, SourceSqlProperty updated) {
            var map = new TreeMap<Integer, SourceSqlProperty>();
            for (var property : existing) map.put(property.getValueCase().getNumber(), property);
            map.put(updated.getValueCase().getNumber(), updated);
            return List.copyOf(map.values());
        }
    }

    private static final class JournalService extends QueryJournalServiceGrpc.QueryJournalServiceImplBase {
        private final State state;
        private final MemoryObjects objects;

        JournalService(State state, MemoryObjects objects) {
            this.state = state;
            this.objects = objects;
        }

        private MetaQueryAudit expectedAudit(String queryId) {
            var row = state.terminalOwners.get(queryId).terminalAudit().orElseThrow();
            assertThat(row.queryId()).isEqualTo(queryId);
            assertThat(row.userId()).isEqualTo(PRINCIPAL);
            assertThat(row.tenantId()).isEqualTo(TENANT);
            return new MetaQueryAudit(row.sql(), row.stageCount(), row.nativeAttemptCount(), row.nativeCpuTimeMs(),
                    row.nativeSpilledBytes(), row.outputRows(), row.wallTimeMs(), row.completedAt(), null);
        }

        private boolean coordinatorCall() {
            return state.coordinatorLeaf.equals(CLIENT_LEAF.get()) && state.coordinatorEnrolled;
        }
        private boolean providerCall() {
            return state.providerLeaf.equals(CLIENT_LEAF.get()) && state.providerEnrolled;
        }
        private boolean issuerCall() {
            return state.issuerLeaf.equals(CLIENT_LEAF.get()) && state.issuerEnrolled;
        }

        @Override public void readCurrentJournalProviderActor(ReadCurrentJournalProviderActorRequest request,
                StreamObserver<ReadCurrentSourceActorResponse> out) {
            if (!providerCall()) { out.onNext(ReadCurrentSourceActorResponse.getDefaultInstance()); out.onCompleted(); return; }
            state.providerReads.incrementAndGet();
            out.onNext(ReadCurrentSourceActorResponse.newBuilder()
                    .setObservation(boundedActor(state.providerActor(request.getExecutionRoute()),
                            request.getAbsoluteDeadline())).build());
            out.onCompleted();
        }

        @Override public void mutateQueryJournal(QueryJournalMutationRequest request,
                StreamObserver<QueryJournalMutationResponse> out) {
            try {
                int action = actionTag(request);
                boolean allowed = switch (action) {
                    case 2, 6, 7, 11 -> coordinatorCall();
                    default -> providerCall();
                };
                if (!allowed || !state.budgetProvisioned || !state.journalPolicyQualified
                        || !request.getRoute().equals(state.executionRoute)) {
                    out.onNext(unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED));
                    out.onCompleted();
                    return;
                }
                var body = switch (request.getActionCase()) {
                    case RESERVE -> request.getReserve().getCanonicalOriginalBody().toByteArray();
                    case START -> request.getStart().getCanonicalOriginalBody().toByteArray();
                    case ACK -> request.getAck().getCanonicalOriginalBody().toByteArray();
                    case VERIFY -> request.getVerify().getCanonicalOriginalBody().toByteArray();
                    case COMMIT -> request.getCommit().getCanonicalOriginalBody().toByteArray();
                    case RESERVE_TERMINAL -> request.getReserveTerminal().getCanonicalOriginalBody().toByteArray();
                    case START_TERMINAL -> request.getStartTerminal().getCanonicalOriginalBody().toByteArray();
                    case ACK_TERMINAL -> request.getAckTerminal().getCanonicalOriginalBody().toByteArray();
                    case VERIFY_TERMINAL -> request.getVerifyTerminal().getCanonicalOriginalBody().toByteArray();
                    case COMMIT_TERMINAL -> request.getCommitTerminal().getCanonicalOriginalBody().toByteArray();
                    default -> throw new IllegalArgumentException("unsupported journal action");
                };
                out.onNext(switch (action) {
                    case 2 -> reserve(request, body);
                    case 7 -> reserveTerminal(request, body);
                    case 3, 8 -> start(request, body);
                    case 4, 9 -> acknowledge(request, body);
                    case 5, 10 -> verify(request, body);
                    case 6, 11 -> commit(request, body);
                    default -> throw new IllegalArgumentException("unsupported journal action");
                });
            } catch (RuntimeException failure) {
                out.onNext(unavailable(SourceAuthorityUnavailable.Reason.UNAVAILABLE));
            }
            out.onCompleted();
        }

        private QueryJournalMutationResponse reserve(QueryJournalMutationRequest request, byte[] body) {
            state.initialReservations.incrementAndGet();
            if (body.length == 0 || body[0] != 2) throw new IllegalArgumentException("reserve body");
            var draft = decodeDraft(body);
            if (!state.coordinatorEnrolled || !state.ready() || !state.budgetProvisioned
                    || !state.journalPolicyQualified || !state.tenantActive) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            if (!draft.coordinatorCert().equals(state.coordinatorLeaf)
                    || draft.coordinatorRevision() != state.coordinatorEnrollmentRevision) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            var anchor = state.anchors.get(draft.executionId());
            var admission = state.admissions.get(draft.executionId());
            Instant now = Instant.now();
            if (anchor == null || !anchor.ownerId().equals(draft.ownerId())
                    || !anchor.ownerIncarnation().equals(draft.ownerIncarnation())
                    || anchor.fencingToken() != draft.fence() || !anchor.expiresAt().isAfter(now)
                    || admission == null || !admission.tenant().equals(draft.tenant())
                    || !admission.principal().equals(draft.principal())
                    || !admission.admissionSha().equals(draft.admissionSha())
                    || !admission.scopedFingerprint().equals(draft.requestFingerprint())
                    || (admission.origin() instanceof SourceIssuerIntentCodec.Ordinary
                            && draft.assignmentStatementSha().isPresent())
                    || now.isBefore(admission.admittedAt()) || !now.isBefore(admission.expiresAt())) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            String indexKey = draft.principal() + ":" + draft.idempotencySha();
            var existing = state.journals.get(draft.executionId());
            if (existing != null) {
                if (existing.draft().draftSha().equals(draft.draftSha())) {
                    return replay(request, existing.reservation);
                }
                return unavailable(SourceAuthorityUnavailable.Reason.CONFLICT);
            }
            if (state.idempotency.containsKey(indexKey)) {
                return unavailable(SourceAuthorityUnavailable.Reason.CONFLICT);
            }
            var event = new TransferEvent(0, draft.eventId(), draft.timestampMillis(), draft.draftSha(),
                    draft.reserveBody(), draft.targetBytes(), target(draft));
            var journal = new JournalState(draft, event);
            state.journals.put(draft.executionId(), journal);
            state.idempotency.put(indexKey, draft.executionId());
            var receipt = reply(request, journal, false);
            return state.loseInitialReservationReceipt
                    ? unavailable(SourceAuthorityUnavailable.Reason.UNAVAILABLE) : receipt;
        }

        private QueryJournalMutationResponse reserveTerminal(QueryJournalMutationRequest request, byte[] body) {
            state.terminalReservations.incrementAndGet();
            var reader = new ByteReader(body);
            if (reader.u8() != 7) throw new IllegalArgumentException("terminal reserve action");
            String queryId = reader.text();
            String owner = reader.text();
            String incarnation = reader.text();
            long fence = reader.i64();
            String certificate = hex(reader.bytes(32));
            long enrollment = reader.i64();
            int terminalState = reader.u8();
            UUID eventId = uuid(reader.bytes(16));
            long timestamp = reader.i64();
            byte[] targetBytes = reader.rest();
            var accepted = state.journals.get(queryId);
            if (accepted == null || !accepted.accepted || !state.tenantActive
                    || !currentOwner(queryId, owner, incarnation, fence, certificate, enrollment)
                    || terminalState < 1 || terminalState > 3 || eventId.equals(accepted.event.eventId())
                    || timestamp < accepted.event.timestampMillis()) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            if (accepted.terminal != null) return unavailable(SourceAuthorityUnavailable.Reason.CONFLICT);
            var fields = new QueryJournalIntentCodec.TerminalFields(
                    new DdlOwner(state.anchors.get(queryId), certificate, enrollment),
                    QueryJournalIntentCodec.TerminalState.values()[terminalState - 1], eventId, timestamp,
                    accepted.draft().acceptanceSha());
            var location = state.location;
            var error = terminalState == QueryJournalIntentCodec.TerminalState.FAILED.tag()
                    ? new QueryFailure("EXECUTION_FAILED", "USER_ERROR", "[diagnostic omitted]") : null;
            var target = QueryJournalIntentCodec.providerTarget(location.baseKey(), location.revisionScopeSha256(),
                    location.profile().type(), queryId, eventId, MetaQueryReceiptFrame.forPublication(fields,
                            new QueryTerminalOutcome(ResultDisposition.NONE, error, null),
                            expectedAudit(queryId), Math.toIntExact(state.policy().getMaximumEventBytes())));
            Instant deadline = Instant.ofEpochSecond(request.getAbsoluteDeadline().getEpochSecond(),
                    request.getAbsoluteDeadline().getNano());
            var expected = fields.reserve(target, deadline);
            if (!expected.canonicalOriginalBody().equals(bytes(body))
                    || !expected.operationId().equals(request.getOperationId())
                    || !expected.intentSha256().equals(request.getIntentSha256())) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            var event = new TransferEvent(terminalState, eventId, timestamp, expected.selector().draftSha256(),
                    body, targetBytes, target);
            accepted.terminal = new JournalState(accepted.draft(), event);
            return reply(request, accepted.terminal, false);
        }

        private boolean currentOwner(String queryId, String owner, String incarnation, long fence,
                String certificate, long enrollment) {
            var anchor = state.anchors.get(queryId);
            var identity = state.currentFence.getIdentity();
            return state.existingExecutionLive() && anchor != null && anchor.expiresAt().isAfter(Instant.now())
                    && owner.equals(anchor.ownerId()) && incarnation.equals(anchor.ownerIncarnation())
                    && owner.equals(identity.getCoordinatorId()) && incarnation.equals(identity.getIncarnation())
                    && anchor.fencingToken() == fence && state.coordinatorLeaf.equals(certificate)
                    && state.currentEnrollmentLeaf.equals(certificate)
                    && state.coordinatorEnrollmentRevision == enrollment;
        }

        private TransferTarget target(DraftRecord draft) {
            StorageType provider = draft.provider() == 1 ? StorageType.S3 : StorageType.OSS;
            return new TransferTarget(
                    new ExactObjectRevision.Target(provider, draft.scopeHex(), draft.objectKey(),
                            draft.size()), draft.contentSha());
        }

        private QueryJournalMutationResponse start(QueryJournalMutationRequest request, byte[] body) {
            var reader = new ByteReader(body);
            if (reader.u8() != actionTag(request)) throw new IllegalArgumentException("start action");
            String queryId = reader.text();
            UUID eventId = uuid(reader.bytes(16));
            String draftSha = hex(reader.bytes(32));
            String actorCert = hex(reader.bytes(32));
            long actorRevision = reader.i64();
            boolean terminal = actionTag(request) >= 7;
            var journal = state.transfer(queryId, terminal);
            if (journal == null || reader.remaining() != 0 || !journal.event.draftSha().equals(draftSha)
                    || !journal.event.eventId().equals(eventId)
                    || !actorCert.equals(state.providerLeaf)
                    || actorRevision != state.providerEnrollmentRevision) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            if (!journal.phase.equals("RESERVED")) {
                if (journal.phase.equals("STARTED") && journal.startSha != null) {
                    return replay(request, journal.started);
                }
                return unavailable(SourceAuthorityUnavailable.Reason.CONFLICT);
            }
            Instant now = Instant.now();
            var admission = state.admissions.get(queryId);
            var anchor = state.anchors.get(queryId);
            Instant deadline = Instant.ofEpochSecond(request.getAbsoluteDeadline().getEpochSecond(),
                    request.getAbsoluteDeadline().getNano());
            if (anchor == null || !deadline.isAfter(now) || deadline.isAfter(anchor.expiresAt())
                    || (!terminal && (admission == null || deadline.isAfter(admission.expiresAt())))) {
                return unavailable(SourceAuthorityUnavailable.Reason.DEADLINE);
            }
            var selector = new QueryJournalIntentCodec.Selector(queryId, eventId, draftSha);
            var actor = new QueryJournalIntentCodec.ProviderActor(actorCert, actorRevision);
            journal.startSha = QueryJournalIntentCodec.startCommitment(selector, actor, journal.event.target(),
                    terminal, deadline);
            journal.startDeadline = request.getAbsoluteDeadline();
            journal.phase = "STARTED";
            if (terminal) state.terminalStarts.incrementAndGet();
            return reply(request, journal, true);
        }

        private QueryJournalMutationResponse acknowledge(QueryJournalMutationRequest request, byte[] body) {
            var reader = new ByteReader(body);
            if (reader.u8() != actionTag(request)) throw new IllegalArgumentException("ack action");
            String queryId = reader.text();
            UUID eventId = uuid(reader.bytes(16));
            String draftSha = hex(reader.bytes(32));
            String actorCert = hex(reader.bytes(32));
            long actorRevision = reader.i64();
            String startSha = hex(reader.bytes(32));
            var ref = readRef(reader);
            boolean terminal = actionTag(request) >= 7;
            var journal = state.transfer(queryId, terminal);
            if (journal == null || reader.remaining() != 0 || !journal.event.draftSha().equals(draftSha)
                    || !journal.event.eventId().equals(eventId)
                    || !actorCert.equals(state.providerLeaf)
                    || actorRevision != state.providerEnrollmentRevision
                    || !journal.phase.equals("STARTED")) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            if (journal.startSha == null || !journal.startSha.equals(startSha)
                    || !matchesUpload(journal.event, ref)) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            if (terminal && state.terminalFault == TerminalFault.MISSING_ACK) {
                return unavailable(SourceAuthorityUnavailable.Reason.UNAVAILABLE);
            }
            journal.acknowledged = ref;
            journal.phase = "ACKNOWLEDGED";
            return reply(request, journal, false);
        }

        private boolean matchesUpload(TransferEvent event, ObjectRefData ref) {
            String prefix = state.location.baseKey() + "/";
            if (ref.provider() != 1 || !ref.objectKey().startsWith(prefix)) return false;
            String path = ref.objectKey().substring(prefix.length());
            var target = new ExactObjectRevision.Target(StorageType.S3, ref.scopeHex(), ref.objectKey(), ref.size());
            byte[] contents = objects.contents.get(path);
            return new TransferTarget(target, ref.contentSha()).equals(event.target())
                    && target.acknowledged(ref.version()).equals(objects.revisions.get(path))
                    && contents != null && contents.length == ref.size()
                    && Sha256Digests.sha256Hex(contents).equals(ref.contentSha());
        }

        private QueryJournalMutationResponse verify(QueryJournalMutationRequest request, byte[] body) {
            var reader = new ByteReader(body);
            if (reader.u8() != actionTag(request)) throw new IllegalArgumentException("verify action");
            String queryId = reader.text();
            UUID eventId = uuid(reader.bytes(16));
            String draftSha = hex(reader.bytes(32));
            String actorCert = hex(reader.bytes(32));
            long actorRevision = reader.i64();
            String startSha = hex(reader.bytes(32));
            var ref = readRef(reader);
            String observedDraftSha = hex(reader.bytes(32));
            boolean terminal = actionTag(request) >= 7;
            var journal = state.transfer(queryId, terminal);
            if (journal == null || reader.remaining() != 0 || !journal.event.draftSha().equals(draftSha)
                    || !journal.event.eventId().equals(eventId)
                    || !actorCert.equals(state.providerLeaf)
                    || actorRevision != state.providerEnrollmentRevision
                    || !journal.phase.equals("ACKNOWLEDGED")
                    || !journal.startSha.equals(startSha)
                    || !journal.acknowledged.equals(ref)
                    || !observedDraftSha.equals(draftSha)
                    || (terminal && state.terminalFault == TerminalFault.REJECT_VERIFY)) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            journal.phase = "VERIFIED";
            return reply(request, journal, false);
        }

        private QueryJournalMutationResponse commit(QueryJournalMutationRequest request, byte[] body) {
            var reader = new ByteReader(body);
            if (reader.u8() != actionTag(request)) throw new IllegalArgumentException("commit action");
            String queryId = reader.text();
            UUID eventId = uuid(reader.bytes(16));
            String draftSha = hex(reader.bytes(32));
            String executionId = reader.text();
            String ownerId = reader.text();
            String ownerIncarnation = reader.text();
            long fence = reader.i64();
            String cert = hex(reader.bytes(32));
            long certRevision = reader.i64();
            boolean terminal = actionTag(request) >= 7;
            var journal = state.transfer(queryId, terminal);
            if (journal == null || reader.remaining() != 0 || !journal.phase.equals("VERIFIED")
                    || (!terminal && !state.ready())
                    || !currentOwner(queryId, ownerId, ownerIncarnation, fence, cert, certRevision)
                    || !journal.event.draftSha().equals(draftSha)
                    || !journal.event.eventId().equals(eventId)
                    || !journal.draft().executionId().equals(executionId)
                    || !journal.draft().ownerId().equals(ownerId)
                    || !journal.draft().ownerIncarnation().equals(ownerIncarnation)
                    || journal.draft().fence() != fence
                    || !journal.draft().coordinatorCert().equals(cert)
                    || journal.draft().coordinatorRevision() != certRevision) {
                return unavailable(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED);
            }
            journal.accepted = true;
            journal.phase = terminal ? "TERMINAL" : "ACCEPTED";
            if (terminal) state.terminalCommits.incrementAndGet();
            var response = reply(request, journal, false);
            if (terminal && state.terminalFault == TerminalFault.LOST_COMMIT_RECEIPT) {
                return unavailable(SourceAuthorityUnavailable.Reason.UNAVAILABLE);
            }
            return response;
        }

        private static ObjectRefData readRef(ByteReader reader) {
            int provider = reader.u8();
            String scope = hex(reader.bytes(32));
            String key = reader.text();
            String version = reader.text();
            long size = reader.i64();
            String content = hex(reader.bytes(32));
            return new ObjectRefData(provider, scope, key, version, size, content);
        }

        private static QueryJournalMutationResponse unavailable(SourceAuthorityUnavailable.Reason reason) {
            return QueryJournalMutationResponse.newBuilder().setUnavailable(
                    SourceAuthorityUnavailable.newBuilder().setReason(reason)).build();
        }

        private static QueryJournalMutationResponse replay(QueryJournalMutationRequest request,
                QueryJournalMutationReceipt original) {
            if (!request.getOperationId().equals(original.getOperationId())
                    || !request.getIntentSha256().equals(original.getIntentSha256())
                    || !request.getAbsoluteDeadline().equals(original.getOriginalDeadline())) {
                return unavailable(SourceAuthorityUnavailable.Reason.CONFLICT);
            }
            return QueryJournalMutationResponse.newBuilder().setReceipt(original).build();
        }

        private QueryJournalMutationResponse reply(QueryJournalMutationRequest request, JournalState journal,
                boolean entered) {
            String queryId = journal.draft().executionId();
            UUID eventId = journal.event.eventId();
            int action = actionTag(request);
            var receipt = QueryJournalMutationReceipt.newBuilder()
                    .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256())
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(state.nextApplied())
                    .setProgress(QueryJournalProgressOutcome.newBuilder()
                            .setAction(QueryJournalAction.forNumber(action)).setQueryId(queryId)
                            .setEventId(bytes(uuidBytes(eventId))).setPrimarySha256(bytes(fixed(0x88))))
                    .build();
            var result = entered
                    ? QueryJournalMutationResponse.newBuilder()
                        .setEntered(QueryJournalEntered.newBuilder().setReceipt(receipt)).build()
                    : QueryJournalMutationResponse.newBuilder().setReceipt(receipt).build();
            journal.advance(result);
            return result;
        }

        private static int actionTag(QueryJournalMutationRequest request) {
            return request.getActionCase().getNumber() >= 11
                    ? request.getActionCase().getNumber() - 9 : 0;
        }

        @Override public void readQueryJournalTransfer(ReadQueryJournalTransferRequest request,
                StreamObserver<ReadQueryJournalTransferResponse> out) {
            try {
                if (!providerCall() || !request.hasTerminal()
                        || !request.getExecutionRoute().equals(state.executionRoute)) {
                    out.onNext(ReadQueryJournalTransferResponse.newBuilder().setUnavailable(
                            SourceAuthorityUnavailable.newBuilder()
                                    .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build());
                    out.onCompleted();
                    return;
                }
                String queryId = request.getQueryId();
                var journal = state.transfer(queryId, request.getTerminal());
                if (journal == null || journal.accepted || !journal.event.eventId().equals(uuid(request.getEventId().toByteArray()))
                        || !journal.event.draftSha().equals(hex(request.getOriginalDraftSha256().toByteArray()))) {
                    throw new IllegalStateException("unknown transfer");
                }
                Instant deadline = Instant.ofEpochSecond(request.getAbsoluteDeadline().getEpochSecond(),
                        request.getAbsoluteDeadline().getNano());
                Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
                Instant observed = now.minusMillis(10);
                Instant expires = deadline.isBefore(now.plusSeconds(3)) ? deadline : now.plusSeconds(3);
                Instant admissionExpiry = state.admissions.get(queryId) == null ? expires
                        : state.admissions.get(queryId).expiresAt();
                Instant anchorExpiry = state.anchors.get(queryId) == null ? expires
                        : state.anchors.get(queryId).expiresAt();
                Instant ownerExpiry = request.getTerminal() ? anchorExpiry : min(admissionExpiry, anchorExpiry);
                Instant liveThrough = min(ownerExpiry, now.plusSeconds(15));
                var policy = state.policy();
                var observation = QueryJournalTransferObservation.newBuilder()
                        .setExecutionRoute(request.getExecutionRoute()).setApplied(log(state.nextApplied()))
                        .setObservedAt(at(observed)).setObservationExpiresAt(at(expires))
                        .setPrimaryRevision(journal.primaryRevision).setPurpose(request.getPurpose())
                        .setPhase(switch (journal.phase) {
                            case "RESERVED" -> QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_RESERVED;
                            case "STARTED" -> QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_STARTED;
                            case "ACKNOWLEDGED" -> QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_ACKNOWLEDGED;
                            default -> QueryJournalTransferPhase.QUERY_JOURNAL_TRANSFER_VERIFIED;
                        })
                        .setQueryId(queryId).setEventId(bytes(uuidBytes(journal.event.eventId())))
                        .setOriginalDraftSha256(hexBytes(journal.event.draftSha()))
                        .setTerminal(request.getTerminal())
                        .setCanonicalOriginalReserveBody(bytes(journal.event.reserveBody()))
                        .setCanonicalImmutableTarget(bytes(journal.event.targetBytes()))
                        .setOriginalEventAcceptanceSha256(hexBytes(journal.draft().acceptanceSha()))
                        .setProviderPolicy(policy)
                        .setOriginalLiveValidThrough(at(liveThrough));
                if (journal.startSha != null) {
                    observation.setOriginalStartSha256(hexBytes(journal.startSha))
                            .setOriginalStartCertificateSha256(hexBytes(state.providerLeaf))
                            .setOriginalStartEnrollmentRevision(state.providerEnrollmentRevision)
                            .setOriginalStartDeadline(journal.startDeadline);
                }
                if (journal.acknowledged != null) {
                    journal.acknowledgedReads++;
                    var ref = journal.acknowledged;
                    if (state.changedVersion) {
                        ref = new ObjectRefData(ref.provider(), ref.scopeHex(), ref.objectKey(),
                                "other-version", ref.size(), ref.contentSha());
                    }
                    observation.setPrimaryRevision(journal.primaryRevision - (state.changedRevision ? 1 : 0))
                            .setCanonicalAcknowledgedRef(bytes(encodeRef(ref)));
                }
                out.onNext(ReadQueryJournalTransferResponse.newBuilder().setObservation(observation).build());
            } catch (RuntimeException failure) {
                out.onNext(ReadQueryJournalTransferResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
            }
            out.onCompleted();
        }

        private final Map<QueryJournalAcceptedFrameClaim, QueryJournalAcceptanceObservation> claims =
                new ConcurrentHashMap<>();

        @Override public void readQueryJournalAcceptedFrame(ReadQueryJournalAcceptedFrameRequest request,
                StreamObserver<ReadQueryJournalAcceptedFrameResponse> out) {
            var original = claims.get(request.getOriginalClaim());
            var reply = ReadQueryJournalAcceptedFrameResponse.newBuilder();
            if (original == null || !providerCall() || !state.tenantActive || !state.journalPolicyQualified
                    || !state.ready() || !state.issuerEnrolled || !original.hasTerminal()) {
                reply.setUnavailable(SourceAuthorityUnavailable.newBuilder()
                        .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED));
            } else {
                var now = Instant.now().minusMillis(1);
                reply.setObservation(QueryJournalAcceptedFrameObservation.newBuilder()
                        .setSourceRoute(original.getSourceRoute()).setExecutionRoute(original.getExecutionRoute())
                        .setApplied(log(state.nextApplied())).setPrimaryRevision(original.getPrimaryRevision())
                        .setObservedAt(at(now)).setObservationExpiresAt(original.getObservationExpiresAt())
                        .setOriginalReplayValidThrough(original.getOriginalReplayValidThrough())
                        .setAccepted(original.getAccepted()).setTerminal(original.getTerminal())
                        .setProviderPolicy(state.policy())
                        .setCanonicalOriginalAcceptedBody(original.getCanonicalOriginalAcceptedBody()));
            }
            out.onNext(reply.build());
            out.onCompleted();
        }

        @Override public void readQueryJournalAcceptance(ReadQueryJournalAcceptanceRequest request,
                StreamObserver<ReadQueryJournalAcceptanceResponse> out) {
            try {
                if (!issuerCall()) {
                    out.onNext(ReadQueryJournalAcceptanceResponse.newBuilder().setUnavailable(
                            SourceAuthorityUnavailable.newBuilder()
                                    .setReason(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED)).build());
                    out.onCompleted();
                    return;
                }
                state.acceptanceReads.incrementAndGet();
                if (state.admissionFull) {
                    out.onError(Status.RESOURCE_EXHAUSTED.asRuntimeException());
                    return;
                }
                var outage = state.acceptanceOutage;
                if (outage != null) {
                    out.onNext(ReadQueryJournalAcceptanceResponse.newBuilder().setUnavailable(
                            SourceAuthorityUnavailable.newBuilder().setReason(outage)).build());
                    out.onCompleted();
                    return;
                }
                boolean byId = request.hasQueryId() || request.hasAuditQueryId();
                if (request.hasQueryId() && request.hasAuditQueryId() || byId
                        && (!request.getOriginalIdempotencyKeySha256().isEmpty()
                        || !request.getOriginalScopedRequestSha256().isEmpty())) {
                    out.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                    return;
                }
                String queryId = request.hasAuditQueryId() ? request.getAuditQueryId()
                        : request.hasQueryId() ? request.getQueryId()
                        : state.idempotency.get(request.getPrincipal() + ":"
                        + hex(request.getOriginalIdempotencyKeySha256().toByteArray()));
                var journal = queryId == null ? null : state.journals.get(queryId);
                if (journal == null || request.hasAuditQueryId()
                        && (!journal.accepted || journal.terminal == null || !journal.terminal.accepted)
                        || !journal.draft().tenant().equals(request.getTenant())
                        || !journal.draft().principal().equals(request.getPrincipal())) {
                    out.onNext(ReadQueryJournalAcceptanceResponse.newBuilder().setCondition(
                            QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_ABSENT).build());
                    out.onCompleted();
                    return;
                }
                if (!byId && !journal.draft().requestFingerprint()
                        .equals(hex(request.getOriginalScopedRequestSha256().toByteArray()))) {
                    out.onNext(ReadQueryJournalAcceptanceResponse.newBuilder().setCondition(
                            QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_CONFLICT).build());
                    out.onCompleted();
                    return;
                }
                if (!journal.accepted) {
                    out.onNext(ReadQueryJournalAcceptanceResponse.newBuilder().setCondition(
                            QueryJournalRetainedCondition.QUERY_JOURNAL_RETAINED_PENDING_HELD).build());
                    out.onCompleted();
                    return;
                }
                Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
                Instant observed = now.minusMillis(10);
                Instant deadline = Instant.ofEpochSecond(request.getAbsoluteDeadline().getEpochSecond(),
                        request.getAbsoluteDeadline().getNano());
                Instant expires = deadline.isBefore(now.plusSeconds(2)) ? deadline : now.plusSeconds(2);
                var draft = journal.draft();
                byte[] ref = encodeAcceptedRef(draft, journal.acknowledged);
                var terminal = journal.terminal != null && journal.terminal.accepted ? journal.terminal : null;
                long primary = terminal == null ? journal.committedRevision : terminal.committedRevision;
                byte[] acceptedBody = encodeAcceptedBody(draft, journal.acknowledged, terminal);
                var acceptedEvent = QueryJournalAcceptedEvent.newBuilder()
                        .setEventId(bytes(uuidBytes(draft.eventId()))).setTimestampMs(draft.timestampMillis())
                        .setCanonicalImmutableRef(bytes(ref))
                        .setOriginalEventAcceptanceSha256(hexBytes(draft.acceptanceSha())).build();
                long appliedRevision = state.nextApplied();
                var claim = QueryJournalAcceptedFrameClaim.newBuilder()
                        .setSourceRoute(request.getSourceRoute())
                        .setExecutionRoute(request.getExecutionRoute())
                        .setApplied(log(appliedRevision)).setObservedAt(at(observed))
                        .setExpiresAt(at(expires)).setTenant(draft.tenant()).setPrincipal(draft.principal())
                        .setQueryId(draft.executionId())
                        .setOriginalIdempotencyKeySha256(hexBytes(draft.idempotencySha()))
                        .setOriginalScopedRequestSha256(hexBytes(draft.requestFingerprint()))
                        .setPrimaryRevision(primary)
                        .setOriginalIssuer(state.issuerActor(request.getSourceRoute()))
                        .setIntendedProvider(state.providerActor(request.getExecutionRoute()))
                        .setCanonicalAcceptedBodySha256(ByteString.copyFrom(
                                Sha256Digests.sha256().digest(acceptedBody)))
                        .setAcceptedRefSha256(ByteString.copyFrom(
                                Sha256Digests.sha256().digest(ref)))
                        .setSealedToken(ByteString.copyFromUtf8("fixture-sealed-claim")).build();
                var observation = QueryJournalAcceptanceObservation.newBuilder()
                        .setSourceRoute(request.getSourceRoute())
                        .setExecutionRoute(request.getExecutionRoute())
                        .setApplied(log(appliedRevision)).setObservedAt(at(observed))
                        .setObservationExpiresAt(at(expires)).setPrimaryRevision(primary)
                        .setTenant(draft.tenant()).setPrincipal(draft.principal())
                        .setQueryId(draft.executionId())
                        .setOriginalIdempotencyKeySha256(hexBytes(draft.idempotencySha()))
                        .setOriginalScopedRequestSha256(hexBytes(draft.requestFingerprint()))
                        .setMaximumEventBytes(65_536).setOriginalRetentionMs(draft.retentionMillis())
                        .setExplicitKey(draft.explicitKey())
                        .setCanonicalOriginalAcceptedBody(bytes(acceptedBody))
                        .setAccepted(acceptedEvent).setFrameClaim(claim).build();
                if (terminal != null) {
                    byte[] terminalRef = encodeRef(terminal.acknowledged);
                    var event = terminal.event;
                    var horizon = at(Instant.ofEpochMilli(Math.addExact(event.timestampMillis(),
                            draft.retentionMillis())));
                    observation = observation.toBuilder().setTerminal(QueryJournalTerminalEvent.newBuilder()
                                    .setStateValue(event.terminalState()).setEventId(bytes(uuidBytes(event.eventId())))
                                    .setTimestampMs(event.timestampMillis()).setCanonicalImmutableRef(bytes(terminalRef)))
                            .setOriginalReplayValidThrough(horizon)
                            .setFrameClaim(claim.toBuilder().setTerminalAudit(request.hasAuditQueryId())
                                    .setOriginalReplayValidThrough(horizon)
                                    .setTerminalRefSha256(bytes(Sha256Digests.sha256().digest(terminalRef)))).build();
                }
                if (byId && observation.hasTerminal()) {
                    claims.put(observation.getFrameClaim(), observation);
                }
                out.onNext(ReadQueryJournalAcceptanceResponse.newBuilder().setObservation(observation).build());
            } catch (RuntimeException failure) {
                out.onNext(ReadQueryJournalAcceptanceResponse.newBuilder().setUnavailable(
                        SourceAuthorityUnavailable.newBuilder()
                                .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
            }
            out.onCompleted();
        }

        @Override public void resolveQueryJournal(ResolveQueryJournalRequest request,
                StreamObserver<ResolveQueryJournalResponse> out) {
            int action = actionTag(request.getOriginal());
            if ((action == 9 && providerCall()) || (action == 11 && coordinatorCall())) {
                state.terminalResolutions.incrementAndGet();
            }
            out.onNext(ResolveQueryJournalResponse.newBuilder().setUnavailable(
                    SourceAuthorityUnavailable.newBuilder()
                            .setReason(SourceAuthorityUnavailable.Reason.UNAVAILABLE)).build());
            out.onCompleted();
        }

        private static DraftRecord decodeDraft(byte[] body) {
            var reader = new ByteReader(body);
            if (reader.u8() != 2) throw new IllegalArgumentException("not reserve");
            String executionId = reader.text();
            String ownerId = reader.text();
            String ownerIncarnation = reader.text();
            long fence = reader.i64();
            String certificate = hex(reader.bytes(32));
            long certificateRevision = reader.i64();
            String tenant = reader.text();
            String principal = reader.text();
            String key = hex(reader.bytes(32));
            String request = hex(reader.bytes(32));
            String admission = hex(reader.bytes(32));
            Optional<String> statement = reader.u8() == 1 ? Optional.of(hex(reader.bytes(32))) : Optional.empty();
            boolean explicit = reader.u8() == 1;
            long retention = reader.i64();
            UUID eventId = uuid(reader.bytes(16));
            long timestamp = reader.i64();
            String acceptance = hex(reader.bytes(32));
            byte[] target = reader.rest();
            var targetReader = new ByteReader(target);
            int provider = targetReader.u8();
            String scope = hex(targetReader.bytes(32));
            String objectKey = targetReader.text();
            long size = targetReader.i64();
            String content = hex(targetReader.bytes(32));
            String draftSha = Sha256Digests.sha256Hex(concat(
                    "PANGROVA-QUERY-JOURNAL-DRAFT-V17\0".getBytes(StandardCharsets.US_ASCII),
                    Arrays.copyOfRange(body, 1, body.length)));
            return new DraftRecord(executionId, ownerId, ownerIncarnation, fence, certificate,
                    certificateRevision, tenant, principal, key, request, admission, statement, explicit,
                    retention, eventId, timestamp, acceptance, provider, scope, objectKey, size, content,
                    draftSha, body, target);
        }

        private static byte[] concat(byte[] left, byte[] right) {
            byte[] value = Arrays.copyOf(left, left.length + right.length);
            System.arraycopy(right, 0, value, left.length, right.length);
            return value;
        }

        private static byte[] encodeAcceptedBody(DraftRecord draft, ObjectRefData original, JournalState terminal) {
            if (original == null) throw new IllegalStateException("accepted without acknowledgement");
            try (var buffer = new ByteArrayOutputStream(); var out = new DataOutputStream(buffer)) {
                text(out, draft.executionId());
                text(out, draft.ownerId());
                text(out, draft.ownerIncarnation());
                out.writeLong(draft.fence());
                out.write(HexFormat.of().parseHex(draft.coordinatorCert()));
                out.writeLong(draft.coordinatorRevision());
                text(out, draft.tenant());
                text(out, draft.principal());
                out.write(HexFormat.of().parseHex(draft.idempotencySha()));
                out.write(HexFormat.of().parseHex(draft.requestFingerprint()));
                out.write(HexFormat.of().parseHex(draft.admissionSha()));
                if (draft.assignmentStatementSha().isPresent()) {
                    out.writeByte(1);
                    out.write(HexFormat.of().parseHex(draft.assignmentStatementSha().orElseThrow()));
                } else {
                    out.writeByte(0);
                }
                out.writeByte(draft.explicitKey() ? 1 : 0);
                out.writeLong(draft.retentionMillis());
                out.write(uuidBytes(draft.eventId()));
                out.writeLong(draft.timestampMillis());
                out.write(encodeAcceptedRef(draft, original));
                out.write(HexFormat.of().parseHex(draft.acceptanceSha()));
                out.writeBoolean(terminal != null);
                if (terminal != null) {
                    out.writeByte(terminal.event.terminalState());
                    out.write(uuidBytes(terminal.event.eventId()));
                    out.writeLong(terminal.event.timestampMillis());
                    out.write(encodeRef(terminal.acknowledged));
                }
                return buffer.toByteArray();
            } catch (IOException failure) {
                throw new AssertionError(failure);
            }
        }

        private static byte[] encodeAcceptedRef(DraftRecord draft, ObjectRefData original) {
            String version = original == null ? "qualification-v1" : original.version();
            try (var buffer = new ByteArrayOutputStream(); var out = new DataOutputStream(buffer)) {
                out.writeByte(draft.provider());
                out.write(HexFormat.of().parseHex(draft.scopeHex()));
                text(out, draft.objectKey());
                text(out, version);
                out.writeLong(draft.size());
                out.write(HexFormat.of().parseHex(draft.contentSha()));
                return buffer.toByteArray();
            } catch (IOException failure) {
                throw new AssertionError(failure);
            }
        }

        private static byte[] encodeRef(ObjectRefData ref) {
            try (var buffer = new ByteArrayOutputStream(); var out = new DataOutputStream(buffer)) {
                out.writeByte(ref.provider());
                out.write(HexFormat.of().parseHex(ref.scopeHex()));
                text(out, ref.objectKey());
                text(out, ref.version());
                out.writeLong(ref.size());
                out.write(HexFormat.of().parseHex(ref.contentSha()));
                return buffer.toByteArray();
            } catch (IOException failure) {
                throw new AssertionError(failure);
            }
        }

        private static void text(DataOutputStream out, String value) throws IOException {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            out.writeShort(bytes.length);
            out.write(bytes);
        }

        private static Instant min(Instant left, Instant right) {
            return left.isBefore(right) ? left : right;
        }
    }

    private static final class MemoryObjects implements ObjectStoreAccessorProvider {
        final java.util.concurrent.ConcurrentHashMap<String, ExactObjectRevision> revisions =
                new java.util.concurrent.ConcurrentHashMap<>();
        final java.util.concurrent.ConcurrentHashMap<String, byte[]> contents =
                new java.util.concurrent.ConcurrentHashMap<>();
        final AtomicLong puts = new AtomicLong();
        final AtomicLong sequence = new AtomicLong();
        volatile boolean failPut;
        final AtomicInteger reads = new AtomicInteger();
        volatile boolean failOpen;
        volatile boolean loseForegroundOnPut;
        volatile Runnable afterPut = () -> { };
        int liveChecksBeforeInterrupt;
        Duration putBudget;
        Duration statBudget;
        Duration readBudget;
        private final ObjectStoreAccessor accessor;

        void requireLive() {
            if (liveChecksBeforeInterrupt > 0 && --liveChecksBeforeInterrupt == 0) {
                Thread.currentThread().interrupt();
            }
            if (loseForegroundOnPut && puts.get() > 0) {
                throw new SqlSessionException(SqlSessionFailureReason.UNAVAILABLE);
            }
        }

        MemoryObjects() {
            accessor = (ObjectStoreAccessor) Proxy.newProxyInstance(
                    ObjectStoreAccessor.class.getClassLoader(), new Class<?>[]{ObjectStoreAccessor.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "storageType" -> StorageType.S3;
                        case "supportsReservedPut", "supportsExactVersionReads",
                                "supportsExactConditionalCreate" -> true;
                        case "requireReservedPutTarget" -> ((ObjectLocation) args[0])
                                .exactTarget((String) args[1], (Long) args[2]);
                        case "headExactVersion" -> {
                            String path = (String) args[1];
                            var existing = revisions.get(path);
                            if (existing == null) {
                                throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND,
                                        "absent exact journal object");
                            }
                            yield existing;
                        }
                        case "putReservedRevision" -> {
                            putBudget = (Duration) args[5];
                            if (failPut) throw new IOException("fixture provider write failure");
                            ObjectLocation route = (ObjectLocation) args[0];
                            String path = (String) args[1];
                            byte[] bytes = ((java.io.InputStream) args[2]).readAllBytes();
                            String version = "journal-v" + sequence.incrementAndGet();
                            var revision = route.exactTarget(path, bytes.length).acknowledged(version);
                            revisions.put(path, revision);
                            contents.put(path, bytes);
                            puts.incrementAndGet();
                            afterPut.run();
                            yield revision;
                        }
                        case "statReservedRevision" -> {
                            statBudget = args.length == 3 ? (Duration) args[2] : Duration.ZERO;
                            ObjectLocation route = (ObjectLocation) args[0];
                            ExactObjectRevision revision = (ExactObjectRevision) args[1];
                            String path = route.requireRevisionPath(StorageType.S3, revision);
                            byte[] bytes = contents.get(path);
                            if (bytes == null) {
                                throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND,
                                        "absent revision");
                            }
                            yield new FileStat(path, bytes.length, Instant.now(), null, null,
                                    revision.versionId(), null, revision.versionId());
                        }
                        case "openRevisionRange" -> {
                            reads.incrementAndGet();
                            readBudget = args.length == 5 ? (Duration) args[4] : Duration.ZERO;
                            if (failOpen) throw new IOException("fixture readback failed");
                            ObjectLocation route = (ObjectLocation) args[0];
                            ExactObjectRevision revision = (ExactObjectRevision) args[1];
                            long offset = (Long) args[2];
                            long length = (Long) args[3];
                            String path = route.requireRevisionPath(StorageType.S3, revision);
                            byte[] bytes = contents.get(path);
                            byte[] slice = Arrays.copyOfRange(bytes, Math.toIntExact(offset),
                                    Math.toIntExact(offset + length));
                            yield new ExactObjectReadStream(new ByteArrayInputStream(slice), () -> { },
                                    slice.length);
                        }
                        default -> throw new AssertionError("Unexpected provider operation: " + method.getName());
                    });
        }

        @Override public StorageType storageType() { return StorageType.S3; }
        @Override public ObjectStoreAccessor accessor(
                org.pangrova.filesystem.api.profile.StorageProfile profile) { return accessor; }
        @Override public void close() { }
    }
}
