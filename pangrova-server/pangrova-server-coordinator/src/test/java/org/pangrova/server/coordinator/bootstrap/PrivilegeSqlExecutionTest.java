package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;
import org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.server.coordinator.testinfra.QuerySubmissionTestSupport;
import org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBase;
import org.pangrova.transport.client.FlightResultFetcher;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PrivilegeSqlExecutionTest {
    private static final String ADMIN = "lake-owner";
    private static final String READER = "reader-user";
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @org.junit.jupiter.api.io.TempDir
    java.nio.file.Path directory;
    private final HttpClient client = HttpClient.newHttpClient();
    private SignedOidcIssuer issuer;
    private MetaCoordinatorFixture deployment;
    private CoordinatorBootstrap writer;
    private CoordinatorBootstrap observer;

    private void launch() throws Exception {
        issuer = new SignedOidcIssuer();
        deployment = MetaCoordinatorFixture.privileges(directory);
        var security = SignedOidcCoordinatorTestBase.oauth(issuer.uri(), "bootstrap-tests", UUID.randomUUID().toString());
        writer = deployment.start(config("privilege-writer", security));
        observer = deployment.start(config("privilege-reader", security));
    }

    @org.junit.jupiter.api.AfterEach
    void close() throws Exception {
        try {
            if (deployment != null) deployment.close();
        } finally {
            if (issuer != null) issuer.close();
        }
    }

    private SourceCatalogAclView.Observation observe(String principal) {
        var runtime = observer.metaRuntime();
        var deadline = MetaCallDeadline.absoluteAfter(TIMEOUT);
        var workflow = MetaCallDeadline.start(deadline, TIMEOUT);
        runtime.requireConfirmedReady(workflow);
        var result = runtime.sourceCatalogAuthority().readPrincipalCatalogAcl(principal, Optional.empty(),
                deadline, workflow);
        assertThat(result).isInstanceOf(SourceCatalogAuthorityClient.VerifiedCatalogAcl.class);
        var verified = (SourceCatalogAuthorityClient.VerifiedCatalogAcl) result;
        verified.requireLive();
        return verified.observation();
    }

    private List<SourceCatalogAclView.Grant> grants(String actor) {
        return observe(actor).grants().roles().stream().flatMap(role -> role.grants().stream()).toList();
    }

    private void deny(String actor, String sql) throws Exception {
        var reply = submit(actor, sql, UUID.randomUUID().toString());
        var status = QuerySubmissionTestSupport.awaitResultOrTerminal(writer.getQueryManager(), reply);
        assertThat(status.state()).isEqualTo(QueryState.FAILED);
        assertThat(status.error().errorCode()).isEqualTo(PangrovaErrorCode.ACCESS_DENIED.getCode());
        assertThat(status.endpoint()).isNull();
    }

    private Map<String, String> apply(String actor, String sql) throws Exception {
        String key = UUID.randomUUID().toString();
        var receipt = submit(actor, sql, key);
        var status = QuerySubmissionTestSupport.awaitResultOrTerminal(writer.getQueryManager(), receipt);
        assertThat(status.error()).as("Statement %s", sql).isNull();
        assertThat(status.endpoint()).isNotNull();
        var result = new java.util.HashMap<String, String>();
        try (var fetcher = new FlightResultFetcher();
                var cursor = fetcher.open(status.endpoint(), System.currentTimeMillis() + TIMEOUT.toMillis())) {
            assertThat(cursor.next()).isTrue();
            for (int i = 0; i < cursor.columns().size(); i++) {
                if (cursor.value(i) != null) result.put(cursor.columns().get(i).name(), cursor.value(i).toString());
            }
            assertThat(cursor.next()).isFalse();
        }
        if (result.containsKey("changed_grants") && !sql.startsWith("SHOW")) {
            assertThat(result.get("request_id")).isEqualTo(receipt.queryId());
            assertThat(submit(actor, sql, key)).isEqualTo(receipt);
        }
        return result;
    }

    private SubmitQueryResponse submit(String actor, String sql, String key) throws Exception {
        var json = JsonMapperFactory.shared();
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + writer.getHttpPort()
                + "/v1/query/submit")).timeout(TIMEOUT)
                .header("Authorization", "Bearer " + issuer.token("bootstrap-tests", true, actor))
                .header("Idempotency-Key", key).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(new SubmitQueryRequest(
                        sql, Map.of("catalog", "lake", "schema", "sales"))))).build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("%s", response.body()).isEqualTo(200);
        return json.readValue(response.body(), SubmitQueryResponse.class);
    }

    @Test
    void delegationRevocationAndPrivateReceiptLookupCrossCoordinatorBoundaries() throws Exception {
        launch();
        assertThat(grants(READER)).isEmpty();
        apply(ADMIN, "GRANT SELECT ON TABLE orders TO ROLE delegator WITH GRANT OPTION");
        deny("alice", "GRANT SELECT ON SCHEMA sales TO reader");
        assertThat(grants(READER)).isEmpty();
        var receipt = apply("alice", "GRANT SELECT ON TABLE lake.sales.orders TO reader");
        assertThat(grants(READER)).singleElement().satisfies(grant -> {
            assertThat(grant.privilege()).isEqualTo("SELECT");
            assertThat(grant.objectType()).isEqualTo("TABLE");
            assertThat(grant.catalog()).isEqualTo("lake");
            assertThat(grant.schema()).isEqualTo("sales");
            assertThat(grant.table()).isEqualTo("orders");
            assertThat(grant.parentGrantId()).isPositive();
        });
        apply(ADMIN, "REVOKE SELECT ON TABLE lake.sales.orders FROM delegator CASCADE");
        assertThat(grants(READER)).isEmpty();
        assertThat(grants("alice")).isEmpty();
        String lookup = "SHOW PRIVILEGE MUTATION '" + receipt.get("request_id") + "'";
        assertThat(apply("alice", lookup)).containsEntry("status", "CONFIRMED")
                .containsEntry("authorization_revision", receipt.get("authorization_revision"));
        assertThat(apply(READER, lookup)).containsEntry("status", "UNCONFIRMED");
        assertThat(apply("alice", "SHOW PRIVILEGE MUTATION '" + UUID.randomUUID() + "'"))
                .containsEntry("status", "UNCONFIRMED");
    }

    @Test
    void originalReceiptReplayAndQuotedNamespaceUseExactlyOneGrantPerPrivilege() throws Exception {
        launch();
        var result = apply(ADMIN, "GRANT SELECT, INSERT ON TABLE sales.orders TO reader");
        assertThat(result).containsEntry("changed_grants", "2");
        long revision = Long.parseLong(result.get("authorization_revision"));
        assertThat(revision).isPositive();
        assertThat(observe(READER).authorizationRevision()).isEqualTo(revision);
        assertThat(grants(READER)).extracting(SourceCatalogAclView.Grant::privilege)
                .containsExactlyInAnyOrder("SELECT", "INSERT");
        apply(ADMIN, "GRANT SELECT ON SCHEMA sales TO ROLE \"reader.with.dot\"");
        assertThat(grants("quoted-reader")).singleElement().satisfies(grant -> {
            assertThat(grant.objectType()).isEqualTo("SCHEMA");
            assertThat(grant.catalog()).isEqualTo("lake");
            assertThat(grant.schema()).isEqualTo("sales");
            assertThat(grant.table()).isNull();
        });
    }

    @Test
    void tenantSqlMutatesTheActiveMembershipButNeverItsAdministratorOrScope() throws Exception {
        launch();
        apply(ADMIN, "GRANT TENANT \"tenant-a\" TO newcomer");
        var member = observe("newcomer");
        assertThat(member.membershipRole()).isEqualTo("MEMBER");
        assertThat(member.allowedSchemas()).containsExactly("sales");
        deny("newcomer", "GRANT TENANT \"tenant-a\" TO another");
        apply(ADMIN, "REVOKE TENANT \"tenant-a\" FROM newcomer");
        var runtime = observer.metaRuntime();
        var authority = new MetaTenantMembership(runtime.sourceCatalogAuthority(), runtime::requireConfirmedReady);
        assertThatThrownBy(() -> authority.resolve(identity("newcomer"), TIMEOUT))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    @Test
    void modelRevokeClosesRegistryAndIndependentPublicationAuthorization() throws Exception {
        launch();
        var registry = new MetaEmbeddingRegistry(writer.metaRuntime());
        var consumer = new CoordinatorMetaCatalogAuthority(observer.metaRuntime());
        registry.create(boundModel("bge_m3", 768), identity(ADMIN));
        var reader = identity(READER);
        assertThatThrownBy(() -> registry.find("bge_m3", reader))
                .isInstanceOf(EmbeddingRegistryAccessDeniedException.class);
        assertThat(registry.listAll(reader)).isEmpty();
        apply(ADMIN, "GRANT USAGE_MODEL ON MODEL bge_m3 TO ROLE reader");
        assertThat(registry.find("bge_m3", reader)).isPresent();
        assertThat(registry.listAll(reader)).extracting(EmbeddingModelDescriptor::name).containsExactly("bge_m3");
        consumer.requireModel(reader, "bge_m3", false);
        apply(ADMIN, "REVOKE USAGE_MODEL ON MODEL bge_m3 FROM ROLE reader CASCADE");
        assertThatThrownBy(() -> registry.find("bge_m3", reader))
                .isInstanceOf(EmbeddingRegistryAccessDeniedException.class);
        assertThatThrownBy(() -> consumer.requireModel(reader, "bge_m3", false))
                .isInstanceOf(AccessDeniedException.class);
    }

    @Test
    void absentAuthenticationAndBypassCannotUsePrivilegeSql() {
        for (var configuration : List.of(config("unsecured", CoordinatorBootstrapConfig.SecurityConfig.noop()), CoordinatorBootstrapConfig.withDefaults("unsecured", 0))) {
            var unavailable = new MetadataExecutionFactory(Map.of());
            SecurityAdministrationBootstrap.registerPrivileges(unavailable, configuration,
                    Optional.of(context -> { throw new AssertionError("Unsecured delegation"); }));
            SecurityAdministrationBootstrap.registerTenants(unavailable, configuration, Optional.of(
                    (context, change) -> { throw new AssertionError("Tenant authority reached without authentication"); }));
            assertThatThrownBy(() -> execute(dispatcher(unavailable),
                    "GRANT SELECT ON TABLE orders TO reader", "admin"))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> execute(dispatcher(unavailable), "GRANT TENANT tenant TO bob", "admin"))
                    .isInstanceOf(AccessDeniedException.class);
        }
        var factory = new MetadataExecutionFactory(Map.of());
        var security = SignedOidcCoordinatorTestBase.oauth("https://issuer.example.test", "bootstrap-tests",
                UUID.randomUUID().toString());
        SecurityAdministrationBootstrap.registerPrivileges(factory, config("validation", security),
                Optional.of(context -> { throw new AssertionError("Invalid grant reached the mutation service"); }));
        var anonymous = new QuerySession(UUID.randomUUID().toString(), Map.of(), null, null, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        assertThatThrownBy(() -> dispatcher(factory).tryDispatch(null,
                new SqlCompiler().parseToAst("GRANT SELECT ON TABLE orders TO reader"), anonymous.queryId(), anonymous))
                .isInstanceOf(AccessDeniedException.class);
        for (var statement : List.of("GRANT OWNER ON TABLE orders TO reader",
                "GRANT READ_VOLUME ON TABLE orders TO reader", "GRANT USAGE_MODEL ON MODEL \"*\" TO ROLE reader")) {
            assertThatThrownBy(() -> execute(dispatcher(factory), statement, ADMIN))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static EmbeddingModelDescriptor boundModel(String name, int dimension) {
        return new EmbeddingModelDescriptor(name,
                new EmbeddingModelDescriptor.ProviderRoute("openai-compatible",
                        "https://api.example.com/v1/embeddings", "secret-ref-key"),
                new EmbeddingModelDescriptor.EmbeddingContract(dimension, "", ""),
                new EmbeddingModelDescriptor.ServingLimits(32, 100), 0,
                new EmbeddingModelDescriptor.DeploymentFence("model-v7", "04" + "00".repeat(31)));
    }

    private StatementDispatcher dispatcher(MetadataExecutionFactory executionFactory) {
        return new StatementDispatcher(new StatementDispatcherContext(null,
                List.of(executionFactory), List.of(), null));
    }

    private static void execute(StatementDispatcher dispatcher, String sql, String actor) {
        var session = session(actor);
        var parsed = new AntlrSqlParser().parse(sql);
        assertThat(dispatcher.isRoutable(parsed)).isTrue();
        dispatcher.tryDispatch(null, new SqlCompiler().parseToAst(sql), session.queryId(), session);
    }

    private static QuerySession session(String actor) {
        return new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", "lake", "schema", "sales"),
                identity(actor), null, Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static UserIdentity identity(String actor) {
        return new UserIdentity(actor, Set.of(), Map.of(), Instant.now());
    }

    private static CoordinatorBootstrapConfig config(String id, CoordinatorBootstrapConfig.SecurityConfig security) {
        return new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig(id, 0, 30_000, CoordinatorDeploymentRole.QUERY, "127.0.0.1"),
                new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false, false, true, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(), CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), security, null);
    }
}
