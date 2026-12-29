package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.ai.api.embedding.EmbeddingModelDescriptor;
import org.pangrova.ai.control.exception.EmbeddingRegistryAccessDeniedException;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcEmbeddingModelRegistry;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Production SQL parser, dispatcher, bootstrap registration, policy reader and PostgreSQL workflow. */
class PrivilegeSqlExecutionTest extends ContainerTestBase {
    private DataSource source;
    private JdbcGrantStore grants;
    private MetadataExecutionFactory factory;
    private DynamicRbacAccessControl accessControl;

    @BeforeEach
    void initialize() throws Exception {
        source = MigratedPostgres.create();
        grants = new JdbcGrantStore(source);
        var roles = new JdbcRoleStore(source);
        for (String role : Set.of("owners", "delegator", "reader")) roles.createRole(Role.of(role));
        roles.grantRoleToUser(UserRoleAssignment.of("admin", "owners"));
        roles.grantRoleToUser(UserRoleAssignment.of("alice", "delegator"));
        roles.grantRoleToUser(UserRoleAssignment.of("bob", "reader"));
        grants.addGrant(PrivilegeGrant.of("owners", Privilege.OWNER, "CATALOG", "lake", null, null, null));
        factory = new MetadataExecutionFactory(Map.of());
        var privileges = new org.pangrova.persistence.security.postgresql.grant.JdbcPrivilegeMutationRepository(
                source);
        SecurityAdministrationBootstrap.registerPrivileges(factory, config(false), Optional.of(context -> privileges));
        var tenants = new org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore(source);
        SecurityAdministrationBootstrap.registerTenants(factory, config(false), Optional.of(
                (context, change) -> tenants.mutateMembership(context.session().userIdentity(), change)));
        accessControl = policyReader();
    }

    @Test
    void actualSqlRoutesThroughProductionDispatcherAndCrossCoordinatorReadsCurrentGrants() {
        var dispatcher = dispatcher(factory);
        var bob = identity("bob");
        var secondCoordinator = policyReader();
        assertThatThrownBy(() -> secondCoordinator.checkCanSelectFromTable(bob, "lake", "sales", "orders"))
                .isInstanceOf(AuthorizationDeniedException.class);
        execute(dispatcher, "GRANT SELECT ON TABLE orders TO ROLE delegator WITH GRANT OPTION", "admin");
        execute(dispatcher, "GRANT SELECT ON TABLE lake.sales.orders TO reader", "alice");
        secondCoordinator.checkCanSelectFromTable(bob, "lake", "sales", "orders");
        execute(dispatcher, "REVOKE SELECT ON TABLE lake.sales.orders FROM delegator CASCADE", "admin");
        assertThatThrownBy(() -> secondCoordinator.checkCanSelectFromTable(bob, "lake", "sales", "orders"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(grants.listGrantsForRoles(Set.of("reader"))).isEmpty();
    }

    @Test
    void sqlReturnContainsDurableReceiptAndReplayUsesSameQueryIdentity() {
        var session = session("admin");
        var context = new StatementExecutionContext(null, session.queryId(), session);
        var statement = new AntlrSqlParser().parse("GRANT SELECT, INSERT ON TABLE sales.orders TO reader");
        var result = factory.execute(statement, context);
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.getString("request_id")).isEqualTo(session.queryId());
            assertThat(row.getInt("changed_grants")).isEqualTo(2);
            assertThat(row.getLong("authorization_revision")).isPositive();
        });
        assertThat(factory.execute(statement, context).rows()).isEqualTo(result.rows());
        assertThat(grants.listGrantsForRoles(Set.of("reader"))).hasSize(2);
    }

    @Test
    void sqlReceiptLookupConfirmsOnlyOwnOutcomeEvenAfterAuthorityRevocation() {
        var session = session("admin");
        var context = new StatementExecutionContext(null, session.queryId(), session);
        var parser = new AntlrSqlParser();
        factory.execute(parser.parse("GRANT SELECT ON TABLE orders TO reader"), context);
        new JdbcRoleStore(source).revokeRoleFromUser("admin", "owners");
        var lookup = parser.parse("SHOW PRIVILEGE MUTATION '" + session.queryId() + "'");
        assertThat(factory.execute(lookup, context).rows().get(0).getString("status")).isEqualTo("CONFIRMED");
        var bob = session("bob");
        var other = new StatementExecutionContext(null, bob.queryId(), bob);
        assertThat(factory.execute(lookup, other).rows().get(0).getString("status")).isEqualTo("UNCONFIRMED");
        var unknown = parser.parse("SHOW PRIVILEGE MUTATION '" + UUID.randomUUID() + "'");
        assertThat(factory.execute(unknown, context).rows().get(0).getString("status")).isEqualTo("UNCONFIRMED");
    }

    @Test
    void namespaceDefaultsAndQuotedNamesAreResolvedWithoutSplittingIdentifierContents() {
        var roleStore = new JdbcRoleStore(source);
        roleStore.createRole(Role.of("reader.with.dot"));
        execute(dispatcher(factory), "GRANT SELECT ON SCHEMA sales TO ROLE \"reader.with.dot\"", "admin");
        assertThat(grants.listGrantsForRoles(Set.of("reader.with.dot"))).singleElement().satisfies(grant -> {
            assertThat(grant.objectType()).isEqualTo("SCHEMA");
            assertThat(grant.catalog()).isEqualTo("lake");
            assertThat(grant.schema()).isEqualTo("sales");
            assertThat(grant.table()).isNull();
        });
    }

    @Test
    void absentAuthenticationAndBypassCannotUsePrivilegeSql() {
        for (var configuration : List.of(config(true), CoordinatorBootstrapConfig.withDefaults("unsecured", 0))) {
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
        var anonymous = new QuerySession(UUID.randomUUID().toString(), Map.of(), null, null, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        assertThatThrownBy(() -> dispatcher(factory).tryDispatch(null,
                new SqlCompiler().parseToAst("GRANT SELECT ON TABLE orders TO reader"), anonymous.queryId(), anonymous))
                .isInstanceOf(AccessDeniedException.class);
        assertThat(grants.listGrantsForRoles(Set.of("reader"))).isEmpty();
    }

    @Test
    void sqlCannotEscalateScopeOrTransferOwnership() {
        execute(dispatcher(factory), "GRANT SELECT ON TABLE orders TO delegator WITH GRANT OPTION", "admin");
        assertThatThrownBy(() -> execute(dispatcher(factory), "GRANT SELECT ON SCHEMA sales TO reader", "alice"))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThatThrownBy(() -> execute(dispatcher(factory), "GRANT OWNER ON TABLE orders TO reader", "admin"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> execute(dispatcher(factory), "GRANT READ_VOLUME ON TABLE orders TO reader", "admin"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(grants.listGrantsForRoles(Set.of("reader"))).isEmpty();
    }

    @Test
    void tenantSqlUsesTheProductionRegistrationAndCurrentMembershipAuthority() {
        var store = new org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore(source);
        store.createTenant(new org.pangrova.security.api.tenant.Tenant("Tenant.One", "display",
                org.pangrova.security.api.enums.TenantStatus.ACTIVE, null, List.of("lake"), List.of("sales"),
                null, Map.of(), Instant.EPOCH, "admin"));
        store.addUserToTenant("Tenant.One", "admin", org.pangrova.security.api.enums.TenantRole.OWNER);
        var dispatcher = dispatcher(factory);
        execute(dispatcher, "GRANT TENANT \"Tenant.One\" TO bob", "admin");
        assertThat(store.getTenantForUser("bob").orElseThrow().roleName()).isEqualTo("MEMBER");
        assertThat(store.getTenant("Tenant.One").orElseThrow().allowedSchemas()).containsExactly("sales");
        assertThatThrownBy(() -> execute(dispatcher, "GRANT TENANT \"Tenant.One\" TO alice", "bob"))
                .isInstanceOf(AuthorizationDeniedException.class);
        execute(dispatcher, "REVOKE TENANT \"Tenant.One\" FROM bob", "admin");
        assertThat(store.getTenantForUser("bob")).isEmpty();
    }

    @Test
    void modelPrivilegeSqlDrivesTheDurableRegistryAndPublicationAuthority() throws Exception {
        // Bootstrap: no role name implies authority and SQL rejects a literal wildcard target, so the
        // delegable model grants an administrator delegates from come from the administrative store.
        for (var privilege : List.of(Privilege.MANAGE_MODEL, Privilege.USAGE_MODEL)) {
            grants.addGrant(new PrivilegeGrant(null, "owners", privilege, "MODEL", "*",
                    null, null, null, true, false, "provisioner", Instant.now()));
        }
        var registry = new JdbcEmbeddingModelRegistry(source);
        registry.validateSchema();
        registry.create(boundModel("bge_m3", 768), identity("admin"));
        var bob = identity("bob");
        assertThatThrownBy(() -> registry.find("bge_m3", bob))
                .isInstanceOf(EmbeddingRegistryAccessDeniedException.class);
        assertThat(registry.listAll(bob)).isEmpty();

        var dispatcher = dispatcher(factory);
        assertThatThrownBy(() -> execute(dispatcher, "GRANT USAGE_MODEL ON MODEL \"*\" TO ROLE reader", "admin"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(grants.listGrantsForRoles(Set.of("reader"))).isEmpty();

        execute(dispatcher, "GRANT USAGE_MODEL ON MODEL bge_m3 TO ROLE reader", "admin");
        assertThat(registry.find("bge_m3", bob)).isPresent();
        assertThat(registry.listAll(bob)).extracting(EmbeddingModelDescriptor::name).containsExactly("bge_m3");
        // The deferred publication authority reads the same grant rows, so one REVOKE closes both planes.
        assertThat(observeModelGrantAuthority("bob")).hasSize(1);

        execute(dispatcher, "REVOKE USAGE_MODEL ON MODEL bge_m3 FROM ROLE reader CASCADE", "admin");
        assertThatThrownBy(() -> registry.find("bge_m3", bob))
                .isInstanceOf(EmbeddingRegistryAccessDeniedException.class);
        assertThatThrownBy(() -> observeModelGrantAuthority("bob"))
                .isInstanceOf(AuthorizationDeniedException.class);
    }

    private List<org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot>
            observeModelGrantAuthority(String principal) throws Exception {
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            return new JdbcCurrentModelAuthority().observe(connection, principal, Set.of("bge_m3"));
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
                List.of(executionFactory), List.of(), accessControl));
    }

    private static void execute(StatementDispatcher dispatcher, String sql, String actor) {
        var session = session(actor);
        var parsed = new AntlrSqlParser().parse(sql);
        assertThat(dispatcher.isRoutable(parsed)).isTrue();
        dispatcher.tryDispatch(null, new SqlCompiler().parseToAst(sql), session.queryId(), session);
    }

    private DynamicRbacAccessControl policyReader() {
        return new DynamicRbacAccessControl(new JdbcGrantStore(source), new JdbcRoleStore(source),
                new RowLevelSecurityFilter(new JdbcRowPolicyStore(source)),
                new ColumnMaskingProcessor(new JdbcColumnMaskStore(source)));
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

    private static CoordinatorBootstrapConfig config(boolean bypass) {
        var security = bypass ? CoordinatorBootstrapConfig.SecurityConfig.noop()
                : new CoordinatorBootstrapConfig.SecurityConfig(
                        "OAUTH2", "test-secret",
                        Map.of("issuerUri", "https://issuer.example.test"));
        return new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig("secured", 0, 30_000, CoordinatorDeploymentRole.COMBINED, "0.0.0.0"),
                new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false, false, false, false, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), null, security, null);
    }
}
