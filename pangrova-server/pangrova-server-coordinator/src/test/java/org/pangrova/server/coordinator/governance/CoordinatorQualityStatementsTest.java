package org.pangrova.server.coordinator.governance;

import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.lineage.LineageBackend;
import org.pangrova.governance.api.lineage.LineageEvent;
import org.pangrova.governance.api.quality.QualityQueryResult;
import org.pangrova.governance.api.quality.QualityReadRequest;
import org.pangrova.governance.quality.executor.sql.SqlQualityRuleExecutor;
import org.pangrova.governance.runtime.GovernanceContext;
import org.pangrova.governance.runtime.GovernanceDeps;
import org.pangrova.governance.runtime.classification.ColumnTagService;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.governance.runtime.quality.AlertChannelRegistry;
import org.pangrova.governance.runtime.quality.CronScheduler;
import org.pangrova.governance.runtime.quality.DataQualityAlerter;
import org.pangrova.governance.runtime.quality.GovernanceStatementHandler;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.governance.TableControlQualityRuleStore;
import org.pangrova.metadata.testinfra.TestCatalogRegistry;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.governance.postgresql.JdbcQualityRuleStore;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.table.api.identity.CatalogDeploymentIdentity;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorQualityStatementsTest extends ContainerTestBase {
    private static final String TENANT = "quality-tenant";
    private DataSource source;
    private GovernanceContext governance;
    private StatementDispatcher dispatcher;
    private StatementResult result;
    private String catalog;
    private String schema;
    private UUID tableId;
    private JdbcTenantStore tenants;
    private TestCatalogRegistry catalogs;
    private DynamicRbacAccessControl access;

    @BeforeEach
    void setup() throws Exception {
        source = MigratedPostgres.create();
        try (var connection = source.getConnection(); var sql = connection.createStatement()) {
            catalog = connection.getCatalog();
            schema = connection.getSchema();
            sql.execute("CREATE TABLE quality_source(amount BIGINT)");
            sql.execute("INSERT INTO quality_source VALUES(1),(2),(3),(-1),(NULL)");
        }
        var deployments = new PostgresCatalogDeploymentRepository(source);
        var descriptor = new CatalogDescriptor(catalog, CatalogType.INTERNAL, "internal", CatalogState.ACTIVE,
                Map.of(), "", Set.of());
        deployments.saveCatalogDescriptor(descriptor);
        descriptor = deployments.getCatalogDescriptor(catalog).orElseThrow();
        var deployed = descriptor;
        catalogs = new TestCatalogRegistry(memoryTableStores(), deployments);
        var control = new TableControlService(new JdbcTableControlStore(source), name ->
                new CatalogDeploymentIdentity(deployed.incarnationId(), deployed.revision()));
        catalogs.setTableControlService(control);
        tableId = control.registrations().registerCreated(catalog, schema, "quality_source", "alice",
                Optional.empty(), Optional.empty()).orElseThrow().tableId();
        tenants = new JdbcTenantStore(source);
        tenants.createTenant(new Tenant(TENANT, "Quality", TenantStatus.ACTIVE,
                new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40),
                List.of(), List.of(), null, Map.of(), Instant.EPOCH, "test"));
        var roles = new JdbcRoleStore(source);
        roles.createRole(Role.of("owners"));
        for (String user : List.of("alice", "bob", "mallory")) {
            tenants.addUserToTenant(TENANT, user, TenantRole.MEMBER);
        }
        for (String user : List.of("alice", "bob")) roles.grantRoleToUser(UserRoleAssignment.of(user, "owners"));
        var grants = new JdbcGrantStore(source);
        grants.addGrant(PrivilegeGrant.of("owners", Privilege.OWNER, "CATALOG", catalog, null, null, null));
        access = new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(new JdbcRowPolicyStore(source)),
                new ColumnMaskingProcessor(new JdbcColumnMaskStore(source)));
        installStatements(false);
    }

    private void installStatements(boolean scheduled) {
        if (governance != null) governance.close();
        var store = new TableControlQualityRuleStore(catalogs.tableGovernance(), new JdbcQualityRuleStore(source));
        var executor = new SqlQualityRuleExecutor((request, owner) -> read(request));
        var handler = new GovernanceStatementHandler(store, executor,
                new DataQualityAlerter(new AlertChannelRegistry()));
        governance = new GovernanceContext(new GovernanceDeps(new LineageEventEmitter(new LineageBackend() {
            @Override public void send(LineageEvent event) { }
            @Override public void close() { }
        }), handler, null, scheduled
                ? CronScheduler.forScheduledHandler(
                        (rule, epoch, at) -> handler.handleScheduledRule(rule, executor), () -> true, null)
                : new CronScheduler(handler),
                new ColumnTagService(table -> tableId)));
        var factory = new MetadataExecutionFactory(Map.of());
        CoordinatorQualityStatements.register(factory, governance, catalogs, new TenantResolver(tenants), access,
                parent -> executor);
        dispatcher = new StatementDispatcher(new StatementDispatcherContext(null, List.of(factory),
                List.of(event -> result = event.result()), access));
    }

    @AfterEach
    void close() {
        if (governance != null) governance.close();
    }

    @Test
    void storedRuleNegatesTheEntireDisjunctionForNullableRows() {
        String predicate = "NOT (amount <= 0 OR amount = 3) AND (amount IS NULL OR amount > 0)";
        execute("CREATE DATA QUALITY RULE grouped ON " + target()
                + " CHECK (" + predicate + ") SEVERITY WARNING", "alice");
        long id = result.rows().get(0).getLong("rule_id");
        assertThat(new JdbcQualityRuleStore(source).getRule(id)).hasValueSatisfying(rule ->
                assertThat(QualityReadSql.expression(rule.checkExpression()))
                        .isEqualTo(QualityReadSql.expression(predicate)));
        execute("RUN DATA QUALITY CHECK ON " + target(), "alice");
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.getLong("rule_id")).isEqualTo(id);
            assertThat(row.getLong("total_rows")).isEqualTo(5);
            assertThat(row.getLong("failed_rows")).as("3, -1 and SQL NULL").isEqualTo(3);
            assertThat(row.getBoolean("passed")).isFalse();
        });
    }

    @Test
    void createShowRunReopenDurableRuleAndMatchIndependentRowOracle() throws Exception {
        execute("CREATE DATA QUALITY RULE positive ON " + target()
                + " CHECK (amount > 0) SEVERITY ERROR MESSAGE 'positive rows'", "alice");
        long id = result.rows().get(0).getLong("rule_id");
        assertThat(id).isBetween(1L, Long.MAX_VALUE - 1L);
        assertThat(new JdbcQualityRuleStore(source).getRule(id)).hasValueSatisfying(rule -> {
            assertThat(rule.tableId()).isEqualTo(tableId);
            assertThat(rule.executionIdentity().principal()).isEqualTo("alice");
        });
        execute("SHOW DATA QUALITY RULES ON " + target(), "alice");
        assertThat(result.rows()).hasSize(1);
        execute("RUN DATA QUALITY CHECK ON " + target(), "alice");
        long total = 0;
        long failed = 0;
        try (var connection = source.getConnection(); var sql = connection.createStatement();
                var rows = sql.executeQuery("SELECT amount FROM quality_source")) {
            while (rows.next()) {
                Long amount = rows.getObject(1, Long.class);
                total++;
                if (amount == null || amount <= 0) failed++;
            }
        }
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.getBoolean("passed")).isFalse();
            assertThat(row.getString("table_id")).isEqualTo(tableId.toString());
        });
        assertThat(result.rows().get(0).getLong("total_rows")).isEqualTo(total);
        assertThat(result.rows().get(0).getLong("failed_rows")).isEqualTo(failed);
    }

    @Test
    void duplicateCreationCannotOverwriteExistingDefinition() {
        execute("CREATE DATA QUALITY RULE positive ON " + target() + " CHECK (amount > 0) SEVERITY ERROR", "alice");
        assertThatThrownBy(() -> execute("CREATE DATA QUALITY RULE positive ON " + target()
                + " CHECK (amount > 100) SEVERITY WARNING", "alice"))
                .hasMessageContaining("Failed to save quality rule");
        execute("SHOW DATA QUALITY RULES ON " + target(), "alice");
        assertThat(result.rows()).singleElement().satisfies(row -> assertThat(row.getString("severity")).isEqualTo("ERROR"));
    }

    @Test
    void anotherAuthorizedPrincipalCannotReadOrExecuteTheRulesOwnerIdentity() {
        execute("CREATE DATA QUALITY RULE positive ON " + target() + " CHECK (amount > 0) SEVERITY ERROR", "alice");
        assertThatThrownBy(() -> execute("CREATE DATA QUALITY RULE positive ON " + target()
                + " CHECK (amount > 100) SEVERITY WARNING", "bob"))
                .hasMessageContaining("Failed to save quality rule");
        execute("SHOW DATA QUALITY RULES ON " + target(), "bob");
        assertThat(result.rows()).isEmpty();
        execute("RUN DATA QUALITY CHECK ON " + target(), "bob");
        assertThat(result.rows()).isEmpty();
        assertThat(result.columnNames()).contains("total_rows", "failed_rows");
    }

    @Test
    void onlyTheAuthorizedCreatorCanDropAndReplaceAScheduledRule() {
        installStatements(true);
        String create = "CREATE DATA QUALITY RULE positive ON " + target()
                + " CHECK (amount > 0) SEVERITY ERROR SCHEDULE '*/5 * * * *'";
        String drop = "DROP DATA QUALITY RULE positive ON " + target();
        execute(create, "alice");
        long original = result.rows().get(0).getLong("rule_id");
        assertThatThrownBy(() -> execute(drop, "bob")).hasMessageContaining("No matching quality rule");
        assertThatThrownBy(() -> execute(drop, "mallory"))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        execute(drop, "alice");
        assertThat(result.rows().get(0).getLong("rule_id")).isEqualTo(original);
        assertThatThrownBy(() -> execute(drop, "alice")).hasMessageContaining("No matching quality rule");
        execute("SHOW DATA QUALITY RULES ON " + target(), "alice");
        assertThat(result.rows()).isEmpty();
        execute(create, "alice");
        assertThat(result.rows().get(0).getLong("rule_id")).isNotEqualTo(original);
    }

    @Test
    void failedWarningQueryCannotPublishUnmeasuredZeroCounts() throws Exception {
        execute("CREATE DATA QUALITY RULE unavailable ON " + target()
                + " CHECK (missing_column > 0) SEVERITY WARNING", "alice");
        assertThatThrownBy(() -> execute("RUN DATA QUALITY CHECK ON " + target(), "alice"))
                .isInstanceOf(RuntimeException.class).hasMessageContaining("Fixture SQL failed");
        try (var connection = source.getConnection(); var sql = connection.createStatement();
                var rows = sql.executeQuery("SELECT count(*) FROM quality_check_results")) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isZero();
        }
    }

    @Test
    void missingGrantInvalidScheduleAndUnboundParametersFailBeforePersistence() {
        assertThatThrownBy(() -> execute("CREATE DATA QUALITY RULE denied ON " + target()
                + " CHECK (amount > 0) SEVERITY ERROR", "mallory"))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        assertThatThrownBy(() -> execute("CREATE DATA QUALITY RULE unavailable ON " + target()
                + " CHECK (amount > 0) SEVERITY ERROR SCHEDULE '*/5 * * * *'", "alice"))
                .hasMessageContaining("COMBINED Coordinator with Meta");
        execute("SHOW DATA QUALITY RULES ON " + target(), "alice");
        assertThat(result.rows()).isEmpty();

        installStatements(true);
        for (String suffix : List.of("CHECK (amount > ?) SEVERITY ERROR",
                "CHECK (COUNT(*) > 0) SEVERITY ERROR", "CHECK (amount > 0) SEVERITY ERROR SCHEDULE 'invalid'")) {
            assertThatThrownBy(() -> execute("CREATE DATA QUALITY RULE invalid ON " + target() + " " + suffix, "alice"))
                    .isInstanceOf(RuntimeException.class);
        }
        execute("SHOW DATA QUALITY RULES ON " + target(), "alice");
        assertThat(result.rows()).isEmpty();
    }

    private void execute(String sql, String user) {
        String id = UUID.randomUUID().toString();
        var session = new QuerySession(id, Map.of(), new UserIdentity(user, Set.of(), Map.of(), Instant.now()), TENANT,
                Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var statement = new AntlrSqlParser().parse(sql);
        assertThat(dispatcher.isRoutable(statement)).isTrue();
        dispatcher.tryDispatch(null, statement, id, session).toCompletableFuture().join();
    }

    private String target() { return catalog + "." + schema + ".quality_source"; }

    private QualityQueryResult read(QualityReadRequest request) {
        try (var connection = source.getConnection(); var sql = connection.createStatement();
                var rows = sql.executeQuery(QualityReadSql.render(request))) {
            if (request.type() == QualityQueryType.COUNTS) {
                assertThat(rows.next()).isTrue();
                return new QualityQueryResult(rows.getLong(1), rows.getLong(2), List.of(), java.util.Map.of());
            }
            List<List<String>> samples = new ArrayList<>();
            while (rows.next()) {
                List<String> row = new ArrayList<>();
                for (int column = 1; column <= rows.getMetaData().getColumnCount(); column++) row.add(rows.getString(column));
                samples.add(row);
            }
            return new QualityQueryResult(samples.size(), samples.size(), samples, java.util.Map.of());
        } catch (java.sql.SQLException failure) {
            throw new IllegalStateException("Fixture SQL failed", failure);
        }
    }
}
