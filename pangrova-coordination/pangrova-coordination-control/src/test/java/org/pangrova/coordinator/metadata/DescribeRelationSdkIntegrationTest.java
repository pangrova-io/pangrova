package org.pangrova.coordinator.metadata;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.task.DescribeTableTask;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.testing.testkit.security.mask.InMemoryEnrichedColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Actual SQL parser, dispatcher authorization, deployment registry, and Paimon SDK schema handoff. */
class DescribeRelationSdkIntegrationTest {
    @TempDir Path warehouse;

    private static final UserIdentity READER = new UserIdentity("reader", Set.of(), Map.of(), Instant.EPOCH);
    private static final Identifier ORDERS = new Identifier("db", "orders", null, null);
    private static final Identifier LITERAL = new Identifier("db", "orders$snapshots", null, null);
    private static final String LITERAL_SQL = "DESCRIBE lake.db.\"orders$snapshots\"";
    private static final String SYSTEM_SQL = "DESCRIBE lake.db.orders$snapshots";

    @Test
    void exactPhysicalAndMetadataNamesUseDistinctAuthorizedSchemaLookups() throws Exception {
        var factory = new PluginConnectorHandleFactory(getClass().getClassLoader(),
                new SecretResolverRegistry(), descriptor -> Optional.empty());
        var registry = new CatalogRegistry(memoryTableStores(), new MetadataBootstrapTest.InMemoryCatalogDeployments(),
                factory, null, null);
        try (var sdk = new FileSystemCatalog(new LocalFileIO(), new org.apache.paimon.fs.Path(warehouse.toString()))) {
            sdk.createDatabase("db", false);
            create(sdk, ORDERS, "id");
            create(sdk, LITERAL, "literal_id");
            create(sdk, new Identifier("db", "orphan$snapshots", null, null), "orphan_id");
            registry.register(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon",
                    CatalogState.ACTIVE, Map.of("warehouse", warehouse.toString(), "cache-enabled", "false"),
                    "", Set.of()));

            var literal = authority(grant(Privilege.SHOW_COLUMNS, "orders$snapshots", null));
            var metadata = authority(grant(Privilege.SELECT, "orders", null));
            var both = authority(grant(Privilege.SHOW_COLUMNS, "orders$snapshots", null),
                    grant(Privilege.SHOW_COLUMNS, "orders", null), grant(Privilege.SELECT, "orders", null));
            var columnOnly = authority(grant(Privilege.SELECT, "orders", "id"));

            assertThat(describe(registry, literal, LITERAL_SQL)).containsExactly("literal_id");
            assertThat(describe(registry, metadata, SYSTEM_SQL)).contains("snapshot_id", "schema_id", "commit_kind")
                    .doesNotContain("literal_id");
            assertThat(describe(registry, both, "DESCRIBE orders")).containsExactly("id");
            assertThatThrownBy(() -> describe(registry, literal, SYSTEM_SQL)).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> describe(registry, metadata, LITERAL_SQL)).isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> describe(registry, columnOnly, SYSTEM_SQL))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> describe(registry, both, "DESCRIBE other.db.\"orders$snapshots\""))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> describe(registry, null, LITERAL_SQL)).isInstanceOf(AccessDeniedException.class);
            var masks = new InMemoryEnrichedColumnMaskStore();
            masks.saveColumnMask(new ColumnMask(0, "mask-orders", "lake", "db", "orders", "id", "NULL",
                    List.of(), List.of(), true, null));
            assertThatThrownBy(() -> describe(registry,
                    authority(masks, grant(Privilege.SELECT, "orders", null)), SYSTEM_SQL))
                    .isInstanceOf(AccessDeniedException.class);

            // A physical decorated spelling is not a fallback when the unquoted metadata base is absent.
            var orphan = authority(grant(Privilege.SELECT, "orphan", null),
                    grant(Privilege.SHOW_COLUMNS, "orphan$snapshots", null));
            assertThat(describe(registry, orphan, "DESCRIBE lake.db.\"orphan$snapshots\""))
                    .containsExactly("orphan_id");
            assertThatThrownBy(() -> describe(registry, orphan, "DESCRIBE lake.db.orphan$snapshots"))
                    .hasMessageContaining("Table not found");
            assertThatThrownBy(() -> describe(registry, both, "DESCRIBE lake.db.orders$unknown_kind"))
                    .hasMessageContaining("System table has no Native reader");

            registry.register(new CatalogDescriptor("cached", CatalogType.CONNECTOR, "paimon",
                    CatalogState.ACTIVE, Map.of("warehouse", warehouse.toString(), "cache-enabled", "true"),
                    "", Set.of()));
            var cached = authority(PrivilegeGrant.of("reader-role", Privilege.SHOW_COLUMNS,
                    "TABLE", "cached", "db", "orders$snapshots", null));
            assertThatThrownBy(() -> describe(registry, cached, "DESCRIBE cached.db.\"orders$snapshots\""))
                    .hasMessageContaining("has not qualified literal dollar table names");

            var session = SessionContextConverter.toConnectorSession(query(), "lake", "db");
            var connector = registry.metadataForQuery("lake", session);
            var entity = connector.getPhysicalTableHandle(session, new SchemaTableName("db", "orders$snapshots"));
            registry.tableControl().registrations().adopt("lake", "db", "orders$snapshots", READER.principal(),
                    connector.getTableIdentity(session, entity), connector.observeVersion(session, entity));
            assertThat(describe(registry, both, LITERAL_SQL)).containsExactly("literal_id");

            String priorUuid = sdk.getTable(LITERAL).uuid();
            sdk.dropTable(LITERAL, false);
            create(sdk, LITERAL, "replacement_id");
            assertThat(sdk.getTable(LITERAL).uuid()).isNotEqualTo(priorUuid);
            assertThatThrownBy(() -> describe(registry, both, LITERAL_SQL))
                    .isInstanceOf(AccessDeniedException.class);

            // The Paimon typed metadata selector now proves the exact physical base owner.
            var base = connector.getPhysicalTableHandle(session, new SchemaTableName("db", "orders"));
            registry.tableControl().registrations().adopt("lake", "db", "orders", READER.principal(),
                    connector.getTableIdentity(session, base), connector.observeVersion(session, base));
            assertThat(describe(registry, both, SYSTEM_SQL)).contains("snapshot_id").doesNotContain("literal_id");
            String originalBaseUuid = sdk.getTable(ORDERS).uuid();
            sdk.dropTable(ORDERS, false);
            create(sdk, ORDERS, "replacement_base_id");
            assertThat(sdk.getTable(ORDERS).uuid()).isNotEqualTo(originalBaseUuid);
            assertThatThrownBy(() -> describe(registry, both, SYSTEM_SQL)).isInstanceOf(AccessDeniedException.class);
        } finally {
            registry.shutdown();
            factory.shutdown();
        }
    }

    private static void create(FileSystemCatalog sdk, Identifier identifier, String column) throws Exception {
        sdk.createTable(identifier, Schema.newBuilder().column(column, DataTypes.BIGINT())
                .option("bucket", "-1").option("file.format", "parquet").build(), false);
        ReadBindingSdkFixture.write((FileStoreTable) sdk.getTable(identifier), 1);
    }

    private static List<String> describe(CatalogRegistry registry, AccessControl access, String sql) {
        var task = new DescribeTableTask(new ShowDescribeExecutor(registry));
        Map<Class<? extends Statement>, MetadataTask<?>> tasks = Map.of(DescribeTableStatement.class, task);
        var captured = new AtomicReference<StatementResult>();
        var dispatch = new StatementDispatcher(new StatementDispatcherContext(null,
                List.of(new MetadataExecutionFactory(tasks)), List.of(event -> captured.set(event.result())), access));
        var session = query();
        dispatch.tryDispatch(null, new AntlrSqlParser().parse(sql), session.queryId(), session)
                .toCompletableFuture().join();
        return captured.get().rows().stream().map(row -> row.getString("column_name")).toList();
    }

    private static QuerySession query() {
        return new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", "lake", "schema", "db"),
                READER, "tenant", Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static PrivilegeGrant grant(Privilege privilege, String table, String column) {
        return PrivilegeGrant.of("reader-role", privilege, column == null ? "TABLE" : "COLUMN",
                "lake", "db", table, column);
    }

    private static AccessControl authority(PrivilegeGrant... grants) {
        return authority(new InMemoryEnrichedColumnMaskStore(), grants);
    }

    private static AccessControl authority(InMemoryEnrichedColumnMaskStore masks, PrivilegeGrant... grants) {
        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of("reader-role"));
        roles.grantRoleToUser(UserRoleAssignment.of(READER.principal(), "reader-role"));
        return new DynamicRbacAccessControl(new StaticGrantStore(List.of(grants)), roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(masks));
    }
}
