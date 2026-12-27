package org.pangrova.coordinator.metadata;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.task.DescribeTableTask;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.coordinator.result.CoordinatorResultBuffer;
import org.pangrova.coordinator.result.CoordinatorResultService;
import org.pangrova.coordinator.result.CoordinatorResultWriter;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogHealthStatus;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.mask.InMemoryEnrichedColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;
import org.pangrova.types.Type;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.value.ColumnValue;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.result.CoordinatorResultTestAccess.streamedRoot;

/** Actual authorized DESCRIBE dispatcher, selected SDK schema and Arrow publication. */
@Tag("integration")
class DescribeWriteDefaultIntegrationTest {
    private static final String TENANT = "tenant-a";
    private static final UserIdentity READER = new UserIdentity("reader", Set.of(), Map.of(), Instant.EPOCH);
    private static final SchemaTableName TABLE = new SchemaTableName("db", "defaults");
    private static final List<String> BASIC = List.of("column_name", "data_type");
    private static final List<String> EXTENDED = List.of("column_name", "data_type", "file_storage", "write_default");
    private static final List<ConnectorTableMetadata.Column> COLUMNS = List.of(
            new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
            column("priority", PangrovaType.BIGINT, null, 42L),
            column("status", PangrovaType.VARCHAR, null, ""),
            column("amount", PangrovaType.DECIMAL, new DecimalType(16, 4), new BigDecimal("12.3400")),
            column("clock", PangrovaType.TIME, null, LocalTime.of(23, 59, 59, 123_456_000)),
            new ConnectorTableMetadata.Column("zoned", PangrovaType.TIMESTAMP_TZ),
            column("payload", PangrovaType.VARBINARY, null, new byte[]{0, 1, 2, 3}));

    @TempDir Path warehouse;

    @Test
    void exactSelectedWriteDefaultsAreVisibleWithoutReadingRows() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    static void verify(DataSource db, Path warehouse) throws Exception {
        var directory = new PostgresCatalogDeploymentRepository(db);
        Path ice = Files.createDirectory(warehouse.resolve("iceberg"));
        var descriptor = new CatalogDescriptor("ice", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("type", "hadoop", "warehouse", ice.toString()), "", Set.of(TENANT));
        directory.saveCatalogDescriptor(descriptor);
        try (var sdk = new HadoopCatalog(new Configuration(), ice.toString()); var results = new Results()) {
            var iceberg = new IcebergMetadata(sdk, "ice");
            var registry = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)), directory,
                    current -> new MetadataHandle(current, iceberg), null, null);
            try {
                registry.initialize();
                var session = SessionContextConverter.toConnectorSession(query(), "ice", "db");
                iceberg.createSchema(session, "db", Map.of());
                iceberg.createTable(session, new ConnectorTableMetadata(TABLE,
                        COLUMNS.stream().map(ConnectorTableMetadata.Column::name).toList(), COLUMNS, Map.of()));
                var sdkTable = sdk.loadTable(TableIdentifier.of("db", "defaults"));
                sdkTable.updateSchema().updateColumnDefault("zoned",
                        Literal.of("2026-12-09T04:05:06.123456+00:00")
                                .to(org.apache.iceberg.types.Types.TimestampType.withZone())).commit();
                var task = new DescribeTableTask(new ShowDescribeExecutor(registry));
                var access = authorizedReader();
                // Plain DESCRIBE publishes the same declared domain as EXTENDED, not the enum family name.
                results.assertRows(task, access, "DESCRIBE ice.db.defaults", BASIC,
                        expected("42").stream().map(cells -> List.of(cells.get(0), cells.get(1))).toList());
                results.assertRows(task, access, "DESCRIBE ice.db.defaults EXTENDED", EXTENDED, expected("42"));
                var table = sdk.loadTable(TableIdentifier.of("db", "defaults"));
                table.updateSchema().updateColumnDefault("priority", Literal.of(99L)).commit();
                assertThat(table.schema().findField("priority").initialDefault()).isEqualTo(42L);
                results.assertRows(task, access, "DESCRIBE ice.db.defaults EXTENDED", EXTENDED, expected("99"));
            } finally {
                registry.shutdown();
            }
        }
    }

    private static List<List<String>> expected(String priority) {
        // DESCRIBE publishes the declared domain: a decimal keeps the precision and scale the table declares,
        // and a zoned instant keeps the SQL-standard spelling the type model authors.
        return List.of(row("id", "BIGINT", null), row("priority", "BIGINT", priority),
                row("status", "VARCHAR", ""), row("amount", "DECIMAL(16,4)", "12.3400"),
                row("clock", "TIME", "23:59:59.123456"),
                row("zoned", "TIMESTAMP WITH TIME ZONE", "2026-12-09T04:05:06.123456Z"),
                row("payload", "VARBINARY", "0x00010203"));
    }

    private static List<String> row(String name, String type, String value) {
        return Arrays.asList(name, type, null, value);
    }

    private static ConnectorTableMetadata.Column column(String name, PangrovaType type, Type parameterized, Object raw) {
        return new ConnectorTableMetadata.Column(name, type, OptionalInt.empty(), parameterized,
                Optional.of(ColumnValue.of(raw)));
    }

    private static QuerySession query() {
        return new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", "ice", "schema", "db"), READER,
                TENANT, Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static AccessControl authorizedReader() {
        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of("reader-role"));
        roles.grantRoleToUser(UserRoleAssignment.of(READER.principal(), "reader-role"));
        var grants = List.of(PrivilegeGrant.of("reader-role", Privilege.SHOW_COLUMNS, "TABLE",
                "ice", "db", "defaults", null));
        return new DynamicRbacAccessControl(new StaticGrantStore(grants), roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new InMemoryEnrichedColumnMaskStore()));
    }

    /** Borrows the genuine SDK metadata. DESCRIBE must not enumerate data splits. */
    private static final class MetadataHandle implements CatalogHandle {
        private final CatalogDescriptor descriptor;
        private final ConnectorMetadata metadata;
        private CatalogState state;

        MetadataHandle(CatalogDescriptor descriptor, ConnectorMetadata metadata) {
            this.descriptor = descriptor;
            this.metadata = metadata;
            this.state = descriptor.state();
        }
        @Override public CatalogDescriptor getDescriptor() { return descriptor; }
        @Override public CatalogState getState() { return state; }
        @Override public void setState(CatalogState value) { state = value; }
        @Override public ConnectorMetadata getMetadata(ConnectorSession session) { return metadata; }
        @Override public CatalogHealthStatus checkHealth() { return CatalogHealthStatus.healthy(); }
        @Override public void shutdown() { }
        @Override public ConnectorSplitManager getSplitManager() {
            throw new UnsupportedOperationException("DESCRIBE cannot enumerate data splits");
        }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException("DESCRIBE cannot read row payloads");
        }
    }

    private static final class Results implements AutoCloseable {
        private final RootAllocator allocator = new RootAllocator();
        private final java.util.concurrent.ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        private final CoordinatorResultBuffer buffer = new CoordinatorResultBuffer(scheduler, 60_000L);
        private final CoordinatorResultService service = new CoordinatorResultService(buffer,
                new CoordinatorResultWriter(allocator), new ResultEndpoint("localhost", 9091, "unused", "grpc"),
                ignored -> () -> { });

        void assertRows(DescribeTableTask task, AccessControl access, String sql, List<String> columns,
                List<List<String>> expected) throws Exception {
            var context = query();
            var state = new QueryStateMachine();
            var tracker = new CoordinatorTaskTracker();
            var owner = state.bindConnectorAuthority(tracker.openQueryIssuance(context.queryId()));
            try {
                assertThat(publish(task, access, sql, columns, context.withQueryAuthority(owner), state))
                        .containsExactlyElementsOf(expected);
            } finally {
                if (!state.isTerminal()) state.tryTransition(QueryState.CANCELLED);
                tracker.sealQueryIssuance(context.queryId());
                owner.cleanupMetadata().requireSuccess();
                tracker.retireQueryIssuance(context.queryId());
            }
        }

        private List<List<String>> publish(DescribeTableTask task, AccessControl access, String sql,
                List<String> columns, QuerySession context, QueryStateMachine state) throws Exception {
            var statement = new AntlrSqlParser().parse(sql);
            var factory = new MetadataExecutionFactory(Map.of(DescribeTableStatement.class, task));
            var dispatcher = new StatementDispatcher(new StatementDispatcherContext(service, List.of(factory),
                    List.of(), access));
            var dispatch = dispatcher.tryDispatch(state, statement, context.queryId(), context)
                    .toCompletableFuture().join();
            assertThat(dispatch).isNotNull();
            assertThat(state.status().state()).isEqualTo(QueryState.FINISHED);
            assertThat(state.status().disposition()).isEqualTo(ResultDisposition.STREAM);
            try (var lease = buffer.claim(context.queryId())) {
                assertThat(lease).isNotNull();
                var root = streamedRoot(lease::streamTo);
                assertThat(root.getSchema().getFields()).extracting(field -> field.getName())
                        .containsExactlyElementsOf(columns);
                assertThat(root.getSchema().getFields()).allSatisfy(field -> {
                    assertThat(field.getType()).isEqualTo(ArrowType.Utf8.INSTANCE);
                    if (field.getName().equals("write_default")) assertThat(field.isNullable()).isTrue();
                });
                var rows = new ArrayList<List<String>>();
                for (int index = 0; index < root.getRowCount(); index++) {
                    var row = new ArrayList<String>();
                    for (var field : root.getFieldVectors()) {
                        var value = field.getObject(index);
                        row.add(value == null ? null : value.toString());
                    }
                    rows.add(row);
                }
                return rows;
            }
        }

        @Override public void close() throws InterruptedException {
            service.close();
            scheduler.shutdownNow();
            assertThat(scheduler.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            allocator.close();
        }
    }
}
