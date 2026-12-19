package org.pangrova.testing.integration.catalog;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.connector.iceberg.write.IcebergCompactionDataStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionGroupPlanner;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.coordinator.query.statement.CompactionPageExecution;
import org.pangrova.coordinator.query.statement.CompactionPlanPreparation;
import org.pangrova.coordinator.query.statement.CompactionSettlementReplay;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcCompactionPageAuthority;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Official Iceberg SDK and PostgreSQL sequential local maintenance; not independent Worker qualification. */
class IcebergCompactionPlanTraversalIntegrationTest {
    private static final long MIB = 1024L * 1024;
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    private static final TableIdentifier ID = TableIdentifier.of("compact_db", "streamed_plan");
    @TempDir Path scratch;

    @Test
    void synchronousTraversalReopensOriginalDurablePageChain() throws Exception {
        exercise(MigratedPostgres.create(), scratch);
    }

    static void exercise(DataSource db, Path scratch) throws Exception {
        var warehouse = Files.createDirectory(scratch.resolve("warehouse"));
        var spool = Files.createDirectory(scratch.resolve("plan-spool"));
        var limits = new IcebergCompactionDataStage.Limits(2, 4 * MIB, 1, 4 * MIB, 2 * MIB);
        var window = new IcebergCompactionGroupPlanner.Window(4, 2, 1_000_000, 32 * 1024, spool);
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("compact_db"));
            var source = catalog.createTable(ID, SCHEMA, PartitionSpec.builderFor(SCHEMA)
                    .identity("name").build(), Map.of("format-version", "2"));
            long value = 0;
            for (String name : List.of("blue", "red", "green")) {
                writeFile(source, name, ++value);
                writeFile(source, name, ++value);
            }
            long originalSnapshot = source.currentSnapshot().snapshotId();
            var metadata = ((HasTableOperations) source).operations().current();
            var identity = IcebergTableIdentity.of(metadata);
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "holder", 1,
                    IcebergTableIdentity.currentVersion(metadata).token());
            new JdbcTableControlMaintenanceStore(db).createRun(new TableMaintenanceRun(run.runId(), run.tableId(),
                    MaintenanceOperation.COMPACT, "MANUAL", MaintenanceRunState.RUNNING, run.versionBefore(),
                    "", Map.of(), "holder", Instant.now(), null));
            var scans = new ObservedTable(source);
            var first = new IcebergCompactionMaintenance(() -> scans, limits, window, () -> {});
            var plan = referenceBudgetPlan(first, run, identity);
            scans.scans.set(0);

            // Exact point-cursor API still yields all three canonical pages,
            // but needs three independent SDK metadata scans.
            var expected = pointPages(first, plan);
            assertThat(expected).hasSize(3);
            assertThat(scans.scans).hasValue(3);
            assertClean(spool);
            scans.scans.set(0);
            var firstAuthority = new JdbcCompactionPageAuthority(db);
            prepareInterruptedCursor(db, first, plan, expected, scans, spool);
            // A different connector and real catalog view resume the immutable
            // prepared metadata prefix without re-sorting on each visit.
            try (var independent = new HadoopCatalog(new Configuration(), warehouse.toString())) {
                var reopened = new ObservedTable(independent.loadTable(ID));
                var next = new IcebergCompactionMaintenance(() -> reopened, limits, window, () -> {});
                resumePreparedPlan(db, next, plan, expected, reopened, spool);
            }
            scans.scans.set(0);
            var staged = new AtomicInteger();
            var firstExecution = execution(first, firstAuthority, staged);
            var pause = new IllegalStateException("ordinary caller interrupted after one durable settlement");
            assertThatThrownBy(() -> firstExecution.advancePlan(plan, () -> {}, state -> {
                assertThat(state.issued().page()).isEqualTo(expected.get(0));
                throw pause;
            })).isSameAs(pause);
            assertThat(scans.scans).hasValue(1);
            assertThat(staged).hasValue(1);
            assertThat(firstAuthority.load(expected.get(0).cursor()).orElseThrow().settled()).isPresent();
            assertThat(firstAuthority.load(expected.get(1).cursor())).isEmpty();
            assertClean(spool);
            assertThat(source.currentSnapshot().snapshotId()).isEqualTo(originalSnapshot);

            // A newly constructed connector and actual JDBC authority replay
            // the original settled prefix, then process remaining groups in one SDK scan.
            try (var independent = new HadoopCatalog(new Configuration(), warehouse.toString())) {
                var reopened = new ObservedTable(independent.loadTable(ID));
                var next = new IcebergCompactionMaintenance(() -> reopened, limits, window, () -> {});
                var authority = new JdbcCompactionPageAuthority(db);
                var replay = new CompactionSettlementReplay(plan);
                var pages = new ArrayList<CompactionPlanPage>();
                var progress = execution(next, authority, staged).advancePlan(plan, () -> {}, state -> {
                    replay.append(state);
                    pages.add(state.issued().page());
                }).orElseThrow();
                assertThat(pages).containsExactlyElementsOf(expected);
                assertThat(progress.pages()).isEqualTo(3);
                assertThat(progress.estimatedInputFiles()).isEqualTo(6);
                assertThat(progress.stagedOutputFiles()).isEqualTo(3);
                assertThat(reopened.scans).hasValue(1);
                assertThat(staged).hasValue(3);
                assertThat(preparedRows(db, plan)).isZero();
                assertClean(spool);
                var settlements = verifiedWindowSource(db, authority, expected, replay);
                var publication = next.publish(plan, settlements, () -> {});
                assertThat(publication).isEqualTo(new CompactionMaintenance.Publication(6, 3, false));
                reopened.refresh();
                assertThat(reopened.currentSnapshot().parentId()).isEqualTo(originalSnapshot);
                try (var rows = IcebergGenerics.read(reopened).build()) {
                    assertThat(rows).extracting(row -> row.getField("id"))
                            .containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L);
                }
                try (var previous = reopened.newScan().useSnapshot(originalSnapshot).planFiles();
                     var current = reopened.newScan().planFiles()) {
                    assertThat(previous).hasSize(6);
                    assertThat(current).hasSize(3);
                }
            }
        }
    }

    private static CompactionMaintenance.SettlementSource verifiedWindowSource(DataSource db,
            JdbcCompactionPageAuthority authority, List<CompactionPlanPage> expected,
            CompactionSettlementReplay replay) {
        var readQueries = new AtomicInteger();
        var openedConnections = new AtomicInteger();
        var activeConnections = new AtomicInteger();
        var observedAuthority = new JdbcCompactionPageAuthority(
                observedReads(db, readQueries, openedConnections, activeConnections));
        var observedStates = observedAuthority.loadWindow(expected.get(0).cursor(), expected.size());
        assertThat(observedStates).containsExactlyElementsOf(expected.stream()
                .map(page -> authority.load(page.cursor()).orElseThrow()).toList());
        assertThat(readQueries).hasValue(1);
        assertThat(openedConnections).hasValue(1);
        assertThat(activeConnections).hasValue(0);
        readQueries.set(0);
        openedConnections.set(0);
        var prefix = observedAuthority.loadWindow(expected.get(0).cursor(), 2);
        assertThat(prefix).containsExactlyElementsOf(observedStates.subList(0, 2));
        assertThat(observedAuthority.loadWindow(expected.get(2).cursor(), 2))
                .containsExactly(observedStates.get(2));
        assertThat(readQueries).hasValue(2);
        assertThat(openedConnections).hasValue(2);
        assertThat(activeConnections).hasValue(0);
        readQueries.set(0);
        openedConnections.set(0);
        var readsAtFence = new ArrayList<Integer>();
        var sealed = replay.seal(observedAuthority);
        var original = sealed.open(() -> {
            assertThat(activeConnections).hasValue(0);
            readsAtFence.add(readQueries.get());
        });
        CompactionMaintenance.SettlementSource settlements = visitor -> original.visit(settlement -> {
            assertThat(activeConnections).hasValue(0);
            visitor.accept(settlement);
        });
        var visited = new ArrayList<CompactionPlanPage>();
        var expectedReads = new ArrayList<Integer>();
        settlements.visit(settlement -> {
            assertThat(activeConnections).hasValue(0);
            // Each cursor step checks entry, the loaded window and the verified receipt before delivery.
            expectedReads.addAll(List.of(visited.isEmpty() ? 0 : 1, 1, 1));
            assertThat(readsAtFence).containsExactlyElementsOf(expectedReads);
            visited.add(settlement.page());
        });
        assertThat(visited).containsExactlyElementsOf(expected);
        assertThat(readQueries).hasValue(1);
        assertThat(openedConnections).hasValue(1);
        expectedReads.add(1); // The terminal cursor step rechecks the lease without another window read.
        assertThat(readsAtFence).containsExactlyElementsOf(expectedReads);
        var checks = new AtomicInteger();
        var revoked = new IllegalStateException("Lease lost before delivery");
        var failed = sealed.open(() -> {
            assertThat(activeConnections).hasValue(0);
            if (checks.incrementAndGet() == 3) throw revoked;
        }).newCursor();
        assertThatThrownBy(() -> failed.next(0)).isSameAs(revoked);
        assertThatThrownBy(() -> failed.next(0)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not at the requested ordinal");
        assertThat(checks).hasValue(3);
        assertThat(readQueries).hasValue(2);
        assertThat(openedConnections).hasValue(2);
        return settlements;
    }

    private static DataSource observedReads(DataSource source, AtomicInteger queries,
            AtomicInteger openedConnections, AtomicInteger activeConnections) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class}, (proxy, method, args) -> {
                    var result = invoke(source, method, args);
                    if (!(result instanceof Connection connection)) return result;
                    openedConnections.incrementAndGet();
                    activeConnections.incrementAndGet();
                    return Proxy.newProxyInstance(Connection.class.getClassLoader(),
                            new Class<?>[] {Connection.class}, (jdbc, operation, values) -> {
                                if ("prepareStatement".equals(operation.getName())) queries.incrementAndGet();
                                if ("close".equals(operation.getName())) activeConnections.decrementAndGet();
                                return invoke(connection, operation, values);
                            });
                });
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] arguments)
            throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private static void prepareInterruptedCursor(DataSource db, IcebergCompactionMaintenance first,
            CompactionPlan plan, List<CompactionPlanPage> expected, ObservedTable scans, Path spool) throws Exception {
        var authority = new JdbcCompactionPageAuthority(db);
        var start = CompactionPlanPage.Cursor.start(plan);
        try (var preparation = new CompactionPlanPreparation(plan, first, authority)) {
            assertThat(preparation.prepareVisit(start, 1, Duration.ofSeconds(30), () -> {})).isTrue();
            assertThat(preparedRows(db, plan)).isEqualTo(1);
            assertThat(authority.planPreparation(plan).orElseThrow().sealed()).isFalse();
            assertThat(authority.load(expected.get(0).cursor())).isEmpty();
            assertThat(scans.scans).hasValue(1);
            // Six SDK descriptors exceed the two-file in-memory sorting window.
            try (var files = Files.list(spool)) {
                assertThat(files).isNotEmpty();
            }
        }
        assertClean(spool);
    }

    private static void resumePreparedPlan(DataSource db, IcebergCompactionMaintenance next,
            CompactionPlan plan, List<CompactionPlanPage> expected, ObservedTable scans, Path spool) throws Exception {
        var authority = new JdbcCompactionPageAuthority(db);
        var start = CompactionPlanPage.Cursor.start(plan);
        int visits = 0;
        try (var preparation = new CompactionPlanPreparation(plan, next, authority)) {
            while (preparation.prepareVisit(start, 1, Duration.ofSeconds(30), () -> {})) {
                visits++;
                assertThat(preparedRows(db, plan)).isEqualTo(Math.max(1, visits));
                assertThat(scans.scans).hasValue(1);
                for (var page : expected) assertThat(authority.load(page.cursor())).isEmpty();
            }
        }
        assertThat(visits).isEqualTo(expected.size());
        var prepared = authority.planPreparation(plan).orElseThrow();
        assertThat(prepared.sealed()).isTrue();
        for (var page : expected) assertThat(prepared.page(page.cursor())).isEqualTo(page);
        assertClean(spool);
    }

    private static long preparedRows(DataSource db, CompactionPlan plan) throws Exception {
        try (var conn = db.getConnection(); var query = conn.prepareStatement("""
                SELECT count(*) FROM compaction_prepared_plan_pages WHERE run_id=?
                """)) {
            query.setObject(1, plan.run().runId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return rows.getLong(1);
            }
        }
    }

    private static CompactionPlan referenceBudgetPlan(IcebergCompactionMaintenance maintenance,
            ConnectorMaintenanceRun run, TableIdentity identity) {
        var countBudget = new CompactionPlan.Budget(1, 1_000_000, 2, 4 * MIB, 4 * MIB, 1, 4 * MIB);
        var countPlan = maintenance.plan(run, identity, countBudget, () -> {});
        int tokenBytes = maintenance.nextPage(CompactionPlanPage.Cursor.start(countPlan), () -> {})
                .next().orElseThrow().token().orElseThrow().length();
        var fullBudget = new CompactionPlan.Budget(4, 1_000_000, 2, 4 * MIB, 4 * MIB, 1, 4 * MIB);
        var fullPlan = maintenance.plan(run, identity, fullBudget, () -> {});
        var all = maintenance.nextPage(CompactionPlanPage.Cursor.start(fullPlan), () -> {});
        assertThat(all.groups()).hasSize(3);
        int largest = all.groups().stream().mapToInt(group -> group.inputReference().length()).max().orElseThrow();
        var referenceBudget = new CompactionPlan.Budget(4, largest + 2 * tokenBytes, 2, 4 * MIB, 4 * MIB, 1, 4 * MIB);
        return maintenance.plan(run, identity, referenceBudget, () -> {});
    }

    private static List<CompactionPlanPage> pointPages(IcebergCompactionMaintenance maintenance,
            CompactionPlan plan) {
        var result = new ArrayList<CompactionPlanPage>();
        var cursor = CompactionPlanPage.Cursor.start(plan);
        while (true) {
            var page = maintenance.nextPage(cursor, () -> {});
            result.add(page);
            if (page.next().isEmpty()) return List.copyOf(result);
            cursor = page.next().orElseThrow();
        }
    }

    private static CompactionPageExecution execution(IcebergCompactionMaintenance maintenance,
            JdbcCompactionPageAuthority authority, AtomicInteger staged) {
        return new CompactionPageExecution(maintenance, authority, (issued, fence) -> {
            // The local stage must observe its own original persisted attempts first.
            assertThat(authority.load(issued.page().cursor()).map(CompactionPageAuthority.State::issued))
                    .contains(issued);
            return issued.attempts().stream().map(attempt -> {
                var receipt = maintenance.stage(attempt, fence);
                staged.incrementAndGet();
                return receipt;
            }).toList();
        });
    }

    private static void assertClean(Path spool) throws IOException {
        try (var files = Files.list(spool)) {
            assertThat(files).isEmpty();
        }
    }

    private static void writeFile(Table table, String name, long id) throws IOException {
        var row = GenericRecord.create(SCHEMA);
        row.setField("id", id);
        row.setField("name", name);
        var partition = new PartitionKey(table.spec(), SCHEMA);
        partition.partition(row);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(SCHEMA).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    /** Counts real SDK metadata scans on the same independent SDK table operations. */
    private static final class ObservedTable extends BaseTable {
        private final AtomicInteger scans = new AtomicInteger();

        private ObservedTable(Table table) {
            super(((HasTableOperations) table).operations(), table.name());
        }

        @Override
        public TableScan newScan() {
            scans.incrementAndGet();
            return super.newScan();
        }
    }
}
