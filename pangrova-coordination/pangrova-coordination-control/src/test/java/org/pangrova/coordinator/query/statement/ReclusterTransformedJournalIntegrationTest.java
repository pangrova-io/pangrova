package org.pangrova.coordinator.query.statement;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.clustering.ClusteringMaintenance;
import org.pangrova.connector.api.enums.ClusteringMode;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.parser.api.ast.statement.ReclusterTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlProvenance;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual transformed SQL scope, independent SDK catalog handles and PostgreSQL journal recovery. */
@Tag("integration")
class ReclusterTransformedJournalIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    private static final String REVISION = "clustering_revision";
    private static final String RANGE = "event_date >= DATE '2024-02-01' AND event_date < DATE '2024-04-01'";
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "events");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "event_date", Types.DateType.get()),
            Types.NestedField.optional(2, "payload", Types.StringType.get()));

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "date-range-user"; }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "date-range-tenant"); }
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
    };

    @Test
    void monthRangePublicationAndRecovery() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    /** Also used by the isolated embedded PostgreSQL qualification harness. */
    static void verify(DataSource db, Path warehouse) throws Exception {
        var coordinatorCatalog = catalog(warehouse, "date-coordinator");
        var workerCatalog = catalog(warehouse, "date-worker");
        try {
            ((SupportsNamespaces) coordinatorCatalog).createNamespace(Namespace.of("db"));
            var table = coordinatorCatalog.createTable(TABLE, SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).month("event_date").build(), Map.of("format-version", "2"));
            write(table, "2024-01-31", "outside-before");
            write(table, "2024-02-01", "inside-feb-first");
            write(table, "2024-02-29", "inside-feb-leap");
            write(table, "2024-03-01", "inside-mar-first");
            write(table, "2024-03-31", "inside-mar-last");
            write(table, "2024-04-01", "outside-after");
            write(table, null, "outside-null");
            long before = table.currentSnapshot().snapshotId();

            var authority = new AtomicInteger();
            maintenance(coordinatorCatalog).setOrder(List.of("payload"), ClusteringMode.LINEAR,
                    authority::incrementAndGet);
            var coordinator = maintenance(coordinatorCatalog);
            var worker = maintenance(workerCatalog);
            String token = coordinator.partitionRevision(terms(RANGE));
            assertThat(token).startsWith("p3:");
            assertThat(worker.partitionRevision(terms(RANGE))).isEqualTo(token);
            assertThat(coordinator.partitionRevision(terms(
                    "DATE '2024-04-01' > event_date AND DATE '2024-02-01' <= event_date"))).isEqualTo(token);
            assertThatThrownBy(() -> coordinator.partitionRevision(terms(
                    "event_date >= DATE '2024-02-02' AND event_date < DATE '2024-04-01'")))
                    .hasMessageContaining("exactly aligned");
            assertThatThrownBy(() -> coordinator.partitionRevision(terms(
                    "event_date BETWEEN DATE '2024-02-01' AND DATE '2024-03-31'")))
                    .hasMessageContaining("exactly aligned");

            var outside = paths(table, "outside");
            assertThat(outside).hasSize(3);
            var record = control(table);
            var store = new JdbcTableControlMaintenanceStore(db);
            var run = TableMaintenanceRun.running(record, MaintenanceOperation.RECLUSTER, "MANUAL",
                    Long.toString(before), SESSION.getUser(), Instant.now(), Map.of(REVISION, token));
            store.createRun(run);
            var restartedStore = new JdbcTableControlMaintenanceStore(db);
            var recovered = restartedStore.listRuns(record.tableId(), 10).get(0);
            assertThat(recovered.details()).containsEntry(REVISION, token);

            assertThatThrownBy(() -> coordinator.rewrite(run.runId(), recovered.details().get(REVISION),
                    (revision, guard) -> {
                        var attempt = UUID.randomUUID();
                        var outsideToken = worker.partitionRevision(terms(
                                "event_date >= DATE '2024-01-01' AND event_date < DATE '2024-02-01'"));
                        return new ClusteringMaintenance.StagedRewrite(attempt,
                                worker.stage(outsideToken, attempt, guard));
                    }, authority::incrementAndGet)).hasMessageContaining("partition row count");
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before);

            long selected = coordinator.rewrite(run.runId(), recovered.details().get(REVISION),
                    (revision, guard) -> {
                        var attempt = UUID.randomUUID();
                        var files = worker.stage(revision, attempt, guard);
                        assertThat(files).hasSize(2);
                        return new ClusteringMaintenance.StagedRewrite(attempt, files);
                    }, authority::incrementAndGet).orElseThrow();
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(selected);
            assertThat(paths(table, "outside")).containsExactlyInAnyOrderElementsOf(outside);
            assertThat(paths(table, "inside")).isEmpty();
            assertThat(paths(table, "recluster-")).hasSize(2);
            assertThat(readRows(table, before)).containsExactlyInAnyOrderElementsOf(readRows(table, selected));
            assertThat(readRows(table, selected)).hasSize(7);

            var fresh = maintenance(coordinatorCatalog);
            var confirmation = fresh.reconcile(run.runId(), recovered.details().get(REVISION),
                    authority::incrementAndGet);
            assertThat(confirmation.snapshot()).hasValue(selected);
            assertThat(confirmation.aborted()).isFalse();
            restartedStore.applyTerminalTransition(new MaintenanceRunTransition(recovered, recovered.finished(MaintenanceRunState.SUCCEEDED, Long.toString(selected),
                    Map.of("published", "true"), Instant.now())));
            assertThat(new JdbcTableControlMaintenanceStore(db).listRuns(record.tableId(), 10).get(0).state())
                    .isEqualTo(MaintenanceRunState.SUCCEEDED);

            var empty = fresh.partitionRevision(terms(
                    "event_date >= DATE '2026-01-01' AND event_date < DATE '2026-02-01'"));
            assertThat(fresh.rewrite(UUID.randomUUID(), empty, (revision, guard) -> {
                var attempt = UUID.randomUUID();
                var files = maintenance(workerCatalog).stage(revision, attempt, guard);
                assertThat(files).isEmpty();
                return new ClusteringMaintenance.StagedRewrite(attempt, files);
            }, authority::incrementAndGet)).isEmpty();
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(selected);

            var unpublished = TableMaintenanceRun.running(record, MaintenanceOperation.RECLUSTER, "MANUAL",
                    Long.toString(selected), SESSION.getUser(), Instant.now(),
                    Map.of(REVISION, fresh.partitionRevision(terms(RANGE))));
            restartedStore.createRun(unpublished);
            var loaded = new JdbcTableControlMaintenanceStore(db).listRuns(record.tableId(), 10).get(0);
            assertThat(maintenance(coordinatorCatalog).reconcile(loaded.runId(), loaded.details().get(REVISION),
                    authority::incrementAndGet).aborted()).isTrue();
            assertThatThrownBy(() -> maintenance(workerCatalog).stage(loaded.details().get(REVISION),
                    UUID.randomUUID(), authority::incrementAndGet)).hasMessageContaining("metadata changed");
            assertThat(authority.get()).isPositive();
        } finally {
            if (workerCatalog instanceof AutoCloseable closeable) closeable.close();
            if (coordinatorCatalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    @Test
    void timezoneFreeTimestampMonthRangePublicationAndRecovery() throws Exception {
        verifyTimestamp(MigratedPostgres.create(), warehouse);
    }

    /** Actual p4 timestamp qualification on the existing storage and journal lifecycle. */
    static void verifyTimestamp(DataSource db, Path warehouse) throws Exception {
        var coordinatorCatalog = catalog(warehouse, "timestamp-coordinator");
        var workerCatalog = catalog(warehouse, "timestamp-worker");
        try {
            ((SupportsNamespaces) coordinatorCatalog).createNamespace(Namespace.of("db"));
            var schema = new Schema(Types.NestedField.optional(1, "event_date", Types.TimestampType.withoutZone()),
                    Types.NestedField.optional(2, "payload", Types.StringType.get()));
            var table = coordinatorCatalog.createTable(TABLE, schema,
                    PartitionSpec.builderFor(schema).month("event_date").build(), Map.of("format-version", "2"));
            writeTimestamp(table, "2024-01-31T23:59:59.999999", "outside-before");
            writeTimestamp(table, "2024-02-01T00:00:00", "inside-feb-first");
            writeTimestamp(table, "2024-02-29T23:59:59.999999", "inside-feb-last");
            writeTimestamp(table, "2024-03-01T00:00:00", "inside-mar-first");
            writeTimestamp(table, "2024-03-31T23:59:59.999999", "inside-mar-last");
            writeTimestamp(table, "2024-04-01T00:00:00", "outside-after");
            writeTimestamp(table, null, "outside-null");
            long before = table.currentSnapshot().snapshotId();
            var authority = new AtomicInteger();
            maintenance(coordinatorCatalog).setOrder(List.of("payload"), ClusteringMode.LINEAR,
                    authority::incrementAndGet);
            var coordinator = maintenance(coordinatorCatalog);
            var worker = maintenance(workerCatalog);
            String predicate = "event_date >= TIMESTAMP '2024-02-01 00:00:00' "
                    + "AND event_date < TIMESTAMP '2024-04-01 00:00:00'";
            String token = coordinator.partitionRevision(terms(predicate));
            assertThat(token).startsWith("p4:");
            assertThat(worker.partitionRevision(terms(predicate))).isEqualTo(token);
            assertThat(coordinator.partitionRevision(terms(
                    "TIMESTAMP '2024-04-01 00:00:00' > event_date "
                            + "AND TIMESTAMP '2024-02-01 00:00:00' <= event_date"))).isEqualTo(token);
            assertThatThrownBy(() -> coordinator.partitionRevision(terms(
                    "event_date >= TIMESTAMP '2024-02-01 00:00:00.000001' "
                            + "AND event_date < TIMESTAMP '2024-04-01 00:00:00'")))
                    .hasMessageContaining("exactly aligned");
            assertThatThrownBy(() -> terms("event_date >= TIMESTAMP WITH TIME ZONE '2024-02-01T00:00:00+00:00'"))
                    .isInstanceOf(IllegalArgumentException.class);
            var outside = paths(table, "outside");
            var record = control(table);
            var store = new JdbcTableControlMaintenanceStore(db);
            var run = TableMaintenanceRun.running(record, MaintenanceOperation.RECLUSTER, "MANUAL",
                    Long.toString(before), SESSION.getUser(), Instant.now(), Map.of(REVISION, token));
            store.createRun(run);
            var restartedStore = new JdbcTableControlMaintenanceStore(db);
            var recovered = restartedStore.listRuns(record.tableId(), 10).get(0);
            assertThat(recovered.details()).containsEntry(REVISION, token);
            assertThatThrownBy(() -> coordinator.rewrite(run.runId(), recovered.details().get(REVISION),
                    (revision, guard) -> {
                        var attempt = UUID.randomUUID();
                        var wrong = worker.partitionRevision(terms("event_date >= TIMESTAMP '2024-01-01 00:00:00' "
                                + "AND event_date < TIMESTAMP '2024-02-01 00:00:00'"));
                        return new ClusteringMaintenance.StagedRewrite(attempt, worker.stage(wrong, attempt, guard));
                    }, authority::incrementAndGet)).hasMessageContaining("partition row count");
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before);
            long selected = coordinator.rewrite(run.runId(), recovered.details().get(REVISION),
                    (revision, guard) -> {
                        var attempt = UUID.randomUUID();
                        var files = worker.stage(revision, attempt, guard);
                        assertThat(files).hasSize(2);
                        return new ClusteringMaintenance.StagedRewrite(attempt, files);
                    }, authority::incrementAndGet).orElseThrow();
            table.refresh();
            assertThat(paths(table, "outside")).containsExactlyInAnyOrderElementsOf(outside);
            assertThat(paths(table, "inside")).isEmpty();
            assertThat(paths(table, "recluster-")).hasSize(2);
            assertThat(readRows(table, before)).containsExactlyInAnyOrderElementsOf(readRows(table, selected));
            assertThat(readRows(table, selected)).contains(java.util.Arrays.asList(
                    java.time.LocalDateTime.parse("2024-03-31T23:59:59.999999"), "inside-mar-last"));
            var fresh = maintenance(coordinatorCatalog);
            assertThat(fresh.reconcile(run.runId(), recovered.details().get(REVISION),
                    authority::incrementAndGet).snapshot()).hasValue(selected);
            restartedStore.applyTerminalTransition(new MaintenanceRunTransition(recovered, recovered.finished(MaintenanceRunState.SUCCEEDED, Long.toString(selected),
                    Map.of("published", "true"), Instant.now())));
            assertThat(new JdbcTableControlMaintenanceStore(db).listRuns(record.tableId(), 10).get(0).state())
                    .isEqualTo(MaintenanceRunState.SUCCEEDED);
            var unpublished = TableMaintenanceRun.running(record, MaintenanceOperation.RECLUSTER, "MANUAL",
                    Long.toString(selected), SESSION.getUser(), Instant.now(),
                    Map.of(REVISION, fresh.partitionRevision(terms(predicate))));
            restartedStore.createRun(unpublished);
            var loaded = new JdbcTableControlMaintenanceStore(db).listRuns(record.tableId(), 10).get(0);
            assertThat(maintenance(coordinatorCatalog).reconcile(loaded.runId(), loaded.details().get(REVISION),
                    authority::incrementAndGet).aborted()).isTrue();
            assertThatThrownBy(() -> maintenance(workerCatalog).stage(loaded.details().get(REVISION),
                    UUID.randomUUID(), authority::incrementAndGet)).hasMessageContaining("metadata changed");
            assertThat(authority.get()).isPositive();
        } finally {
            if (workerCatalog instanceof AutoCloseable closeable) closeable.close();
            if (coordinatorCatalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    private static void writeTimestamp(Table table, String text, String payload) throws IOException {
        var timestamp = text == null ? null : java.time.LocalDateTime.parse(text);
        var partition = new PartitionData(table.spec().partitionType());
        partition.set(0, timestamp == null ? null : Transforms.<Long>month().bind(Types.TimestampType.withoutZone())
                .apply(org.apache.iceberg.util.DateTimeUtil.microsFromTimestamp(timestamp)));
        var row = GenericRecord.create(table.schema());
        row.setField("event_date", timestamp);
        row.setField("payload", payload);
        var output = table.io().newOutputFile(table.location() + "/data/" + payload + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<ClusteringMaintenance.PartitionTerm> terms(String predicate) {
        var statement = (ReclusterTableStatement) new AntlrSqlParser().parse(
                "RECLUSTER TABLE db.events WHERE " + predicate);
        return ReclusterPartitionTerms.from(statement.whereCondition().orElseThrow());
    }

    private static Catalog catalog(Path warehouse, String name) {
        return CatalogUtil.buildIcebergCatalog(name, Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
    }

    private static ClusteringMaintenance maintenance(Catalog catalog) {
        var metadata = new IcebergMetadata(catalog, "lake");
        var table = metadata.getPhysicalTableHandle(SESSION, new SchemaTableName("db", "events"));
        return metadata.clusteringMaintenance(SESSION, table).orElseThrow();
    }

    private static TableControlRecord control(Table table) {
        var metadata = ((HasTableOperations) table).operations().current();
        var now = Instant.now();
        return TableControlRecord.builder().tableId(UUID.randomUUID()).name("lake", "db", "events")
                .format("ICEBERG").formatTableUuid(metadata.uuid()).formatLocation(metadata.location())
                .ownershipMode(OwnershipMode.MANAGED).state(TableControlState.ACTIVE)
                .provenance(TableControlProvenance.CREATED).metadataRevision(1).createdAt(now).updatedAt(now).build();
    }

    private static void write(Table table, String day, String payload) throws IOException {
        var date = day == null ? null : LocalDate.parse(day);
        var partition = new PartitionData(table.spec().partitionType());
        partition.set(0, date == null ? null : Transforms.<Integer>month().bind(Types.DateType.get())
                .apply(Math.toIntExact(date.toEpochDay())));
        var row = GenericRecord.create(table.schema());
        row.setField("event_date", date);
        row.setField("payload", payload);
        var output = table.io().newOutputFile(table.location() + "/data/" + payload + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<String> paths(Table table, String prefix) throws IOException {
        table.refresh();
        var paths = new ArrayList<String>();
        try (var tasks = table.newScan().planFiles()) {
            for (var task : tasks) {
                var path = task.file().path().toString();
                if (path.contains("/" + prefix)) paths.add(path);
            }
        }
        return paths;
    }

    private static List<List<Object>> readRows(Table table, long snapshot) throws IOException {
        var rows = new ArrayList<List<Object>>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) {
                try (CloseableIterable<Record> reader = Parquet.read(table.io().newInputFile(task.file().path().toString()))
                        .project(table.schema()).createReaderFunc(fs -> GenericParquetReaders.buildReader(table.schema(), fs))
                        .build()) {
                    reader.forEach(row -> rows.add(java.util.Arrays.asList(
                            row.getField("event_date"), row.getField("payload"))));
                }
            }
        }
        return rows;
    }
}
