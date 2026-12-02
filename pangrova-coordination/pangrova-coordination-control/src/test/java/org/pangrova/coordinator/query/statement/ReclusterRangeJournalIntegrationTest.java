package org.pangrova.coordinator.query.statement;

import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionKey;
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
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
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
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual SQL terms, independently opened Iceberg SDK catalog handles and PostgreSQL run recovery. */
@Tag("integration")
class ReclusterRangeJournalIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    private static final String REVISION = "clustering_revision";
    private static final TableIdentifier ORDERS = TableIdentifier.of("db", "orders");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "range-user"; }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "range-tenant"); }
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
    };

    @Test
    void rangePublicationAndRecoveryAcrossCatalogAndJournalRestart() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    /** Also invoked by the isolated embedded PostgreSQL qualification harness. */
    static void verify(DataSource db, Path warehouse) throws Exception {
        var coordinatorCatalog = catalog(warehouse, "range-coordinator");
        var workerCatalog = catalog(warehouse, "range-worker");
        try {
            ((SupportsNamespaces) coordinatorCatalog).createNamespace(Namespace.of("db"));
            var table = coordinatorCatalog.createTable(ORDERS, SCHEMA,
                    PartitionSpec.builderFor(SCHEMA).identity("id").build(), Map.of("format-version", "2"));
            write(table, -1L, "outside-low");
            write(table, 0L, "zero-b");
            write(table, 0L, "zero-a");
            write(table, 5L, "five-b");
            write(table, 5L, "five-a");
            write(table, 10L, "outside-high");
            write(table, null, "outside-null");
            long before = table.currentSnapshot().snapshotId();

            var authority = new AtomicInteger();
            maintenance(coordinatorCatalog).setOrder(List.of("name"), ClusteringMode.LINEAR, authority::incrementAndGet);
            var coordinator = maintenance(coordinatorCatalog);
            var worker = maintenance(workerCatalog);
            var token = coordinator.partitionRevision(terms("id >= 0 AND id < 10"));
            assertThat(token).startsWith("p2:");
            assertThat(token).isEqualTo(coordinator.partitionRevision(terms("10 > id AND 0 <= id")));
            assertThat(coordinator.partitionRevision(terms("id BETWEEN 0 AND 5")))
                    .isEqualTo(coordinator.partitionRevision(terms("id <= 5 AND id >= 0")));
            assertThat(coordinator.partitionRevision(terms("id = 5")))
                    .isEqualTo(legacyEquality(coordinator.revision(), 1, "5"));
            assertThat(worker.partitionRevision(terms("id >= 0 AND id < 10"))).isEqualTo(token);
            assertThatThrownBy(() -> coordinator.partitionRevision(terms("name > 'a'")))
                    .hasMessageContaining("identity partition scope");
            assertThatThrownBy(() -> terms("id > 0 AND id >= 2")).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> terms("id > 0 OR id < 10")).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> coordinator.partitionRevision(terms("id > 1.2")))
                    .isInstanceOf(IllegalArgumentException.class);

            var outside = filePaths(table, Expressions.or(Expressions.lessThan("id", 0L),
                    Expressions.or(Expressions.greaterThanOrEqual("id", 10L), Expressions.isNull("id"))));
            var selectedBefore = filePaths(table, Expressions.and(Expressions.greaterThanOrEqual("id", 0L),
                    Expressions.lessThan("id", 10L)));
            assertThat(outside).hasSize(3);
            assertThat(selectedBefore).hasSize(4);
            var record = control(table);
            var store = new JdbcTableControlMaintenanceStore(db);
            var run = TableMaintenanceRun.running(record, MaintenanceOperation.RECLUSTER, "MANUAL",
                    Long.toString(before), SESSION.getUser(), Instant.now(), Map.of(REVISION, token));
            store.createRun(run);
            var restartedStore = new JdbcTableControlMaintenanceStore(db);
            var recovered = restartedStore.listRuns(record.tableId(), 10).get(0);
            assertThat(recovered.details()).containsEntry(REVISION, token);
            assertThat(recovered.state()).isEqualTo(MaintenanceRunState.RUNNING);

            // Receipts for an out-of-scope partition must not publish using the range revision.
            assertThatThrownBy(() -> coordinator.rewrite(run.runId(), recovered.details().get(REVISION),
                    (revision, guard) -> {
                        var attempt = UUID.randomUUID();
                        var files = worker.stage(worker.partitionRevision(terms("id = 10")), attempt, guard);
                        return new ClusteringMaintenance.StagedRewrite(attempt, files);
                    }, authority::incrementAndGet)).hasMessageContaining("partition row count");
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(before);

            var snapshot = coordinator.rewrite(run.runId(), recovered.details().get(REVISION), (revision, guard) -> {
                var attempt = UUID.randomUUID();
                var files = worker.stage(revision, attempt, guard);
                assertThat(files).hasSize(2);
                guard.run();
                return new ClusteringMaintenance.StagedRewrite(attempt, files);
            }, authority::incrementAndGet).orElseThrow();
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
            assertThat(filePaths(table, Expressions.or(Expressions.lessThan("id", 0L),
                    Expressions.or(Expressions.greaterThanOrEqual("id", 10L), Expressions.isNull("id")))))
                    .containsExactlyInAnyOrderElementsOf(outside);
            assertThat(filePaths(table, Expressions.and(Expressions.greaterThanOrEqual("id", 0L),
                    Expressions.lessThan("id", 10L)))).hasSize(2).doesNotContainAnyElementsOf(selectedBefore);
            assertThat(readRows(table, before)).containsExactlyInAnyOrderElementsOf(readRows(table, snapshot));
            assertThat(readRows(table, snapshot)).containsExactlyInAnyOrder(
                    "outside-low", "zero-b", "zero-a", "five-b", "five-a", "outside-high", "outside-null");

            // A fresh coordinator reconciles the committed run rather than replaying a rewrite.
            var fresh = maintenance(coordinatorCatalog);
            var confirmation = fresh.reconcile(run.runId(), recovered.details().get(REVISION),
                    authority::incrementAndGet);
            assertThat(confirmation.snapshot()).hasValue(snapshot);
            assertThat(confirmation.aborted()).isFalse();
            restartedStore.applyTerminalTransition(new MaintenanceRunTransition(recovered, recovered.finished(MaintenanceRunState.SUCCEEDED, Long.toString(snapshot),
                    Map.of("published", "true"), Instant.now())));
            assertThat(new JdbcTableControlMaintenanceStore(db).listRuns(record.tableId(), 10).get(0).state())
                    .isEqualTo(MaintenanceRunState.SUCCEEDED);

            // A range selecting no partitions is a confirmed no-op, not a whole-table rewrite.
            String empty = fresh.partitionRevision(terms("id > 1000"));
            var emptyRun = UUID.randomUUID();
            assertThat(fresh.rewrite(emptyRun, empty, (revision, guard) -> {
                var attempt = UUID.randomUUID();
                var currentWorker = maintenance(workerCatalog);
                var staged = currentWorker.stage(revision, attempt, guard);
                assertThat(staged).isEmpty();
                return new ClusteringMaintenance.StagedRewrite(attempt, staged);
            }, authority::incrementAndGet)).isEmpty();
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);

            // A live, uncommitted range is durably fenced through the existing exact catalog CAS.
            var unpublished = TableMaintenanceRun.running(record, MaintenanceOperation.RECLUSTER,
                    "MANUAL", Long.toString(snapshot), SESSION.getUser(), Instant.now(),
                    Map.of(REVISION, fresh.partitionRevision(terms("id >= 0"))));
            restartedStore.createRun(unpublished);
            var loaded = new JdbcTableControlMaintenanceStore(db).listRuns(record.tableId(), 10).get(0);
            var fence = maintenance(coordinatorCatalog).reconcile(loaded.runId(), loaded.details().get(REVISION),
                    authority::incrementAndGet);
            assertThat(fence.aborted()).isTrue();
            assertThat(fence.snapshot()).isEmpty();
            assertThatThrownBy(() -> maintenance(workerCatalog).stage(loaded.details().get(REVISION),
                    UUID.randomUUID(), authority::incrementAndGet)).hasMessageContaining("metadata changed");
            assertThat(maintenance(coordinatorCatalog).reconcile(loaded.runId(), loaded.details().get(REVISION),
                    authority::incrementAndGet).aborted()).isTrue();
            assertThat(authority).hasPositiveValue();
        } finally {
            if (workerCatalog instanceof AutoCloseable closeable) closeable.close();
            if (coordinatorCatalog instanceof AutoCloseable closeable) closeable.close();
        }
    }

    private static List<ClusteringMaintenance.PartitionTerm> terms(String predicate) {
        var statement = (ReclusterTableStatement) new AntlrSqlParser().parse("RECLUSTER TABLE db.orders WHERE " + predicate);
        return ReclusterPartitionTerms.from(statement.whereCondition().orElseThrow());
    }

    private static String legacyEquality(String revision, int fieldId, String json) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeUTF(revision);
            out.writeInt(1);
            out.writeInt(fieldId);
            out.writeUTF(json);
        }
        return "p1:" + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes.toByteArray());
    }

    private static Catalog catalog(Path warehouse, String name) {
        return CatalogUtil.buildIcebergCatalog(name, Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
    }

    private static ClusteringMaintenance maintenance(Catalog catalog) {
        var metadata = new IcebergMetadata(catalog, "lake");
        var table = metadata.getPhysicalTableHandle(SESSION, new SchemaTableName("db", "orders"));
        return metadata.clusteringMaintenance(SESSION, table).orElseThrow();
    }

    private static TableControlRecord control(Table table) {
        var metadata = ((HasTableOperations) table).operations().current();
        var now = Instant.now();
        return TableControlRecord.builder().tableId(UUID.randomUUID()).name("lake", "db", "orders")
                .format("ICEBERG").formatTableUuid(metadata.uuid()).formatLocation(metadata.location())
                .ownershipMode(OwnershipMode.MANAGED).state(TableControlState.ACTIVE)
                .provenance(TableControlProvenance.CREATED).metadataRevision(1).createdAt(now).updatedAt(now).build();
    }

    private static void write(Table table, Long id, String name) throws IOException {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("name", name);
        var partition = new PartitionKey(table.spec(), table.schema());
        partition.partition(row);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<String> filePaths(Table table, org.apache.iceberg.expressions.Expression scope) throws IOException {
        table.refresh();
        var paths = new ArrayList<String>();
        try (var tasks = table.newScan().filter(scope).planFiles()) {
            for (var task : tasks) paths.add(task.file().path().toString());
        }
        return paths;
    }

    private static List<String> readRows(Table table, long snapshot) throws IOException {
        var rows = new ArrayList<String>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) {
                try (CloseableIterable<Record> reader = Parquet.read(table.io().newInputFile(task.file().path().toString()))
                        .project(table.schema()).createReaderFunc(fs -> GenericParquetReaders.buildReader(table.schema(), fs))
                        .build()) {
                    reader.forEach(row -> rows.add((String) row.getField("name")));
                }
            }
        }
        return rows;
    }
}
