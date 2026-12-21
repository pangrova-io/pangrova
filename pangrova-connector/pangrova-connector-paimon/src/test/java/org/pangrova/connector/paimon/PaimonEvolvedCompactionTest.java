package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;

import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonEvolvedCompactionTest {
    private static final Identifier ID = Identifier.create("db", "changes");
    private static final SchemaTableName TABLE = new SchemaTableName("db", "changes");
    @TempDir Path temp;

    @Test
    void fullCompactionReconcilesEvolutionRetractionsAndVisibleStatistics() throws Exception {
        var warehouse = new org.apache.paimon.fs.Path(temp.resolve("data").toString());
        ConnectorMaintenanceRun run;
        long previous;
        long current;
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), warehouse)) {
            catalog.createDatabase("db", false);
            catalog.createTable(ID, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.BIGINT()).primaryKey("id")
                    .option("bucket", "1").option("file.format", "parquet")
                    .option("changelog-producer", "full-compaction").build(), false);
            var metadata = new PaimonMetadata(catalog, "evolution", new PaimonSplitRegistry());
            append(catalog, GenericRow.of(1L, 10L), GenericRow.of(2L, 20L));
            append(catalog, GenericRow.of(3L, 30L));
            compact(metadata, run(catalog));
            previous = reload(catalog).latestSnapshot().orElseThrow().id();
            catalog.alterTable(ID, SchemaChange.addColumn("score", DataTypes.BIGINT()), false);
            append(catalog, GenericRow.of(1L, 11L, 101L), GenericRow.ofKind(RowKind.DELETE, 2L, 20L, null));
            append(catalog, GenericRow.of(4L, 40L, 104L));
            assertThat(reload(catalog).latestSnapshot().orElseThrow().totalRecordCount()).isEqualTo(6);
            verifyRows(reload(catalog));
            var before = statistics(metadata);
            run = run(catalog);
            current = compact(metadata, run);
            var snapshot = reload(catalog).latestSnapshot().orElseThrow();
            assertThat(snapshot.id()).isEqualTo(current);
            assertThat(snapshot.schemaId()).isOne();
            assertThat(snapshot.changelogRecordCount()).isEqualTo(4);
            verifyRows(reload(catalog));
            var after = statistics(metadata);
            assertThat(before.rowCount()).isEqualTo(-1);
            assertThat(before.dataSize()).isPositive();
            assertThat(after.rowCount()).isEqualTo(3);
            assertThat(after.dataSize()).isPositive();
        }
        try (var reopened = new FileSystemCatalog(new LocalFileIO(), warehouse)) {
            var metadata = new PaimonMetadata(reopened, "evolution", new PaimonSplitRegistry());
            assertThat(compact(metadata, run)).isEqualTo(current);
            assertThat(reload(reopened).latestSnapshot().orElseThrow().id()).isEqualTo(current);
            var session = new Owner();
            var handle = metadata.getTableHandle(session, TABLE);
            var schemas = metadata.getSystemTable(session, handle, "schemas").orElseThrow();
            assertThat(schemas.rows()).extracting(row -> row.getLong("schema_id")).containsExactlyInAnyOrder(0L, 1L);
            reopened.alterTable(ID, java.util.List.of(
                    SchemaChange.setOption("incremental-between", previous + "," + current),
                    SchemaChange.setOption(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE.key(), "changelog")), false);
        }
        try (var observed = new FileSystemCatalog(new LocalFileIO(), warehouse)) {
            var metadata = new PaimonMetadata(observed, "evolution", new PaimonSplitRegistry());
            var session = new Owner();
            var audit = metadata.getSystemTable(session, metadata.getTableHandle(session, TABLE), "audit_log")
                    .orElseThrow();
            var changes = audit.rows().stream().map(row -> new Change(row.getString("row_kind"),
                    row.getString("id"), row.getString("value"), row.getString("score"))).toList();
            assertThat(changes).containsExactlyInAnyOrder(
                    new Change("UPDATE_BEFORE", "1", "10", null),
                    new Change("UPDATE_AFTER", "1", "11", "101"),
                    new Change("DELETE", "2", "20", null),
                    new Change("INSERT", "4", "40", "104"));
        }
    }

    private record Value(long id, long value, Long score) {}

    private static void verifyRows(FileStoreTable table) throws Exception {
        var values = new java.util.ArrayList<Value>();
        var builder = table.newReadBuilder();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                values.add(new Value(row.getLong(0), row.getLong(1), row.isNullAt(2) ? null : row.getLong(2)));
            }
        }
        assertThat(values).containsExactlyInAnyOrder(
                new Value(1, 11, 101L), new Value(3, 30, null), new Value(4, 40, 104L));
    }

    private record Change(String kind, String id, String value, String score) {}

    private static TableStatistics statistics(PaimonMetadata metadata) {
        var owner = new Owner();
        metadata.beginQuery(owner);
        try {
            return metadata.getTableStatistics(owner, metadata.getTableHandle(owner, TABLE));
        } finally {
            owner.closed = true;
            metadata.cleanupQuery(owner);
        }
    }

    private static ConnectorMaintenanceRun run(Catalog catalog) throws Exception {
        var table = reload(catalog);
        var version = PaimonReadBinder.version(table, table.latestSnapshot().orElseThrow()).token();
        return new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1, version);
    }

    private static long compact(PaimonMetadata metadata, ConnectorMaintenanceRun run) {
        var result = metadata.executeCompaction(new Owner(), Map.of("arg0", "db.changes"), run);
        assertThat(result).hasSize(1);
        return result.get(0).getLong("committed_snapshot_id");
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(ID);
        return (FileStoreTable) catalog.getTable(ID);
    }

    private void append(Catalog catalog, GenericRow... rows) throws Exception {
        var builder = reload(catalog).newBatchWriteBuilder();
        try (var io = new IOManagerImpl(temp.resolve("spill").toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(io);
            for (var row : rows) writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    private static final class Owner implements ConnectorSession, ConnectorQueryAuthority {
        private final String id = UUID.randomUUID().toString();
        private final java.util.concurrent.atomic.AtomicInteger operations =
                new java.util.concurrent.atomic.AtomicInteger();
        private volatile boolean closed;

        @Override public String queryId() { return id; }
        @Override public boolean isClosed() { return closed; }
        @Override public void requireDrained() {
            assertThat(closed).isTrue();
            assertThat(operations).hasValue(0);
        }
        @Override public ConnectorQueryOperation enterOperation() {
            assertThat(closed).isFalse();
            operations.incrementAndGet();
            return () -> assertThat(operations.decrementAndGet()).isNotNegative();
        }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("evolution"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
    }
}
