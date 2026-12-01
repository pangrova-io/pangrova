package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual official JDBC metadata CAS, retained refs and no physical reclamation. */
class IcebergSnapshotExpirationJdbcIntegrationTest extends ContainerTestBase {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    @TempDir Path warehouse;

    @Test
    void retainedRefAndExactNoopNeverReportPhysicalDeletion() throws Exception {
        var postgres = IcebergJdbcTestDatabase.instance();
        verify(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), warehouse);
    }

    @Test
    void independentCatalogsCanNeverRebaseAnAcceptedExpiration() throws Exception {
        var postgres = IcebergJdbcTestDatabase.instance();
        verifyConcurrent(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword(), warehouse);
    }

    static void verify(String uri, String user, String password, Path warehouse) throws Exception {
        try (var fixture = new Fixture(uri, user, password, warehouse);
             var catalog = fixture.open(); var peer = fixture.open()) {
            catalog.createNamespace(Namespace.of("data"));
            var id = TableIdentifier.of("data", "history");
            var table = catalog.createTable(id, SCHEMA);
            append(table, 11);
            long held = table.currentSnapshot().snapshotId();
            table.manageSnapshots().createTag("retained", held).setMaxRefAgeMs("retained", Long.MAX_VALUE).commit();
            String oldFile = append(table, 22);
            table.newDelete().deleteFile(oldFile).commit();
            append(table, 33);
            table.refresh();
            long current = table.currentSnapshot().snapshotId();
            var existing = existingFiles(Path.of(table.location()));
            long cutoff = System.currentTimeMillis() + 60_000;
            var evictions = new AtomicInteger();
            var procedures = new IcebergMaintenanceProcedures(catalog, (paths, reason) -> evictions.incrementAndGet());
            var arguments = Map.of("arg0", "data.history", "arg1", "1", "arg2", String.valueOf(cutoff));
            String original = pointer(table);
            var preview = procedures.execute("expire_snapshots", Map.of("arg0", "data.history", "arg1", "1",
                    "arg2", String.valueOf(cutoff), "arg3", "true")).get(0);
            assertThat(preview.getLong("expired_snapshots")).isEqualTo(2L);
            assertThat(preview.getLong("deleted_file_count")).isZero();
            assertThat(pointer(peer.loadTable(id))).isEqualTo(original);
            assertThat(existingFiles(Path.of(table.location()))).containsExactlyElementsOf(existing);

            var published = procedures.execute("expire_snapshots", arguments).get(0);
            assertThat(published.getLong("expired_snapshots")).isEqualTo(2L);
            assertThat(published.getLong("deleted_file_count")).isZero();
            assertThat(published.getString("cleanup_mode")).isEqualTo("METADATA_ONLY");
            var observed = peer.loadTable(id);
            assertThat(snapshots(observed)).containsExactlyInAnyOrder(held, current);
            assertThat(observed.refs().get("retained").snapshotId()).isEqualTo(held);
            assertThat(observed.io().newInputFile(oldFile).exists()).isTrue();
            assertThat(existingFiles(Path.of(table.location()))).containsAll(existing);
            try (var rows = IcebergGenerics.read(observed).build()) {
                assertThat(rows).extracting(row -> (Long) row.getField("id")).containsExactlyInAnyOrder(11L, 33L);
            }
            try (var rows = IcebergGenerics.read(observed).useSnapshot(held).build()) {
                assertThat(rows).extracting(row -> (Long) row.getField("id")).containsExactly(11L);
            }
            assertThat(evictions.get()).isZero();
            String beforeNoOp = pointer(peer.loadTable(id));
            var noOp = procedures.execute("expire_snapshots", arguments).get(0);
            assertThat(noOp.getLong("expired_snapshots")).isZero();
            assertThat(noOp.getLong("deleted_file_count")).isZero();
            assertThat(pointer(peer.loadTable(id))).isEqualTo(beforeNoOp);
            assertThat(evictions.get()).isZero();

            // Official table commits have an independent metadata deletion option.
            observed.updateProperties().set(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true").commit();
            String beforeReject = pointer(peer.loadTable(id));
            var filesBeforeReject = existingFiles(Path.of(table.location()));
            assertThatThrownBy(() -> procedures.execute("expire_snapshots", arguments))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("metadata deletion after commit");
            assertThat(pointer(peer.loadTable(id))).isEqualTo(beforeReject);
            assertThat(existingFiles(Path.of(table.location()))).containsExactlyElementsOf(filesBeforeReject);
            var gcDisabled = peer.loadTable(id);
            gcDisabled.updateProperties().set(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "false")
                    .set(TableProperties.GC_ENABLED, "false").commit();
            String gcDisabledPointer = pointer(gcDisabled);
            assertThatThrownBy(() -> procedures.execute("expire_snapshots", Map.of("arg0", "data.history",
                    "arg1", "1", "arg2", String.valueOf(cutoff), "arg3", "true")))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("GC is disabled");
            assertThat(pointer(peer.loadTable(id))).isEqualTo(gcDisabledPointer);
        }
    }

    static void verifyConcurrent(String uri, String user, String password, Path warehouse) throws Exception {
        try (var fixture = new Fixture(uri, user, password, warehouse);
             var catalog = fixture.open(); var peer = fixture.open()) {
            catalog.createNamespace(Namespace.of("data"));
            var id = TableIdentifier.of("data", "concurrent");
            var table = catalog.createTable(id, SCHEMA);
            append(table, 1);
            append(table, 2);
            append(table, 3);
            var originalSnapshots = snapshots(table);
            var originalFiles = existingFiles(Path.of(table.location()));
            long cutoff = System.currentTimeMillis() + 60_000;
            var before = IcebergSnapshotExpiration.prepare(catalog, table, 1, cutoff);
            var changed = peer.loadTable(id);
            changed.updateSpec().addField("id").commit();
            String peerPointer = pointer(changed);
            assertThatThrownBy(before::commit).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("metadata changed during exact maintenance");
            assertThat(pointer(peer.loadTable(id))).isEqualTo(peerPointer);
            assertThat(snapshots(peer.loadTable(id))).containsExactlyElementsOf(originalSnapshots);
            assertThat(existingFiles(Path.of(table.location()))).containsAll(originalFiles);

            // Both plans freeze the same current base. Only one independent catalog can publish it.
            var left = IcebergSnapshotExpiration.prepare(catalog, catalog.loadTable(id), 1, cutoff);
            var right = IcebergSnapshotExpiration.prepare(peer, peer.loadTable(id), 1, cutoff);
            var start = new CyclicBarrier(2);
            var executor = Executors.newFixedThreadPool(2);
            try {
                var first = executor.submit(() -> commitAfter(start, left));
                var second = executor.submit(() -> commitAfter(start, right));
                assertThat(List.of(first.get(30, TimeUnit.SECONDS), second.get(30, TimeUnit.SECONDS)))
                        .containsExactlyInAnyOrder(2, -1);
            } finally {
                executor.shutdownNow();
                assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
            }
            assertThat(snapshots(peer.loadTable(id))).containsExactly(originalSnapshots.get(2));
            assertThat(existingFiles(Path.of(table.location()))).containsAll(originalFiles);
        }
    }

    private static int commitAfter(CyclicBarrier start, IcebergSnapshotExpiration.Prepared operation) throws Exception {
        start.await(10, TimeUnit.SECONDS);
        try {
            return operation.commit();
        } catch (IllegalStateException stale) {
            assertThat(stale).hasMessageContaining("metadata changed during exact maintenance");
            return -1;
        }
    }

    private static String pointer(Table table) {
        return ((HasTableOperations) table).operations().refresh().metadataFileLocation();
    }

    private static List<Long> snapshots(Table table) {
        var ids = new ArrayList<Long>();
        table.snapshots().forEach(snapshot -> ids.add(snapshot.snapshotId()));
        return List.copyOf(ids);
    }

    private static List<Path> existingFiles(Path root) throws IOException {
        try (var files = Files.walk(root)) {
            return files.filter(Files::isRegularFile).sorted().toList();
        }
    }

    private static String append(Table table, long value) throws IOException {
        String location = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
        var writer = Parquet.writeData(table.io().newOutputFile(location)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).withSpec(table.spec()).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", value);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
        table.refresh();
        return location;
    }

    private static final class Fixture implements AutoCloseable {
        private final String uri;
        private final String user;
        private final String password;
        private final String schema;
        private final Path warehouse;

        private Fixture(String uri, String user, String password, Path warehouse) throws Exception {
            this.uri = uri;
            this.user = user;
            this.password = password;
            this.warehouse = warehouse;
            this.schema = "expiry_" + UUID.randomUUID().toString().replace("-", "");
            try (var connection = DriverManager.getConnection(uri, user, password);
                 var statement = connection.createStatement()) {
                statement.execute("CREATE SCHEMA " + schema);
            }
        }

        private JdbcCatalog open() {
            var config = new Configuration();
            config.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
            config.setBoolean("fs.file.impl.disable.cache", true);
            String scoped = uri + (uri.contains("?") ? "&" : "?") + "currentSchema=" + schema;
            return IcebergJdbcCatalogScope.open("expiration", Map.of("type", "jdbc", "uri", scoped,
                    "jdbc.user", user, "jdbc.password", password, "warehouse", warehouse.toString(),
                    "jdbc.schema-version", "V1"), config, null);
        }

        @Override public void close() throws Exception {
            try (var connection = DriverManager.getConnection(uri, user, password);
                 var statement = connection.createStatement()) {
                statement.execute("DROP SCHEMA " + schema + " CASCADE");
            }
        }
    }
}
