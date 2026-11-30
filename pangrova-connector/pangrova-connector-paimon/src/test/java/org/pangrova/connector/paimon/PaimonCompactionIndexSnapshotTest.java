package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonCompactionIndexSnapshotTest {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(strings = {"none", "input", "lookup", "full-compaction"})
    void compactionDoesNotTurnPhysicalRewriteIntoLogicalChange(String mode) throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        var id = Identifier.create("db", "events");
        var temp = directory.resolve("writer-spill").toString();
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("category", DataTypes.STRING()).column("amount", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("changelog-producer", mode).build(), false);
            var table = catalog.getTable(id);
            var metadata = new PaimonSnapshotAwareMetadata(table);
            var a = GenericRow.of(17, BinaryString.fromString("x"), 4);
            var b = GenericRow.of(23, BinaryString.fromString("x"), 8);
            write(table, temp, a, b);
            String initial = metadata.currentSnapshotId().orElseThrow();
            assertThat(rows(table, initial)).isEqualTo(Map.of(17, "x:4", 23, "x:8"));
            write(table, temp, GenericRow.ofKind(RowKind.UPDATE_AFTER, 17, BinaryString.fromString("y"), 5));
            String updated = metadata.currentSnapshotId().orElseThrow();
            assertThat(rows(table, updated)).isEqualTo(Map.of(17, "y:5", 23, "x:8"));
            verifyAdvance(metadata, initial, updated);
            write(table, temp, GenericRow.ofKind(RowKind.DELETE, 23, BinaryString.fromString("x"), 8));
            String deleted = metadata.currentSnapshotId().orElseThrow();
            assertThat(rows(table, deleted)).isEqualTo(Map.of(17, "y:5"));
            verifyAdvance(metadata, updated, deleted);
            new PaimonProcedureExecutor(catalog, temp).execute("compact", Map.of("arg0", "db.events"));
            String compacted = metadata.currentSnapshotId().orElseThrow();
            assertThat(rows(table, compacted)).isEqualTo(Map.of(17, "y:5"));
            if (!deleted.equals(compacted)) verifyAdvance(metadata, deleted, compacted);
            write(table, temp, b);
            String reinserted = metadata.currentSnapshotId().orElseThrow();
            assertThat(rows(table, reinserted)).isEqualTo(Map.of(17, "y:5", 23, "x:8"));
            verifyAdvance(metadata, compacted, reinserted);
            var reopened = new PaimonSnapshotAwareMetadata(catalog.getTable(id));
            verifyAdvance(reopened, initial, reinserted);
            assertThat(rows(table, initial)).isEqualTo(Map.of(17, "x:4", 23, "x:8"));
            assertThat(reopened.observeAdvance(reinserted, initial).relation()).isEqualTo(SnapshotRelation.RIGHT_ANCESTOR);
            assertThat(reopened.observeAdvance(reinserted, reinserted).relation()).isEqualTo(SnapshotRelation.SAME);
            assertThatThrownBy(() -> reopened.observeAdvance("100000", reinserted))
                    .isInstanceOf(SnapshotExpiredException.class);
        }
    }

    private static void verifyAdvance(PaimonSnapshotAwareMetadata metadata, String from, String to) {
        var base = new HashMap<String, SnapshotDataFile>();
        metadata.listFilesAtSnapshot(from).forEach(file -> base.put(file.path(), file));
        var advance = metadata.observeAdvance(from, to);
        assertThat(advance.relation()).isEqualTo(SnapshotRelation.LEFT_ANCESTOR);
        advance.delta().removed().forEach(base::remove);
        advance.delta().added().forEach(file -> base.put(file.path(), file));
        assertThat(base.values()).containsExactlyInAnyOrderElementsOf(metadata.listFilesAtSnapshot(to));
        assertThat(advance.targetFiles()).containsExactlyInAnyOrderElementsOf(base.values());
    }

    private static void write(Table table, String tempDir, GenericRow... rows) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var io = new IOManagerImpl(tempDir);
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(io);
            for (var row : rows) writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    private static Map<Integer, String> rows(Table table, String snapshot) throws Exception {
        var builder = table.copy(Map.of("scan.snapshot-id", snapshot)).newReadBuilder();
        var result = new HashMap<Integer, String>();
        try (var it = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (it.hasNext()) {
                var row = it.next();
                assertThat(result.put(row.getInt(0), row.getString(1) + ":" + row.getInt(2))).isNull();
            }
        }
        return result;
    }
}
