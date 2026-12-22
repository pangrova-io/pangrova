package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** The official MOW writer can produce two consecutive SDK snapshots in one commit call. */
class PaimonMowSnapshotSequenceSdkTest {
    @TempDir Path directory;
    private static final Identifier TABLE = Identifier.create("db", "mow_sequence");

    @Test
    void oneOfficialWriterCommitProducesAnAppendAndCompactSuccessor() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING()).primaryKey("id")
                    .option("bucket", "1").option("file.format", "parquet")
                    .option("deletion-vectors.enabled", "true")
                    .option("deletion-vectors.merge-on-read", "false").option("changelog-producer", "none")
                    .option("lookup-wait", "true").option("compaction.min.file-num", "2")
                    .option(org.apache.paimon.CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false")
                    .option("target-file-size", "16 kb").build(), false);
            Map<Integer, String> before = new HashMap<>();
            for (int id = 1; id <= 1000; id++) {
                before.put(id, "initial-" + id + "-" + UUID.nameUUIDFromBytes(
                        ("value-" + id).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            }
            String initialUser = "initial-" + UUID.randomUUID();
            var initial = table(catalog);
            try (var io = new IOManagerImpl(directory.resolve("initial-spill").toString());
                    var writer = initial.newWrite(initialUser); var commit = initial.newCommit(initialUser)) {
                writer.withIOManager(io);
                for (int id = 1; id <= 1000; id++) {
                    writer.write(row(RowKind.INSERT, id, before.get(id)), 0);
                }
                writer.compact(BinaryRow.EMPTY_ROW, 0, true);
                commit.commit(writer.prepareCommit());
            }
            initial = table(catalog);
            var parent = initial.latestSnapshot().orElseThrow();
            assertThat(read(initial, parent.id())).isEqualTo(before);
            var expected = new HashMap<>(before);
            expected.put(1, "updated");
            expected.remove(2);
            expected.put(1001, "inserted");
            String user = "same-transaction-" + UUID.randomUUID();
            List<CommitMessage> messages;
            try (var io = new IOManagerImpl(directory.resolve("mutation-spill").toString());
                    var writer = initial.newWrite(user); var commit = initial.newCommit(user)) {
                writer.withIOManager(io);
                writer.write(row(RowKind.UPDATE_AFTER, 1, "updated"), 0);
                writer.write(row(RowKind.DELETE, 2, before.get(2)), 0);
                writer.write(row(RowKind.INSERT, 1001, "inserted"), 0);
                // Official full-bucket lookup/compaction within the same SDK writer. No synthetic messages.
                writer.compact(BinaryRow.EMPTY_ROW, 0, true);
                messages = writer.prepareCommit();
                assertThat(messages).hasSize(1);
                var effect = (CommitMessageImpl) messages.get(0);
                assertThat(effect.newFilesIncrement().isEmpty()).isFalse();
                assertThat(effect.compactIncrement().isEmpty()).isFalse();
                assertThat(effect.newFilesIncrement().newFiles()).isNotEmpty();
                assertThat(effect.compactIncrement().compactBefore()).isNotEmpty();
                commit.commit(messages);
            }
            var committed = table(catalog);
            var finalSnapshot = committed.latestSnapshot().orElseThrow();
            var intermediate = committed.snapshotManager().snapshot(parent.id() + 1);
            assertThat(finalSnapshot.id()).isEqualTo(parent.id() + 2);
            assertThat(intermediate.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            assertThat(finalSnapshot.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
            assertThat(intermediate.commitUser()).isEqualTo(user);
            assertThat(finalSnapshot.commitUser()).isEqualTo(user);
            assertThat(intermediate.commitIdentifier()).isEqualTo(finalSnapshot.commitIdentifier());
            assertThat(read(committed, finalSnapshot.id())).isEqualTo(expected);
            assertThat(read(committed, parent.id())).isEqualTo(before);
        }
    }

    private static FileStoreTable table(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static GenericRow row(RowKind kind, int id, String value) {
        return GenericRow.ofKind(kind, id, BinaryString.fromString(value));
    }

    private static Map<Integer, String> read(FileStoreTable table, long snapshot) throws Exception {
        var builder = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot))).newReadBuilder();
        var result = new HashMap<Integer, String>();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                assertThat(result.put(row.getInt(0), row.getString(1).toString())).isNull();
            }
        }
        return result;
    }
}
