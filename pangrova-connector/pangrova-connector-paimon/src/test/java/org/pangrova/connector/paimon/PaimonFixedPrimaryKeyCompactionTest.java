package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Real pinned SDK input/output merge oracle, without opening a new accepted production route. */
class PaimonFixedPrimaryKeyCompactionTest {
    private static final Identifier TABLE = Identifier.create("db", "pk_items");
    @TempDir Path directory;

    @Test
    void officialCompleteBucketRewritePreservesNullsAndSequenceOrderedRetracts() throws Exception {
        var options = new Options();
        options.set("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).primaryKey("id")
                    .option("bucket", "1").option("write-only", "true")
                    .option("compaction.min.file-num", "2").build(), false);
            var table = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(PaimonFixedPrimaryKeyCompaction.supports(table)).isTrue();
            write(table, GenericRow.of(7L, text("first")), GenericRow.of(2L, text("removed")));
            var old = table.latestSnapshot().orElseThrow().id();
            write(table, GenericRow.of(7L, (Object) null), GenericRow.ofKind(RowKind.DELETE, 2L, text("removed")),
                    GenericRow.of(4L, text("old")));
            write(table, GenericRow.of(2L, text("back")), GenericRow.ofKind(RowKind.DELETE, 4L, text("old")));
            var parent = table.latestSnapshot().orElseThrow();
            assertThat(rows(table)).isEqualTo(expected(2L, "back", 7L, null));

            var source = new ArrayList<DataFileMeta>();
            var entries = table.store().newScan().withSnapshot(parent).readFileIterator();
            while (entries.hasNext()) source.add(entries.next().file());
            assertThat(source).hasSizeGreaterThan(1);
            var budget = PaimonManifestClosure.Budget.maximum();
            var selected = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    table, parent, table.fileIO(), budget, () -> {});
            assertThat(selected.completeBucket(0).stream().map(DataFileMeta::fileName))
                    .containsExactlyInAnyOrderElementsOf(source.stream().map(DataFileMeta::fileName).toList());
            assertThat(selected.physical().dataFiles()).hasSize(source.size());
            var encoded = PaimonCompactionGroupCodec.encodeFixedPrimaryKey(table, parent, selected, 0, () -> {});
            var reopened = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    table, parent, table.fileIO(), budget, () -> {});
            var decoded = PaimonCompactionGroupCodec.decodeFixedPrimaryKey(
                    table, parent, reopened, encoded.bytes(), encoded.sha256(), () -> {});
            assertThat(decoded.files().stream().map(DataFileMeta::fileName))
                    .containsExactlyElementsOf(selected.completeBucket(0).stream().map(DataFileMeta::fileName).toList());
            var compact = table.copy(Map.of(CoreOptions.WRITE_ONLY.key(), "false",
                    CoreOptions.COMPACTION_FORCE_REWRITE_ALL_FILES.key(), "true"));
            var user = "compact-" + UUID.randomUUID();
            try (var io = new IOManagerImpl(Files.createDirectory(directory.resolve("spill")).toString());
                    var writer = compact.newWrite(user);
                    var commit = table.newCommit(user)) {
                writer.withIOManager(io);
                var partition = BinaryRow.EMPTY_ROW;
                writer.compact(partition, 0, true);
                var messages = writer.prepareCommit();
                assertThat(messages).hasSize(1);
                var proof = PaimonFixedPrimaryKeyCompaction.verify(table, parent, partition, 0, budget,
                        messages.get(0), io, 1024 * 1024, () -> {});
                assertThat(proof.rows().count()).isEqualTo(2);
                assertThat(proof.before().stream().map(DataFileMeta::fileName))
                        .containsExactlyInAnyOrderElementsOf(decoded.files().stream().map(DataFileMeta::fileName).toList());
                assertThat(proof.after()).isNotEmpty();
                commit.commit(messages);
            }
            catalog.invalidateTable(TABLE);
            var current = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(rows(current)).isEqualTo(expected(2L, "back", 7L, null));
            var snapshot = current.latestSnapshot().orElseThrow();
            var currentSelection = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    current, snapshot, current.fileIO(), budget, () -> {});
            var live = new ArrayList<String>();
            var currentEntries = current.store().newScan().withSnapshot(snapshot).readFileIterator();
            while (currentEntries.hasNext()) live.add(currentEntries.next().file().fileName());
            assertThat(currentSelection.completeBucket(0).stream().map(DataFileMeta::fileName))
                    .containsExactlyInAnyOrderElementsOf(live);
            assertThat(currentSelection.physical().dataFiles().keySet())
                    .doesNotContainAnyElementsOf(selected.physical().dataFiles().keySet());
            assertThat(rows(current.copy(Map.of("scan.snapshot-id", Long.toString(old)))))
                    .isEqualTo(expected(2L, "removed", 7L, "first"));
        }
    }

    private static void write(FileStoreTable table, GenericRow... rows) throws Exception {
        String user = "append-" + UUID.randomUUID();
        try (var writer = table.newWrite(user); var commit = table.newCommit(user)) {
            for (var row : rows) writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    private static BinaryString text(String value) { return BinaryString.fromString(value); }

    private static Map<Long, String> expected(long a, String av, long b, String bv) {
        var result = new HashMap<Long, String>();
        result.put(a, av);
        result.put(b, bv);
        return result;
    }

    private static Map<Long, String> rows(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        var result = new HashMap<Long, String>();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                result.put(row.getLong(0), row.isNullAt(1) ? null : row.getString(1).toString());
            }
        }
        return result;
    }
}
