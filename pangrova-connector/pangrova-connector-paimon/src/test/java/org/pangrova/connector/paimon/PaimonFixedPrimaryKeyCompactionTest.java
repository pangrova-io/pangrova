package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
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
import java.util.List;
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
            var user = "compact-" + UUID.randomUUID();
            var physicalBudget = new PaimonCompactionGroupBudget(64, 16L * 1024 * 1024,
                    64, 16L * 1024 * 1024);
            PaimonAppendCompactionStage.Result result;
            try (var stage = PaimonAppendCompactionStage.fixedPrimaryKey(table, parent, reopened,
                    encoded.bytes(), encoded.sha256(), user, Files.createDirectory(directory.resolve("spill")),
                    physicalBudget, 1024 * 1024, () -> {})) {
                result = stage.execute(() -> {});
                assertThat(result.message().removed()).hasSize(decoded.files().size());
                assertThat(result.message().produced()).isNotEmpty();
                assertThat(result.output().physicalObjects()).isPositive();
            }
            // The original stage has joined its owned SDK executor before the separate publication.
            var originalAgain = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    table, parent, table.fileIO(), budget, () -> {});
            var settled = PaimonCompactionStageMessage.decodeFixedPrimaryKey(
                    table, parent, originalAgain, 0, result.message().wire(), () -> {});
            assertThat(settled.digest()).isEqualTo(result.message().digest());
            assertThat(settled.effect()).isEqualTo(result.message().effect());
            try (var commit = table.newCommit(user)) {
                commit.commit(List.of(settled.message()));
            }
            catalog.invalidateTable(TABLE);
            var current = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(rows(current)).isEqualTo(expected(2L, "back", 7L, null));
            var snapshot = current.latestSnapshot().orElseThrow();
            var currentSelection = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    current, snapshot, current.fileIO(), budget, () -> {});
            var delta = PaimonCompactionDelta.inspectFixedPrimaryKey(current, parent, selected,
                    snapshot, currentSelection, List.of(settled), () -> {});
            assertThat(delta.removed()).hasSize(decoded.files().size());
            assertThat(delta.produced()).hasSize(result.message().produced().size());
            assertThat(snapshot.totalRecordCount()).isLessThan(parent.totalRecordCount());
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
