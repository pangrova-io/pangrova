package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.paimon.enums.PaimonCompactionPlanAlgorithm;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/** Test-jar bridge for the explicit, ordinary local SDK algorithm only. No retained authority. */
public final class PaimonFixedSequenceFixture implements AutoCloseable {
    private static final Identifier TABLE = Identifier.create("db", "same_scope");
    private static final PaimonCompactionGroupBudget PHYSICAL =
            new PaimonCompactionGroupBudget(2, 16_000_000, 2, 16_000_000);
    private final Path directory;
    private final FileSystemCatalog catalog;
    private final FileStoreTable table;
    private final PaimonCompactionMaintenance maintenance;

    private PaimonFixedSequenceFixture(Path directory, FileSystemCatalog catalog) throws Exception {
        this.directory = directory;
        this.catalog = catalog;
        this.table = (FileStoreTable) catalog.getTable(TABLE);
        maintenance = new PaimonCompactionMaintenance(() -> table, PHYSICAL,
                () -> directory.resolve("spool-" + ProcessHandle.current().pid()), () -> {},
                PaimonCompactionPlanAlgorithm.FIXED_SEQUENCE);
    }

    private static FileSystemCatalog catalog(Path directory) {
        return new FileSystemCatalog(new LocalFileIO(),
                new org.apache.paimon.fs.Path(directory.resolve("warehouse").toString()));
    }

    public static void create(Path directory) throws Exception {
        try (var catalog = catalog(directory)) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("batch", DataTypes.INT()).option("bucket", "2").option("bucket-key", "id")
                    .option("file.format", "parquet").option("write-only", "true").build(), false);
            var table = (FileStoreTable) catalog.getTable(TABLE);
            for (int batch = 0; batch < 5; batch++) append(table, directory, batch);
        }
    }

    public static PaimonFixedSequenceFixture open(Path directory) throws Exception {
        var catalog = catalog(directory);
        try {
            return new PaimonFixedSequenceFixture(directory, catalog);
        } catch (Exception | Error failure) {
            try {
                catalog.close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    public TableVersionToken source() {
        return PaimonReadBinder.version(table, table.snapshotManager().latestSnapshot());
    }

    public CompactionPlan plan(ConnectorMaintenanceRun run, CompactionPlan.Budget budget) {
        var identity = new TableIdentity("PAIMON", table.uuid(), table.location().toString(),
                PaimonTableIdentity.schemaFingerprint(table.schema()));
        return maintenance.plan(run, identity, budget, () -> {});
    }

    public CompactionPlanPage page(CompactionPlanPage.Cursor cursor) {
        return maintenance.nextPage(cursor, () -> {});
    }

    public CompactionStage.Receipt stage(CompactionStage.Attempt attempt) {
        return maintenance.stage(attempt, () -> {});
    }

    public record SdkPage(CompactionPlanPage page, List<CompactionStage.Attempt> attempts,
                          List<CompactionStage.Receipt> receipts) {}

    public void verify(SdkPage settled) throws Exception {
        var messages = maintenance.verifyStagedPage(settled.page(), settled.attempts(), settled.receipts(), () -> {});
        assertThat(messages).hasSize(settled.page().groups().size());
    }

    /** Only the test fixture's local ordinary SDK table can be committed here. */
    public void commitAndCheck(List<SdkPage> pages) throws Exception {
        var parent = table.snapshotManager().latestSnapshot();
        var original = PaimonManifestClosure.inspectAppendCompactedBase(table, parent, table.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        assertThat(original.dataFiles()).hasSize(10);
        var before = streams(table);
        assertThat(before.values().stream().mapToInt(List::size).sum()).isEqualTo(320);
        var messages = new ArrayList<PaimonCompactionStageMessage.Verified>();
        for (var page : pages) {
            messages.addAll(maintenance.verifyStagedPage(page.page(), page.attempts(), page.receipts(), () -> {}));
        }
        assertThat(messages).hasSize(4);
        try (var commit = table.newCommit("ordinary-sequence-fixture")) {
            commit.commit(messages.stream().map(PaimonCompactionStageMessage.Verified::message).toList());
        }
        var reopened = (FileStoreTable) catalog.getTable(TABLE);
        var compacted = reopened.snapshotManager().latestSnapshot();
        var current = PaimonManifestClosure.inspectCompactionSelection(reopened, compacted, reopened.fileIO(),
                PaimonManifestClosure.Budget.maximum(), () -> {});
        var delta = PaimonCompactionDelta.inspect(parent, original, compacted, current,
                messages.stream().map(PaimonCompactionStageMessage.Verified::effect).toList(), () -> {});
        assertThat(delta.removed()).hasSize(8);
        assertThat(delta.produced()).hasSize(4);
        assertThat(current.dataFiles()).hasSize(6);
        assertThat(streams(reopened)).isEqualTo(before);
        append(reopened, directory, 5);
        var later = (FileStoreTable) catalog.getTable(TABLE);
        var continued = streams(later);
        assertThat(continued.values().stream().mapToInt(List::size).sum()).isEqualTo(384);
        before.forEach((bucket, rows) -> assertThat(continued.get(bucket).subList(0, rows.size())).isEqualTo(rows));
        for (long snapshot : List.of(parent.id(), compacted.id())) {
            assertThat(streams(later.copy(Map.of("scan.snapshot-id", Long.toString(snapshot))))).isEqualTo(before);
        }
        assertThat(later.coreOptions().writeOnly()).isTrue();
    }

    private record Value(int id, int batch) {}

    private static Map<Integer, List<Value>> streams(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        var result = new TreeMap<Integer, List<Value>>();
        for (var split : builder.newScan().plan().splits()) {
            int bucket = ((DataSplit) split).bucket();
            var group = result.computeIfAbsent(bucket, ignored -> new ArrayList<>());
            try (var it = builder.newRead().createReader(split).toCloseableIterator()) {
                while (it.hasNext()) {
                    var row = it.next();
                    group.add(new Value(row.getInt(0), row.getInt(1)));
                }
            }
        }
        return result;
    }

    private static void append(FileStoreTable table, Path directory, int batch) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var spill = new IOManagerImpl(directory.resolve("append").toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(spill);
            for (int id = 0; id < 32; id++) {
                writer.write(GenericRow.of(id, batch));
                writer.write(GenericRow.of(id, batch));
            }
            commit.commit(writer.prepareCommit());
        }
    }

    @Override
    public void close() throws Exception {
        catalog.close();
    }
}
