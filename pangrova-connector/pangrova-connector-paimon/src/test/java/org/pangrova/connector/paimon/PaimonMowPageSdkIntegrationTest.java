package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.OptionalInt;
import java.util.TreeSet;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises the original bounded window with the official SDK's actual fixed MOW bucket inventory. */
class PaimonMowPageSdkIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "fixed_mow_page");
    private static final int BUCKETS = 4;
    private static final long FILE_BOUND = 8L * 1024 * 1024;

    @TempDir Path directory;

    @Test
    void officialMowBucketsAllSurviveAByteLimitedPageAndReopenInOrder() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.STRING()).primaryKey("id").option("bucket", Integer.toString(BUCKETS))
                    .option("file.format", "parquet").option("write-only", "true")
                    .option("deletion-vectors.enabled", "true").option("deletion-vectors.merge-on-read", "false")
                    .option("changelog-producer", "none")
                    .option(CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key(), "false").build(), false);
            write(catalog, "original");
            write(catalog, "new");
            var table = reload(catalog);
            var snapshot = table.latestSnapshot().orElseThrow();
            assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            var admitted = PaimonManifestClosure.inspectFixedMowSelection(table, snapshot, table.fileIO(),
                    PaimonManifestClosure.Budget.maximum(), () -> {});
            assertThat(admitted.buckets().keySet()).containsExactlyInAnyOrder(0, 1, 2, 3);

            var actual = groups(table, snapshot, admitted);
            var plan = plan(table, snapshot, actual);
            var start = PaimonCompactionPageWindow.cursor(plan, 0);
            var first = page(start, actual);
            assertThat(first.groups()).containsExactlyElementsOf(actual.subList(0, 2));

            // Resolve the original SDK inventory independently rather than reusing the first in-memory page.
            var reopened = reload(catalog);
            var reopenedSnapshot = reopened.snapshotManager().snapshot(snapshot.id());
            assertThat(reopenedSnapshot.uuid()).isEqualTo(snapshot.uuid());
            var original = PaimonManifestClosure.inspectFixedMowSelection(reopened, reopenedSnapshot,
                    reopened.fileIO(), PaimonManifestClosure.Budget.maximum(), () -> {});
            var after = groups(reopened, reopenedSnapshot, original);
            assertThat(page(start, after)).isEqualTo(first);
            assertRemainingGroups(first, after);
        }
    }

    private static void assertRemainingGroups(CompactionPlanPage first, List<CompactionPlan.Group> expected) {
        var all = new ArrayList<>(first.groups());
        var next = first.next();
        while (next.isPresent()) {
            var page = page(next.orElseThrow(), expected);
            assertThat(page.groups()).isNotEmpty();
            all.addAll(page.groups());
            next = page.next();
        }
        assertThat(all).containsExactlyElementsOf(expected);
    }

    private static CompactionPlanPage page(CompactionPlanPage.Cursor cursor, List<CompactionPlan.Group> groups) {
        return PaimonCompactionPageWindow.page(cursor, groups.size(), groups::get, () -> {});
    }

    private static CompactionPlan plan(FileStoreTable table, Snapshot snapshot, List<CompactionPlan.Group> groups) {
        var source = PaimonReadBinder.version(table, snapshot);
        var run = new ConnectorMaintenanceRun(new UUID(0, 1), new UUID(0, 2), "sdk-page-fixture", 1, source.token());
        var identity = new TableIdentity("PAIMON", run.tableId().toString(), table.location().toString(), "schema");
        int bytes = groups.get(0).inputReference().length() + groups.get(1).inputReference().length();
        bytes += Integer.toString(2).length() + 1 + 64; // Original ASCII ordinal, separator and SHA-256.
        return new CompactionPlan(run, identity, source, "e".repeat(64),
                new CompactionPlan.Budget(BUCKETS, bytes, 16, FILE_BOUND, FILE_BOUND, 16, FILE_BOUND));
    }

    private static List<CompactionPlan.Group> groups(FileStoreTable table, Snapshot snapshot,
            PaimonManifestClosure.MowSelection original) throws Exception {
        var result = new ArrayList<CompactionPlan.Group>();
        for (int bucket : new TreeSet<>(original.buckets().keySet())) {
            var group = PaimonMowCompactionEffects.group(table, snapshot, original, bucket, 16, FILE_BOUND, () -> {});
            assertThat(group.files()).hasSizeGreaterThanOrEqualTo(2);
            var reference = localReference(table, snapshot, group);
            var scope = new CompactionPlan.Scope("c".repeat(64), "d".repeat(64), OptionalInt.of(bucket));
            result.add(new CompactionPlan.Group(result.size(), scope, reference.digest(), reference.wire(),
                    reference.dataFiles(), reference.bytes(), reference.bytes()));
        }
        return List.copyOf(result);
    }

    private static PaimonMowCompactionReference localReference(FileStoreTable table, Snapshot snapshot,
            PaimonMowCompactionEffects.Group group) throws Exception {
        // A local SDK fixture has no versioned object-service or accepted catalog authority.
        var members = Sha256Digests.sha256();
        long bytes = 0;
        for (var input : group.inputs()) {
            var actual = table.fileIO().getFileStatus(new org.apache.paimon.fs.Path(input.uri())).getLen();
            assertThat(actual).isEqualTo(input.expectedBytes());
            Sha256Digests.updateUtf8Frame(members, input.uri());
            Sha256Digests.updateUtf8Frame(members, Long.toString(actual));
            bytes = Math.addExact(bytes, actual);
        }
        return new PaimonMowCompactionReference(snapshot.id(), group.bucket(), group.files().size(),
                group.inputs().size(), bytes, Sha256Digests.sha256Hex(snapshot.uuid()),
                HexFormat.of().formatHex(members.digest()));
    }

    private void write(Catalog catalog, String value) throws Exception {
        var builder = reload(catalog).newBatchWriteBuilder();
        try (var io = new IOManagerImpl(directory.resolve(value).toString());
                var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(io);
            for (int id = 1; id <= 128; id++) writer.write(GenericRow.of(id, BinaryString.fromString(value + id)));
            commit.commit(writer.prepareCommit());
        }
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}
