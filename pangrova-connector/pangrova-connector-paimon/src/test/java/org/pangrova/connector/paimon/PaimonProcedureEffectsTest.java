package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;
import org.pangrova.common.connector.SnapshotPinTags;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** SDK effects only; connector procedure availability does not authorize SQL CALL. */
class PaimonProcedureEffectsTest {
    private static final org.pangrova.connector.api.session.ConnectorSession INDEX_SESSION =
            PaimonIndexAccessorTest.indexSession("procedure_effects", "db");

    private static final String TABLE_NAME = "db.effects";
    private static final Identifier TABLE_ID = Identifier.create("db", "effects");

    @TempDir
    Path warehouse;

    private Catalog catalog;
    private PaimonMetadata metadata;

    @BeforeEach
    void setUp() throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase("db", false);
        catalog.createTable(TABLE_ID, Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "1")
                .build(), false);
        metadata = new PaimonMetadata(catalog, "procedure_effects", new PaimonSplitRegistry());
    }

    @AfterEach
    void tearDown() throws Exception {
        if (catalog != null) {
            catalog.close();
        }
    }

    @Test
    void compactPreservesLatestPrimaryKeyValues() throws Exception {
        write(1, "before");
        write(2, "retained");
        write(1, "after");
        var expected = Map.of(1L, "after", 2L, "retained");
        assertThat(rows()).isEqualTo(expected);

        var result = metadata.executeProcedure(null, "compact", Map.of("arg0", TABLE_NAME));

        assertThat(result.get(0).getString("result")).isEqualTo("compact succeeded");
        assertThat(rows()).isEqualTo(expected);
        assertThat(freshTable().latestSnapshot().orElseThrow().commitKind().name())
                .isEqualTo("COMPACT");
    }

    @Test
    void controlledCompactionReportsItsOwnSdkSnapshotAndPhysicalFileDelta() throws Exception {
        write(1, "before");
        write(2, "retained");
        write(1, "after");
        var before = freshTable();
        var parent = before.latestSnapshot().orElseThrow();
        var version = PaimonReadBinder.version(before, parent).token();
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1, version);
        var inputFiles = new PaimonSnapshotAwareMetadata(before).listFilesAtSnapshot(Long.toString(parent.id()));

        var summary = metadata.executeCompaction(null, Map.of("arg0", TABLE_NAME), run).get(0);

        var after = freshTable();
        var committed = after.latestSnapshot().orElseThrow();
        assertThat(committed.commitKind().name()).isEqualTo("COMPACT");
        assertThat(summary.getString("compaction_observation")).isEqualTo("COMMITTED");
        assertThat(summary.getString("maintenance_run_id")).isEqualTo(run.runId().toString());
        assertThat(summary.getLong("committed_snapshot_id")).isEqualTo(committed.id());
        assertThat(summary.getString("committed_snapshot_uuid")).isEqualTo(committed.uuid());
        assertThat(summary.getString("commit_user")).isEqualTo(committed.commitUser())
                .endsWith("_compact_" + run.runId());
        assertThat(summary.getLong("planned_buckets")).isEqualTo(1L);
        assertThat(rows()).isEqualTo(Map.of(1L, "after", 2L, "retained"));

        var outputFiles = new PaimonSnapshotAwareMetadata(after).listFilesAtSnapshot(Long.toString(committed.id()));
        Set<String> inputPaths = inputFiles.stream().map(SnapshotDataFile::path).collect(Collectors.toSet());
        Set<String> outputPaths = outputFiles.stream().map(SnapshotDataFile::path).collect(Collectors.toSet());
        var removed = inputFiles.stream().filter(file -> !outputPaths.contains(file.path())).toList();
        var added = outputFiles.stream().filter(file -> !inputPaths.contains(file.path())).toList();
        long inputBytes = removed.stream().mapToLong(SnapshotDataFile::sizeBytes).sum();
        long outputBytes = added.stream().mapToLong(SnapshotDataFile::sizeBytes).sum();
        assertThat(removed).isNotEmpty();
        assertThat(added).isNotEmpty();
        assertThat(summary.getLong("files_compacted")).isEqualTo((long) removed.size());
        assertThat(summary.getLong("files_produced")).isEqualTo((long) added.size());
        assertThat(summary.getLong("bytes_rewritten")).isEqualTo(inputBytes);
        assertThat(summary.getLong("bytes_saved")).isEqualTo(inputBytes - outputBytes);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void compactionSelectsCurrentPhysicalBucketsIndependentlyOfHistoricalReadOptions(boolean primaryKey)
            throws Exception {
        var id = Identifier.create("db", "historical_scan");
        var schema = Schema.newBuilder().column("id", DataTypes.BIGINT())
                .column("value", DataTypes.STRING()).column("region", DataTypes.STRING())
                .partitionKeys("region").option("bucket", "1").option("bucket-key", "id")
                .option("compaction.min.file-num", "2").option("scan.snapshot-id", "1");
        if (primaryKey) {
            schema.primaryKey("region", "id");
        }
        catalog.createTable(id, schema.build(), false);
        appendHistorical(reload(id), 1L, "east-before", "east");
        var initial = reload(id).latestSnapshot().orElseThrow();
        appendHistorical(reload(id), primaryKey ? 1L : 2L, "east-current", "east");
        appendHistorical(reload(id), primaryKey ? 2L : 3L, "west-before", "west");
        appendHistorical(reload(id), primaryKey ? 2L : 4L, "west-current", "west");
        var current = reload(id);
        var parent = current.latestSnapshot().orElseThrow();
        assertThat(parent.id()).isGreaterThan(initial.id());
        var currentRows = primaryKey ? Map.of(1L, "east-current", 2L, "west-current")
                : Map.of(1L, "east-before", 2L, "east-current", 3L, "west-before", 4L, "west-current");
        assertThat(rows(current)).isEqualTo(Map.of(1L, "east-before"));
        assertThat(rows(current.copy(Map.of("scan.snapshot-id", Long.toString(parent.id())))))
                .isEqualTo(currentRows);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(current, parent).token());

        var summary = metadata.executeCompaction(null, Map.of("arg0", "db.historical_scan"), run).get(0);

        var after = reload(id);
        var compacted = after.latestSnapshot().orElseThrow();
        assertThat(summary.getString("compaction_observation")).isEqualTo("COMMITTED");
        assertThat(summary.getLong("planned_buckets")).isEqualTo(2L);
        assertThat(summary.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
        assertThat(summary.getLong("files_compacted")).isGreaterThanOrEqualTo(4L);
        assertThat(summary.getLong("files_produced")).isEqualTo(2L);
        assertThat(rows(after)).isEqualTo(Map.of(1L, "east-before"));
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(parent.id())))))
                .isEqualTo(currentRows);
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(compacted.id())))))
                .isEqualTo(currentRows);
        assertThat(after.snapshotManager().snapshot(initial.id()).uuid()).isEqualTo(initial.uuid());
    }

    @Test
    void manualBucketCompactionPreservesTheParentUnderAggressiveRetentionOptions() throws Exception {
        write(1, "one");
        write(2, "two");
        write(1, "updated");
        var current = freshTable();
        var parent = current.latestSnapshot().orElseThrow();
        // Dynamic options configure this invocation without altering the durable table declaration.
        var table = current.copy(Map.of("snapshot.num-retained.min", "1", "snapshot.num-retained.max", "1",
                "snapshot.expire.execution-mode", "sync"));
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(table, parent).token());

        var result = PaimonCompaction.execute(table, warehouse.resolve("compact-spill").toString(),
                java.util.Optional.of(run));

        assertThat(result.observation()).isEqualTo(
                org.pangrova.connector.paimon.enums.PaimonCompactionObservation.COMMITTED);
        var after = freshTable();
        assertThat(after.latestSnapshot().orElseThrow().id()).isEqualTo(parent.id() + 1);
        assertThat(after.snapshotManager().snapshot(parent.id()).uuid()).isEqualTo(parent.uuid());
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(parent.id())))))
                .isEqualTo(Map.of(1L, "updated", 2L, "two"));
        assertThat(rows(after)).isEqualTo(Map.of(1L, "updated", 2L, "two"));
    }

    @Test
    void compactsUnbucketedAppendPartitionsThroughTheDedicatedSdkTasks() throws Exception {
        var id = Identifier.create("db", "unbucketed");
        var table = unbucketed(id);
        appendUnbucketed(table, 1, "east");
        appendUnbucketed(table, 2, "east");
        appendUnbucketed(table, 3, "west");
        appendUnbucketed(table, 4, "west");
        appendUnbucketed(table, 5, "north");
        table = reload(id);
        var parent = table.latestSnapshot().orElseThrow();
        var input = new PaimonSnapshotAwareMetadata(table).listFilesAtSnapshot(Long.toString(parent.id()));
        assertThat(input).hasSize(5);

        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(table, parent).token());
        var summary = metadata.executeCompaction(null, Map.of("arg0", "db.unbucketed"), run).get(0);
        var after = reload(id);
        var compact = after.latestSnapshot().orElseThrow();
        assertThat(compact.id()).isEqualTo(parent.id() + 1);
        assertThat(compact.commitKind().name()).isEqualTo("COMPACT");
        assertThat(summary.getString("compaction_observation")).isEqualTo("COMMITTED");
        assertThat(summary.getString("maintenance_run_id")).isEqualTo(run.runId().toString());
        assertThat(summary.getLong("committed_snapshot_id")).isEqualTo(compact.id());
        assertThat(summary.getLong("planned_buckets")).isEqualTo(2L);
        assertThat(summary.getLong("files_compacted")).isEqualTo(4L);
        assertThat(summary.getLong("files_produced")).isEqualTo(2L);
        var afterFiles = new PaimonSnapshotAwareMetadata(after).listFilesAtSnapshot(Long.toString(compact.id()));
        assertThat(afterFiles).hasSize(3);
        assertThat(rows(after)).isEqualTo(Map.of(1L, "east", 2L, "east", 3L, "west", 4L, "west", 5L, "north"));
        assertThat(after.snapshotManager().snapshot(parent.id()).uuid()).isEqualTo(parent.uuid());
        assertThat(new PaimonSnapshotAwareMetadata(after).listFilesAtSnapshot(Long.toString(parent.id())))
                .containsExactlyInAnyOrderElementsOf(input);
    }

    @Test
    void ordinaryControlledCompactionReconcilesTheSameRunAfterReopenAndLaterAppend() throws Exception {
        var id = Identifier.create("db", "unbucketed");
        var table = unbucketed(id);
        appendUnbucketed(table, 1, "east");
        appendUnbucketed(table, 2, "east");
        table = reload(id);
        var parent = table.latestSnapshot().orElseThrow();
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(table, parent).token());
        var original = metadata.executeCompaction(null, Map.of("arg0", "db.unbucketed"), run).get(0);
        var after = reload(id);
        assertThat(original.getString("compaction_observation")).isEqualTo("COMMITTED");
        assertThat(original.getLong("committed_snapshot_id")).isEqualTo(parent.id() + 1);

        appendUnbucketed(after, 3, "west");
        var reopened = reload(id);
        var later = reopened.latestSnapshot().orElseThrow();
        var recreatedMetadata = new PaimonMetadata(catalog, "procedure_effects", new PaimonSplitRegistry());
        var replay = recreatedMetadata.executeCompaction(null, Map.of("arg0", "db.unbucketed"), run).get(0);
        assertThat(replay.getString("compaction_observation")).isEqualTo("COMMITTED");
        assertThat(replay.getString("committed_snapshot_uuid"))
                .isEqualTo(original.getString("committed_snapshot_uuid"));
        assertThat(replay.getString("commit_user")).isEqualTo(original.getString("commit_user"));
        assertThat(replay.getLong("planned_buckets")).isEqualTo(original.getLong("planned_buckets"));
        assertThat(replay.getLong("files_compacted")).isEqualTo(original.getLong("files_compacted"));
        assertThat(replay.getLong("files_produced")).isEqualTo(original.getLong("files_produced"));
        assertThat(reload(id).latestSnapshot().orElseThrow().uuid()).isEqualTo(later.uuid());
        assertThat(rows(reload(id))).isEqualTo(Map.of(1L, "east", 2L, "east", 3L, "west"));
    }

    @Test
    void reportsNoWorkForUnbucketedAppendBelowCompactionThreshold() throws Exception {
        var id = Identifier.create("db", "unbucketed");
        var table = unbucketed(id);
        appendUnbucketed(table, 1, "east");
        table = reload(id);
        var parent = table.latestSnapshot().orElseThrow();
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(table, parent).token());

        var summary = metadata.executeCompaction(null, Map.of("arg0", "db.unbucketed"), run).get(0);

        assertThat(summary.getString("compaction_observation")).isEqualTo("NO_WORK");
        assertThat(summary.getString("maintenance_run_id")).isEqualTo(run.runId().toString());
        assertThat(summary.getLong("files_compacted")).isZero();
        assertThat(summary.getLong("planned_buckets")).isZero();
        assertThat(reload(id).latestSnapshot().orElseThrow().uuid()).isEqualTo(parent.uuid());
        assertThat(rows(reload(id))).isEqualTo(Map.of(1L, "east"));
    }

    @Test
    void recoversOriginalCompactionReceiptAfterLaterCommitsAdvanceTheHead() throws Exception {
        write(1, "before");
        write(2, "retained");
        write(1, "after");
        var table = freshTable();
        var parent = table.latestSnapshot().orElseThrow();
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(table, parent).token());
        var acknowledged = metadata.executeCompaction(null, Map.of("arg0", TABLE_NAME), run).get(0);
        long originalId = acknowledged.getLong("committed_snapshot_id");
        assertThat(originalId).isEqualTo(parent.id() + 1);

        // Real, distinct SDK commits advance beyond the recent observation window.
        for (long id = 10; id < 75; id++) write(id, "next");
        long headBeforeObservation = snapshotId();
        assertThat(headBeforeObservation - originalId).isGreaterThanOrEqualTo(65);
        var replay = metadata.executeCompaction(null, Map.of("arg0", TABLE_NAME), run).get(0);
        assertThat(replay.getString("committed_snapshot_uuid"))
                .isEqualTo(acknowledged.getString("committed_snapshot_uuid"));
        assertThat(replay.getLong("planned_buckets")).isEqualTo(acknowledged.getLong("planned_buckets"));
        assertThat(snapshotId()).isEqualTo(headBeforeObservation);
        var observed = PaimonCompaction.observeAcknowledged(freshTable(), parent,
                acknowledged.getString("commit_user"), 1, false);
        var receipt = observed.receipt().orElseThrow();
        assertThat(receipt.snapshotId()).isEqualTo(originalId);
        assertThat(receipt.snapshotUuid()).isEqualTo(acknowledged.getString("committed_snapshot_uuid"));
        assertThat(receipt.commitUser()).isEqualTo(acknowledged.getString("commit_user"));
        assertThat(observed.metrics().orElseThrow().bytesRewritten())
                .isEqualTo(acknowledged.getLong("bytes_rewritten"));
        assertThat(snapshotId()).isEqualTo(headBeforeObservation);
        assertThat(rows()).hasSize(67).containsEntry(1L, "after");
    }

    @Test
    void emptyControlledCompactionReportsNoWorkAndNoCommit() throws Exception {
        var table = freshTable();
        var version = PaimonReadBinder.version(table, null).token();
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1, version);

        var summary = metadata.executeCompaction(null, Map.of("arg0", TABLE_NAME), run).get(0);

        assertThat(summary.getString("compaction_observation")).isEqualTo("NO_WORK");
        assertThat(summary.getString("maintenance_run_id")).isEqualTo(run.runId().toString());
        assertThat(summary.getLong("planned_buckets")).isZero();
        assertThat(summary.getLong("files_compacted")).isZero();
        assertThat(summary.getLong("files_produced")).isZero();
        assertThat(summary.getLong("bytes_rewritten")).isZero();
        assertThat(freshTable().latestSnapshot()).isEmpty();
    }

    @Test
    void physicalCompactionAndExpirationPreserveEachExactIndexHold() throws Exception {
        write(1, "before");
        write(2, "retained");
        String oldToken = Long.toString(snapshotId());
        var first = new SnapshotPinOwner("index-one", 0, "attempt-one");
        var second = new SnapshotPinOwner("index-two", 0, "attempt-two");
        var replacement = new SnapshotPinOwner("index-one", 1, "attempt-three");
        var pins = metadata.getScopedIndexSupport(INDEX_SESSION).orElseThrow().getSnapshotPinProvider().orElseThrow();
        pins.pinSnapshot("procedure_effects", "db", "effects", oldToken, first);
        pins.pinSnapshot("procedure_effects", "db", "effects", oldToken, second);
        var snapshots = metadata
                .getScopedIndexSupport(INDEX_SESSION)
                .orElseThrow().getSnapshotAwareMetadata("db", "effects").orElseThrow();
        var oldPaths = snapshots.listFilesAtSnapshot(oldToken).stream().map(SnapshotDataFile::path).toList();
        assertThat(oldPaths).isNotEmpty();
        assertThat(rows()).isEqualTo(Map.of(1L, "before", 2L, "retained"));
        write(1, "after");
        write(3, "new");
        String preCompaction = Long.toString(snapshotId());

        var result = metadata.executeProcedure(null, "compact", Map.of("arg0", TABLE_NAME));
        assertThat(result.get(0).getString("result")).isEqualTo("compact succeeded");
        assertThat(freshTable().latestSnapshot().orElseThrow().commitKind().name()).isEqualTo("COMPACT");
        String currentToken = Long.toString(snapshotId());
        assertThat(currentToken).isNotEqualTo(preCompaction);
        var currentPaths = metadata
                .getScopedIndexSupport(INDEX_SESSION)
                .orElseThrow().getSnapshotAwareMetadata("db", "effects").orElseThrow()
                .listFilesAtSnapshot(currentToken).stream().map(SnapshotDataFile::path).toList();
        var replacedPaths = oldPaths.stream().filter(path -> !currentPaths.contains(path)).toList();
        assertThat(replacedPaths).isNotEmpty();
        pins.pinSnapshot("procedure_effects", "db", "effects", currentToken, replacement);
        metadata.executeProcedure(null, "expire_snapshots", Map.of("arg0", TABLE_NAME, "retain_max", "1"));
        assertThat(freshTable().snapshotManager().snapshotExists(Long.parseLong(oldToken))).isFalse();

        var options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (var reopened = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var reopenedMetadata = new PaimonMetadata(reopened, "procedure_effects", new PaimonSplitRegistry());
            var reopenedPins = reopenedMetadata
                    .getScopedIndexSupport(INDEX_SESSION)
                    .orElseThrow().getSnapshotPinProvider().orElseThrow();
            var reopenedSnapshots = reopenedMetadata
                    .getScopedIndexSupport(INDEX_SESSION)
                    .orElseThrow().getSnapshotAwareMetadata("db", "effects").orElseThrow();
            var reopenedTable = (FileStoreTable) reopened.getTable(TABLE_ID);
            reopenedPins.validateSnapshotPin("procedure_effects", "db", "effects", oldToken, first);
            reopenedPins.validateSnapshotPin("procedure_effects", "db", "effects", oldToken, second);
            assertThat(reopenedSnapshots.listFilesAtSnapshot(oldToken)).extracting(SnapshotDataFile::path)
                    .containsExactlyInAnyOrderElementsOf(oldPaths);
            for (String path : replacedPaths) {
                assertThat(reopenedTable.fileIO().exists(new org.apache.paimon.fs.Path(path))).isTrue();
            }
            assertThat(rowsAtTag(reopenedTable, first, oldToken)).isEqualTo(Map.of(1L, "before", 2L, "retained"));
            reopenedPins.unpinSnapshot("procedure_effects", "db", "effects", oldToken, first);
            reopenedPins.validateSnapshotPin("procedure_effects", "db", "effects", oldToken, second);
            assertThat(rowsAtTag(reopenedTable, second, oldToken)).isEqualTo(Map.of(1L, "before", 2L, "retained"));
            reopenedPins.unpinSnapshot("procedure_effects", "db", "effects", oldToken, second);
            assertThatThrownBy(() -> reopenedSnapshots.listFilesAtSnapshot(oldToken))
                    .isInstanceOf(SnapshotExpiredException.class);
            reopenedPins.validateSnapshotPin("procedure_effects", "db", "effects", currentToken, replacement);
            assertThat(rows()).isEqualTo(Map.of(1L, "after", 2L, "retained", 3L, "new"));
        }
    }

    private Map<Long, String> rowsAtTag(FileStoreTable table, SnapshotPinOwner owner, String token) throws Exception {
        String tag = SnapshotPinTags.forSnapshot(owner.indexId(), owner.generation(), owner.attemptId(), token);
        return rows(table.copy(Map.of("scan.tag-name", tag)));
    }

    @Test
    void tagsPinTheRequestedSnapshotAndCanBeDeletedWithoutChangingRows() throws Exception {
        write(1, "before");
        long pinned = snapshotId();
        write(1, "after");

        metadata.executeProcedure(null, "create_tag", Map.of(
                "arg0", TABLE_NAME, "arg1", "pinned", "arg2", Long.toString(pinned), "arg3", "1 d"));

        var manager = freshTable().tagManager();
        assertThat(manager.tagExists("pinned")).isTrue();
        assertThat(manager.getOrThrow("pinned").id()).isEqualTo(pinned);
        assertThat(manager.getOrThrow("pinned").getTagTimeRetained()).isEqualTo(java.time.Duration.ofDays(1));
        assertThat(rows()).containsExactlyEntriesOf(Map.of(1L, "after"));

        metadata.executeProcedure(null, "delete_tag", Map.of("arg0", TABLE_NAME, "arg1", "pinned"));

        assertThat(freshTable().tagManager().tagExists("pinned")).isFalse();
        assertThat(rows()).containsExactlyEntriesOf(Map.of(1L, "after"));
    }

    @Test
    void rollbackToTagRestoresThePinnedRowsForAReopenedCatalog() throws Exception {
        write(1, "before");
        metadata.executeProcedure(null, "create_tag", Map.of("arg0", TABLE_NAME, "arg1", "baseline"));
        long pinned = snapshotId();
        write(1, "after");
        write(2, "new-row");
        assertThat(rows()).hasSize(2);

        metadata.executeProcedure(null, "rollback_to", Map.of("arg0", TABLE_NAME, "arg1", "baseline"));

        catalog.close();
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        assertThat(snapshotId()).isEqualTo(pinned);
        assertThat(rows()).containsExactlyEntriesOf(Map.of(1L, "before"));
    }

    @Test
    void branchesAreCreatedAndDeletedWithoutChangingMainRows() throws Exception {
        write(1, "main");
        long before = snapshotId();

        metadata.executeProcedure(null, "create_branch", Map.of("arg0", TABLE_NAME, "arg1", "review"));

        assertThat(freshTable().branchManager().branches()).contains("review");
        assertThat(snapshotId()).isEqualTo(before);
        assertThat(rows()).containsExactlyEntriesOf(Map.of(1L, "main"));

        metadata.executeProcedure(null, "delete_branch", Map.of("arg0", TABLE_NAME, "arg1", "review"));

        assertThat(freshTable().branchManager().branches()).doesNotContain("review");
        assertThat(snapshotId()).isEqualTo(before);
        assertThat(rows()).containsExactlyEntriesOf(Map.of(1L, "main"));
    }

    /**
     * A branch procedure must not reach the SDK with a name it resolves to the default branch, which
     * retained publication pins the table to, or to an empty path segment.
     */
    @Test
    void branchProceduresRejectEmptyAndDefaultBranchNames() throws Exception {
        write(1, "main");
        long before = snapshotId();

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> metadata.executeProcedure(null,
                "create_branch", Map.of("arg0", TABLE_NAME, "arg1", " ")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Branch name is required");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> metadata.executeProcedure(null,
                "delete_branch", Map.of("arg0", TABLE_NAME, "arg1", "main")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not a user-managed branch");

        assertThat(freshTable().branchManager().branches()).doesNotContain(" ", "main");
        assertThat(snapshotId()).isEqualTo(before);
        assertThat(rows()).containsExactlyEntriesOf(Map.of(1L, "main"));
    }

    @Test
    void orphanCleanupDeletesOldUnreferencedFilesAndPreservesLiveData() throws Exception {
        write(1, "live");
        long before = snapshotId();
        Path root = Path.of(freshTable().location().toUri());
        Path orphan = root.resolve("bucket-0/unreferenced.parquet");
        Files.createDirectories(orphan.getParent());
        Files.writeString(orphan, "unreferenced");
        Files.setLastModifiedTime(orphan, FileTime.fromMillis(0L));

        var result = metadata.executeProcedure(null, "remove_orphan_files", Map.of(
                "arg0", TABLE_NAME, "arg1", Long.toString(System.currentTimeMillis() - 25L * 3_600_000L)));

        assertThat(result.get(0).getLong("deleted_file_count")).isGreaterThanOrEqualTo(1L);
        assertThat(orphan).doesNotExist();
        assertThat(snapshotId()).isEqualTo(before);
        assertThat(rows()).containsExactlyEntriesOf(Map.of(1L, "live"));
    }

    @Test
    void rejectedProceduresAreNotAdvertisedAndLeaveDurableStateUnchanged() throws Exception {
        write(1, "live");
        long before = snapshotId();
        var advertised = metadata.listTableProcedures().stream().map(procedure -> procedure.name()).toList();
        assertThat(advertised).containsExactlyInAnyOrder(
                "compact", "expire_snapshots", "remove_orphan_files", "create_tag",
                "delete_tag", "rollback_to", "create_branch", "delete_branch");

        for (String procedure : List.of(
                "merge_branch", "repair", "rewrite_file_index", "reset_consumer", "rescale_bucket")) {
            assertThatThrownBy(() -> metadata.executeProcedure(null, procedure,
                    Map.of("arg0", TABLE_NAME, "arg1", "review")))
                    .as(procedure).isInstanceOf(ConnectorException.class).hasMessageContaining("not implemented");
            assertThat(snapshotId()).as(procedure).isEqualTo(before);
            assertThat(freshTable().branchManager().branches()).as(procedure).doesNotContain("review");
            assertThat(rows()).as(procedure).containsExactlyEntriesOf(Map.of(1L, "live"));
        }
    }

    private FileStoreTable unbucketed(Identifier id) throws Exception {
        catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .column("region", DataTypes.STRING()).partitionKeys("region")
                .option("bucket", "-1").option("file.format", "parquet")
                .option("compaction.min.file-num", "2")
                .option("compaction.file-num-limit", "5")
                .option("manifest.merge-min-count", "1000").build(), false);
        return reload(id);
    }

    private FileStoreTable reload(Identifier id) throws Exception {
        catalog.invalidateTable(id);
        return (FileStoreTable) catalog.getTable(id);
    }

    private void appendHistorical(FileStoreTable table, long id, String value, String region) throws Exception {
        var builder = table.copy(Map.of("write-only", "true")).newBatchWriteBuilder();
        try (var write = builder.newWrite(); var commit = builder.newCommit()) {
            write.write(GenericRow.of(id, BinaryString.fromString(value), BinaryString.fromString(region)));
            commit.commit(write.prepareCommit());
        }
    }

    private void appendUnbucketed(FileStoreTable table, long id, String region) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var write = builder.newWrite(); var commit = builder.newCommit()) {
            write.write(GenericRow.of(id, BinaryString.fromString(region)));
            commit.commit(write.prepareCommit());
        }
    }

    private FileStoreTable freshTable() throws Exception {
        catalog.invalidateTable(TABLE_ID);
        return (FileStoreTable) catalog.getTable(TABLE_ID);
    }

    private long snapshotId() throws Exception {
        return freshTable().snapshotManager().latestSnapshotId();
    }

    private void write(long id, String value) throws Exception {
        var builder = freshTable().newBatchWriteBuilder();
        try (var write = builder.newWrite(); var commit = builder.newCommit()) {
            write.write(GenericRow.of(id, BinaryString.fromString(value)));
            commit.commit(write.prepareCommit());
        }
    }

    private Map<Long, String> rows() throws Exception {
        return rows(freshTable());
    }

    private Map<Long, String> rows(org.apache.paimon.table.Table table) throws Exception {
        var builder = table.newReadBuilder();
        Map<Long, String> result = new HashMap<>();
        try (var iterator = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (iterator.hasNext()) {
                var row = iterator.next();
                assertThat(result.put(row.getLong(0), row.getString(1).toString())).isNull();
            }
        }
        return result;
    }
}
