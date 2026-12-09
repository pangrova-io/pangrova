package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PostponeUtils;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual SDK fixed-bucket data inside a postpone-layout table, not the raw postpone routing phase. */
class PaimonPostponeFixedCompactionTest {
    private static final Identifier TABLE = Identifier.create("db", "postpone_fixed");

    @TempDir Path warehouse;

    @Test
    void compactsCurrentResolvedPostponePartitionsWithTheirOriginalBucketCounts() throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).column("region", DataTypes.STRING())
                    .partitionKeys("region").primaryKey("region", "id").option("bucket", "-2")
                    .option(CoreOptions.POSTPONE_BATCH_WRITE_FIXED_BUCKET.key(), "true")
                    .option("compaction.min.file-num", "2").build(), false);
            exercise(catalog);
        }
    }

    @Test
    void closesWriterWindowsInsideEachResolvedLayoutBeforeOneOriginalCommit() throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).column("region", DataTypes.STRING())
                    .partitionKeys("region").primaryKey("region", "id").option("bucket", "-2")
                    .option(CoreOptions.POSTPONE_BATCH_WRITE_FIXED_BUCKET.key(), "true")
                    .option(CoreOptions.WRITE_MAX_WRITERS_TO_SPILL.key(), "1")
                    .option("compaction.min.file-num", "2").build(), false);
            exerciseWriterWindows(catalog, warehouse);
        }
    }

    private static void exerciseWriterWindows(Catalog catalog, Path scratch) throws Exception {
        Map<Long, String> expected = new HashMap<>();
        for (long id = 1; id <= 6; id++) {
            String region = "region-" + id;
            int total = id <= 3 ? 2 : 3;
            append(reload(catalog), id, "before-" + id, region, total);
            append(reload(catalog), id, "current-" + id, region, total);
            expected.put(id, "current-" + id);
        }
        var current = reload(catalog);
        var parent = current.latestSnapshot().orElseThrow();
        assertThat(current.coreOptions().writeMaxWritersToSpill()).isEqualTo(1);
        var officialGroups = PostponeUtils.getLevel0Buckets(current, parent.id());
        assertThat(officialGroups).extracting(PostponeUtils.CompactBucket::totalBuckets)
                .containsExactlyInAnyOrder(2, 2, 2, 3, 3, 3);
        var ordered = plannedGroups(current, parent, scratch);
        assertThat(ordered).containsExactlyInAnyOrderElementsOf(officialGroups);
        assertThat(ordered).extracting(PostponeUtils.CompactBucket::totalBuckets)
                .containsExactly(2, 2, 2, 3, 3, 3);
        assertThat(plannedGroups(reload(catalog), parent, scratch)).isEqualTo(ordered);
        assertThat(PostponeUtils.getPostponeRowCounts(current, parent.id())).isEmpty();
        assertThat(rows(current)).isEqualTo(expected);

        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(current, parent).token());
        var metadata = new PaimonMetadata(catalog, "postpone_fixture", new PaimonSplitRegistry());
        var result = metadata.executeCompaction(null, Map.of("arg0", "db.postpone_fixed"), run).get(0);
        var after = reload(catalog);
        var compacted = after.latestSnapshot().orElseThrow();
        assertThat(result.getString("compaction_observation")).isEqualTo("COMMITTED");
        assertThat(result.getLong("planned_buckets")).isEqualTo(6);
        assertThat(result.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
        assertThat(result.getLong("files_compacted")).isGreaterThanOrEqualTo(12L);
        assertThat(result.getLong("files_produced")).isEqualTo(6);
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(parent.id()))))).isEqualTo(expected);
        assertThat(rows(after)).isEqualTo(expected);
        assertThat(PostponeUtils.getKnownNumBuckets(after, compacted.id()).values())
                .containsExactlyInAnyOrder(2, 2, 2, 3, 3, 3);

        assertThat(plannedGroups(after, compacted, scratch))
                .containsExactlyInAnyOrderElementsOf(PostponeUtils.getLevel0Buckets(after, compacted.id()));
        append(after, 7, "later", "later", 3);
        var laterHead = reload(catalog);
        var later = laterHead.latestSnapshot().orElseThrow();
        var laterOfficial = PostponeUtils.getLevel0Buckets(laterHead, later.id());
        assertThat(laterOfficial).hasSize(1);
        assertThat(plannedGroups(laterHead, later, scratch)).containsExactlyInAnyOrderElementsOf(laterOfficial);
        var replay = new PaimonMetadata(catalog, "postpone_fixture", new PaimonSplitRegistry())
                .executeCompaction(null, Map.of("arg0", "db.postpone_fixed"), run).get(0);
        assertThat(replay.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
        assertThat(replay.getLong("planned_buckets")).isEqualTo(result.getLong("planned_buckets"));
        assertThat(replay.getLong("files_compacted")).isEqualTo(result.getLong("files_compacted"));
        assertThat(replay.getLong("files_produced")).isEqualTo(result.getLong("files_produced"));
        assertThat(reload(catalog).latestSnapshot().orElseThrow().uuid()).isEqualTo(later.uuid());
    }

    private static List<PostponeUtils.CompactBucket> plannedGroups(FileStoreTable table,
            org.apache.paimon.Snapshot source, Path scratch) throws Exception {
        var result = new ArrayList<PostponeUtils.CompactBucket>();
        try (var plan = PaimonCompactionBucketPlan.openResolvedPostpone(table, source, scratch.toString())) {
            for (var group = plan.next(); group != null; group = plan.next()) {
                result.add(new PostponeUtils.CompactBucket(group.partition().copy(), group.bucket(),
                        group.totalBuckets()));
            }
        }
        return result;
    }

    private static void exercise(Catalog catalog) throws Exception {
        assertThat(reload(catalog).bucketMode()).isEqualTo(BucketMode.POSTPONE_MODE);
        append(reload(catalog), 1, "east-before", "east", 2);
        var initial = reload(catalog).latestSnapshot().orElseThrow();
        append(reload(catalog), 1, "east-current", "east", 2);
        append(reload(catalog), 2, "west-before", "west", 3);
        append(reload(catalog), 2, "west-current", "west", 3);
        var expected = Map.of(1L, "east-current", 2L, "west-current");
        assertThat(rows(reload(catalog))).isEqualTo(expected);
        catalog.alterTable(TABLE, SchemaChange.setOption("scan.snapshot-id", Long.toString(initial.id())), false);
        FileStoreTable current = reload(catalog);
        var parent = current.latestSnapshot().orElseThrow();
        assertThat(PostponeUtils.getKnownNumBuckets(current, parent.id()).values()).containsExactlyInAnyOrder(2, 3);
        assertThat(PostponeUtils.getLevel0Buckets(current, parent.id()))
                .extracting(PostponeUtils.CompactBucket::totalBuckets).containsExactlyInAnyOrder(2, 3);
        assertThat(PostponeUtils.getPostponeRowCounts(current, parent.id())).isEmpty();
        assertThat(rows(current)).isEqualTo(Map.of(1L, "east-before"));
        assertThat(rows(current.copy(Map.of("scan.snapshot-id", Long.toString(parent.id()))))).isEqualTo(expected);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(current, parent).token());
        var metadata = new PaimonMetadata(catalog, "postpone_fixture", new PaimonSplitRegistry());
        var result = metadata.executeCompaction(null, Map.of("arg0", "db.postpone_fixed"), run).get(0);

        FileStoreTable after = reload(catalog);
        var compacted = after.latestSnapshot().orElseThrow();
        assertThat(result.getString("compaction_observation")).isEqualTo("COMMITTED");
        assertThat(result.getLong("planned_buckets")).isEqualTo(2L);
        assertThat(result.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
        assertThat(result.getLong("files_compacted")).isGreaterThanOrEqualTo(4L);
        assertThat(result.getLong("files_produced")).isEqualTo(2L);
        assertThat(rows(after)).isEqualTo(Map.of(1L, "east-before"));
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(parent.id()))))).isEqualTo(expected);
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(compacted.id()))))).isEqualTo(expected);
        assertThat(PostponeUtils.getKnownNumBuckets(after, compacted.id()).values()).containsExactlyInAnyOrder(2, 3);

        append(after, 3, "north-current", "north", 2);
        var later = reload(catalog).latestSnapshot().orElseThrow();
        var replay = new PaimonMetadata(catalog, "postpone_fixture", new PaimonSplitRegistry())
                .executeCompaction(null, Map.of("arg0", "db.postpone_fixed"), run).get(0);
        assertThat(replay.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
        assertThat(replay.getLong("files_compacted")).isEqualTo(result.getLong("files_compacted"));
        assertThat(replay.getLong("files_produced")).isEqualTo(result.getLong("files_produced"));
        assertThat(replay.getLong("planned_buckets")).isEqualTo(result.getLong("planned_buckets"));
        assertThat(reload(catalog).latestSnapshot().orElseThrow().uuid()).isEqualTo(later.uuid());
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static void append(FileStoreTable table, long id, String value, String region, int total) throws Exception {
        var row = GenericRow.of(id, BinaryString.fromString(value), BinaryString.fromString(region));
        var extractor = table.createRowKeyExtractor();
        extractor.setRecord(row);
        var partition = extractor.partition();
        var router = PostponeUtils.createPostponeBucketRouter(table, Map.of(partition.copy(), total));
        var builder = table.newPostponeFixedBucketWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.writeAndReturn(row, router.bucket(partition, row), total);
            commit.commit(writer.prepareCommit());
        }
    }

    private static Map<Long, String> rows(FileStoreTable table) throws Exception {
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
