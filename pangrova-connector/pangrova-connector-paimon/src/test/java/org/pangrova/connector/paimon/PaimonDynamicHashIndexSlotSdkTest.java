package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.index.HashBucketAssigner;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.DynamicBucketRowKeyExtractor;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.apache.paimon.index.HashIndexFile.HASH_INDEX;
import static org.assertj.core.api.Assertions.assertThat;

/** SDK-only validation of selected hash-index slot names before any Pangrova authority is installed. */
class PaimonDynamicHashIndexSlotSdkTest {
    private static final int BUCKET_LIMIT = 16;
    private static final int TARGET_ROWS = 4;

    @TempDir Path directory;

    @Test
    void officialHashAssignerReopensOnlyPublishedExactHashSlotsAfterRelocation() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        var identifier = Identifier.create("db", "dynamic_slot");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(identifier, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).primaryKey("id").option("bucket", "-1")
                    .option("file.format", "parquet").option("write-only", "true").build(), false);
            var original = (FileStoreTable) catalog.getTable(identifier);
            var slots = new HashMap<Integer, String>();
            for (int bucket = 0; bucket < BUCKET_LIMIT; bucket++) {
                slots.put(bucket, "hash-" + UUID.randomUUID());
            }
            var assignments = writeOfficialFiles(original, slots);
            catalog.invalidateTable(identifier);
            var published = (FileStoreTable) catalog.getTable(identifier);
            var snapshot = published.latestSnapshot().orElseThrow();
            assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            var indexes = published.store().newIndexFileHandler().scan(snapshot, HASH_INDEX);
            assertThat(indexes).extracting(entry -> entry.bucket())
                    .containsExactlyInAnyOrderElementsOf(Set.copyOf(assignments.values()));
            for (var entry : indexes) {
                assertThat(entry.indexFile().fileName()).isEqualTo(slots.get(entry.bucket()));
            }

            var assigner = assigner(published, "reopen-" + UUID.randomUUID());
            var extractor = new DynamicBucketRowKeyExtractor(published.schema());
            var reads = assignments.entrySet().stream().sorted(Map.Entry.<Long, Integer>comparingByKey().reversed())
                    .toList();
            assertThat(reads.get(0).getValue()).isNotEqualTo(assignments.get(1L));
            for (var expected : reads) {
                extractor.setRecord(row(expected.getKey()));
                assertThat(assigner.assign(extractor.partition(), extractor.trimmedPrimaryKey().hashCode()))
                        .isEqualTo(expected.getValue());
            }
            assertThat(published.latestSnapshot().orElseThrow().uuid()).isEqualTo(snapshot.uuid());
        }
    }

    private Map<Long, Integer> writeOfficialFiles(FileStoreTable table, Map<Integer, String> slots) throws Exception {
        var assignments = new HashMap<Long, Integer>();
        String user = "official-" + UUID.randomUUID();
        var assigner = assigner(table, user);
        var extractor = new DynamicBucketRowKeyExtractor(table.schema());
        try (var io = new IOManagerImpl(directory.resolve(user).toString());
                var writer = table.newWrite(user); var commit = table.newCommit(user)) {
            writer.withIOManager(io);
            for (long id = 1; id <= 24; id++) {
                var row = row(id);
                extractor.setRecord(row);
                int bucket = assigner.assign(extractor.partition(), extractor.trimmedPrimaryKey().hashCode());
                assignments.put(id, bucket);
                writer.write(row, bucket);
            }
            var messages = writer.prepareCommit();
            assertThat(Set.copyOf(assignments.values())).hasSizeGreaterThan(1);
            assertThat(messages).hasSize(Set.copyOf(assignments.values()).size());
            var relocated = new ArrayList<CommitMessage>();
            for (var message : messages) {
                var authored = (CommitMessageImpl) message;
                relocated.add(relocateIndex(table, authored, slots.get(authored.bucket())));
            }
            assigner.prepareCommit(BatchWriteBuilder.COMMIT_IDENTIFIER);
            commit.commit(relocated);
        }
        return assignments;
    }

    private static CommitMessage relocateIndex(FileStoreTable table, CommitMessageImpl message, String slot)
            throws Exception {
        var data = message.newFilesIncrement();
        assertThat(slot).isNotNull();
        assertThat(data.newFiles()).isNotEmpty();
        assertThat(data.newIndexFiles()).hasSize(1);
        assertThat(data.deletedFiles()).isEmpty();
        assertThat(data.deletedIndexFiles()).isEmpty();
        assertThat(data.changelogFiles()).isEmpty();
        assertThat(message.compactIncrement().isEmpty()).isTrue();
        var old = data.newIndexFiles().get(0);
        assertThat(old.indexType()).isEqualTo(HASH_INDEX);
        assertThat(old.dvRanges()).isNull();
        assertThat(old.externalPath()).isNull();
        assertThat(old.globalIndexMeta()).isNull();
        var relocated = new IndexFileMeta(old.indexType(), slot, old.fileSize(), old.rowCount(), null, null, null);
        var paths = table.store().pathFactory().indexFileFactory(message.partition(), message.bucket());
        var before = Path.of(paths.toPath(old).toUri());
        var after = Path.of(paths.toPath(relocated).toUri());
        Files.copy(before, after);
        assertThat(Files.size(after)).isEqualTo(old.fileSize());
        assertThat(Files.mismatch(before, after)).isEqualTo(-1L);
        // Only this test's ephemeral SDK draft is removed to prove the original name cannot be consulted.
        Files.delete(before);
        var updated = new DataIncrement(data.newFiles(), data.deletedFiles(), data.changelogFiles(),
                List.of(relocated), data.deletedIndexFiles());
        return new CommitMessageImpl(message.partition(), message.bucket(), message.totalBuckets(),
                updated, message.compactIncrement(), message.checkFromSnapshot());
    }

    private static HashBucketAssigner assigner(FileStoreTable table, String user) {
        return new HashBucketAssigner(table.snapshotManager(), user, table.store().newIndexFileHandler(),
                1, 1, 0, TARGET_ROWS, BUCKET_LIMIT);
    }

    private static GenericRow row(long id) {
        return GenericRow.of(id, BinaryString.fromString("value-" + id));
    }
}
