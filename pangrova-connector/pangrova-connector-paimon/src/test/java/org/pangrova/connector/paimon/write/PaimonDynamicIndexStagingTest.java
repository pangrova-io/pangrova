package org.pangrova.connector.paimon.write;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.index.HashBucketAssigner;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.DynamicBucketRowKeyExtractor;
import org.apache.paimon.types.DataTypes;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.paimon.handle.PaimonTableHandleFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Preserves the real dynamic index custody coverage using the SDK's single-writer bucket assignment. */
class PaimonDynamicIndexStagingTest {
    @TempDir Path warehouse;

    @Test
    void independentOfficialDynamicIndexKeepsTheWholeStagedFragmentPending() throws Exception {
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        var identifier = Identifier.create("db", "dynamic_idx");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(identifier, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).primaryKey("id").option("bucket", "-1")
                    .option("file.format", "parquet").build(), false);
            var table = (FileStoreTable) catalog.getTable(identifier);
            var handle = PaimonTableHandleFactory.outputFromTable("db", "dynamic_idx", table);
            var staged = handle.stagedFileNames();
            var writing = table.copy(Map.of("write-only", "true", CoreOptions.DATA_FILE_PREFIX.key(),
                    staged.dataPrefix(), CoreOptions.CHANGELOG_FILE_PREFIX.key(), staged.changelogPrefix()));
            String user = "actual-sdk-" + UUID.randomUUID();
            var extractor = new DynamicBucketRowKeyExtractor(writing.schema());
            var assigner = new HashBucketAssigner(writing.snapshotManager(), user,
                    writing.store().newIndexFileHandler(), 1, 1, 0, 100, 16);
            var row = GenericRow.of(2L, BinaryString.fromString("keep"));
            extractor.setRecord(row);
            int bucket = assigner.assign(extractor.partition(), extractor.trimmedPrimaryKey().hashCode());
            try (var writer = writing.newWrite(user); var commit = writing.newCommit(user)) {
                writer.write(row, bucket);
                var messages = writer.prepareCommit();
                assigner.prepareCommit(BatchWriteBuilder.COMMIT_IDENTIFIER);
                var message = (CommitMessageImpl) messages.get(0);
                var indexes = message.newFilesIncrement().newIndexFiles();
                assertThat(indexes).hasSize(1);
                byte[] fragment = PaimonSdkWriteFragment.encode(table, handle, CommitEventType.APPEND, messages);
                var prepared = PaimonSdkWriteFragment.decode(fragment, handle);
                var observed = Path.of(java.net.URI.create(prepared.objects().get(0).uri()));
                var paths = table.store().pathFactory().indexFileFactory(message.partition(), message.bucket());
                var index = Path.of(paths.toPath(indexes.get(0)).toUri());
                assertThat(Files.isRegularFile(observed)).isTrue();
                assertThat(Files.isRegularFile(index)).isTrue();
                assertThat(PaimonObservedWriteStaging.reclaim(handle, List.of(fragment))).isFalse();
                assertThat(Files.isRegularFile(observed)).isTrue();
                assertThat(Files.isRegularFile(index)).isTrue();
                commit.commit(messages);
            }
            catalog.invalidateTable(identifier);
            var current = (FileStoreTable) catalog.getTable(identifier);
            var builder = current.newReadBuilder();
            try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                assertThat(reader.hasNext()).isTrue();
                var actual = reader.next();
                assertThat(actual.getLong(0)).isEqualTo(2L);
                assertThat(actual.getString(1).toString()).isEqualTo("keep");
                assertThat(reader.hasNext()).isFalse();
            }
        }
    }
}
