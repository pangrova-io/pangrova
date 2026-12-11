package org.pangrova.testing.integration.e2e.connector;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.index.HashBucketAssigner;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PostponeUtils;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.DynamicBucketRowKeyExtractor;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Ordinary SQL rejects unqualified bucket writing and reads official bucket layouts through Native. */
class PaimonBucketModeTest extends SqlE2ETestBase {
    private static final String CATALOG = "paimon_catalog";
    private static final String SCHEMA = "default";

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.paimon(CATALOG, SCHEMA, paimonWarehouse().toString()));
    }

    @ParameterizedTest
    @CsvSource({"-1,HASH_DYNAMIC", "-2,POSTPONE_MODE"})
    void unqualifiedSqlWriterLeavesTheOfficialEmptyTableUnchanged(int bucketMode, String expectedMode)
            throws Exception {
        var identifier = unique("unqualified");
        sqlRunner.executeDdl("CREATE TABLE " + qualified(identifier)
                + " (id BIGINT, name VARCHAR, PRIMARY KEY (id) NOT ENFORCED)"
                + " TBLPROPERTIES ('bucket' = '" + bucketMode + "', 'file.format' = 'parquet')");
        try (var catalog = openSdkCatalog()) {
            var initial = reload(catalog, identifier);
            assertThat(initial.bucketMode().name()).isEqualTo(expectedMode);
            assertThat(initial.latestSnapshot()).isEmpty();
            var files = files(initial);
            assertThatThrownBy(() -> sqlRunner.execute(
                    "INSERT INTO " + qualified(identifier) + " (id, name) VALUES (1, 'unqualified')"))
                    .hasMessageContaining(expectedMode)
                    .hasMessageContaining("independent qualified bucket writer");
            var current = reload(catalog, identifier);
            assertThat(current.latestSnapshot()).isEmpty();
            assertThat(files(current)).isEqualTo(files);
        }
    }

    @Test
    void nativeReadsAnOfficialMultiBucketDynamicSnapshot() throws Exception {
        var identifier = unique("dynamic");
        try (var catalog = openSdkCatalog()) {
            createSdkTable(catalog, identifier, "-1");
            var table = reload(catalog, identifier);
            int target = 4;
            String user = "sdk-" + UUID.randomUUID();
            var extractor = new DynamicBucketRowKeyExtractor(table.schema());
            var assigner = new HashBucketAssigner(table.snapshotManager(), user, table.store().newIndexFileHandler(),
                    1, 1, 0, target, 16);
            var buckets = new HashSet<Integer>();
            try (var io = new IOManagerImpl(paimonWarehouse().resolve(user).toString());
                    var writer = table.newWrite(user); var commit = table.newCommit(user)) {
                writer.withIOManager(io);
                for (long id = 1; id <= 24; id++) {
                    var row = item(id, "dynamic-" + id);
                    extractor.setRecord(row);
                    int bucket = assigner.assign(extractor.partition(), extractor.trimmedPrimaryKey().hashCode());
                    buckets.add(bucket);
                    writer.write(row, bucket);
                }
                var messages = writer.prepareCommit();
                assigner.prepareCommit(BatchWriteBuilder.COMMIT_IDENTIFIER);
                commit.commit(messages);
            }
            assertThat(buckets).hasSizeGreaterThan(1);
            assertThat(reload(catalog, identifier).latestSnapshot().orElseThrow().indexManifest()).isNotNull();
            var rows = sqlRunner.execute("SELECT id, name FROM " + qualified(identifier) + " ORDER BY id");
            assertThat(rows).hasSize(24);
            for (int i = 0; i < rows.size(); i++) {
                assertThat(rows.get(i).getLong("id")).isEqualTo(i + 1L);
                assertThat(rows.get(i).getString("name")).isEqualTo("dynamic-" + (i + 1));
            }
        }
    }

    @Test
    void officialPostponeFilesBecomeVisibleOnlyAfterSqlCompaction() throws Exception {
        var identifier = unique("postpone");
        try (var catalog = openSdkCatalog()) {
            createSdkTable(catalog, identifier, "-2");
            appendFixed(reload(catalog, identifier), postponeItem(1, "fixed", 1));
            var table = reload(catalog, identifier);
            var writerBuilder = table.newBatchWriteBuilder();
            try (var writer = writerBuilder.newWrite(); var commit = writerBuilder.newCommit()) {
                writer.write(postponeItem(1, "updated", 2));
                writer.write(postponeItem(2, "new", 1));
                commit.commit(writer.prepareCommit());
            }
            var raw = reload(catalog, identifier);
            var parent = raw.latestSnapshot().orElseThrow();
            assertThat(PostponeUtils.getPostponeRowCounts(raw, parent.id()).values()).containsExactly(2L);
            var before = sqlRunner.execute("SELECT id, name FROM " + qualified(identifier) + " ORDER BY id");
            assertThat(before).hasSize(1);
            assertThat(before.get(0).getLong("id")).isEqualTo(1L);
            assertThat(before.get(0).getString("name")).isEqualTo("fixed");

            sqlRunner.execute("CALL " + CATALOG + ".sys.compact('" + SCHEMA + "." + identifier.getObjectName() + "')");

            var current = reload(catalog, identifier);
            var compacted = current.latestSnapshot().orElseThrow();
            assertThat(compacted.id()).isEqualTo(parent.id() + 1);
            assertThat(compacted.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
            assertThat(PostponeUtils.getPostponeRowCounts(current, compacted.id())).isEmpty();
            var after = sqlRunner.execute("SELECT id, name FROM " + qualified(identifier) + " ORDER BY id");
            assertThat(after).hasSize(2);
            assertThat(after.get(0).getLong("id")).isEqualTo(1L);
            assertThat(after.get(0).getString("name")).isEqualTo("updated");
            assertThat(after.get(1).getLong("id")).isEqualTo(2L);
            assertThat(after.get(1).getString("name")).isEqualTo("new");
        }
    }

    private static void appendFixed(FileStoreTable table, GenericRow row) throws Exception {
        var extractor = table.createRowKeyExtractor();
        extractor.setRecord(row);
        var partition = extractor.partition().copy();
        int bucketCount = 2;
        var router = PostponeUtils.createPostponeBucketRouter(table, Map.of(partition, bucketCount));
        var builder = table.newPostponeFixedBucketWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.writeAndReturn(row, router.bucket(partition, row), bucketCount);
            commit.commit(writer.prepareCommit());
        }
    }

    private static Catalog openSdkCatalog() throws Exception {
        var options = new Options();
        options.setString("warehouse", paimonWarehouse().toString());
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private static void createSdkTable(Catalog catalog, Identifier identifier, String bucket) throws Exception {
        catalog.createDatabase(SCHEMA, true);
        var schema = Schema.newBuilder().column("id", DataTypes.BIGINT()).column("name", DataTypes.STRING())
                .primaryKey("id").option("bucket", bucket).option("file.format", "parquet")
                .option("compaction.min.file-num", "2");
        if ("-1".equals(bucket)) {
            schema.option("write-only", "true");
        } else {
            schema.column("seq", DataTypes.BIGINT()).option("sequence.field", "seq")
                    .option("postpone.default-bucket-num", "2");
        }
        catalog.createTable(identifier, schema.build(), false);
    }

    private static FileStoreTable reload(Catalog catalog, Identifier identifier) throws Exception {
        catalog.invalidateTable(identifier);
        return (FileStoreTable) catalog.getTable(identifier);
    }

    private static List<Path> files(FileStoreTable table) throws Exception {
        try (var files = Files.walk(Path.of(table.location().toUri()))) {
            return files.filter(Files::isRegularFile).sorted().toList();
        }
    }

    private static Identifier unique(String prefix) {
        return Identifier.create(SCHEMA, prefix + "_" + UUID.randomUUID().toString().replace("-", ""));
    }

    private static String qualified(Identifier identifier) {
        return CATALOG + "." + SCHEMA + "." + identifier.getObjectName();
    }

    private static GenericRow item(long id, String name) {
        return GenericRow.of(id, BinaryString.fromString(name));
    }

    private static GenericRow postponeItem(long id, String name, long sequence) {
        return GenericRow.of(id, BinaryString.fromString(name), sequence);
    }
}
