package org.pangrova.testing.integration.catalog;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.PartitionValue;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceProvider;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary scoped SDK materialization source proofs, not Native refresh or public publication qualification. */
@Isolated
class IcebergOrdinaryMaterializationSdkWireTest {
    private static final TableIdentifier ID = TableIdentifier.of("db", "items");
    private static final SchemaTableName TABLE = new SchemaTableName("db", "items");
    private static final SourceRef SOURCE = new SourceRef("iceberg", "lake", "db", "items");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()),
            Types.NestedField.required(3, "amount", Types.LongType.get()));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }

        @Override
        public String getUser() { return "fixture"; }

        @Override
        public Optional<String> getCatalog() { return Optional.of("lake"); }

        @Override
        public Optional<String> getSchema() { return Optional.of("db"); }

        @Override
        public Map<String, String> getProperties() { return Map.of("tenant_id", "fixture"); }
    };

    @TempDir Path directory;

    @Test
    @Timeout(180)
    void ordinaryS3AppendProofReopensOriginalEndpoints() throws Exception {
        exerciseS3(MigratedPostgres.create(), directory, ChangeSetMode.APPEND_ONLY);
    }

    @Test
    @Timeout(180)
    void ordinaryOssV1AppendProofReopensOriginalEndpoints() throws Exception {
        exerciseOss(MigratedPostgres.create(), directory, ChangeSetMode.APPEND_ONLY);
    }

    @Test
    @Timeout(180)
    void ordinaryS3PartitionReplaceProofReopensOriginalEndpoints() throws Exception {
        exerciseS3(MigratedPostgres.create(), directory, ChangeSetMode.PARTITION_REPLACE);
    }

    @Test
    @Timeout(180)
    void ordinaryOssV1PartitionReplaceProofReopensOriginalEndpoints() throws Exception {
        exerciseOss(MigratedPostgres.create(), directory, ChangeSetMode.PARTITION_REPLACE);
    }

    static void exerciseS3(DataSource db, Path directory, ChangeSetMode mode) throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", fixture -> {
            fixture.wire().allowOrdinaryCurrentReads("warehouse/db/items/");
            exercise(config(db, fixture.wire().endpoint(), "s3", "us-west-1"), mode);
            assertThat(fixture.wire().requests().stream()
                    .filter(request -> request.path().contains("/warehouse/db/items/")))
                    .isNotEmpty().allSatisfy(request ->
                            assertThat(request.authorization()).startsWith("AWS4-HMAC-SHA256 "));
        });
    }

    static void exerciseOss(DataSource db, Path directory, ChangeSetMode mode) throws Exception {
        IcebergOrdinaryOssV1WireFixture.exercise(directory, "/fixture-bucket/warehouse/db/items/", fixture -> {
            exercise(config(db, fixture.endpoint(), "oss", "cn-hangzhou"), mode);
            assertThat(fixture.requests()).isNotEmpty().allSatisfy(request ->
                    assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256"));
        });
    }

    private static void exercise(Map<String, String> properties, ChangeSetMode mode) throws Exception {
        PinnedSource from;
        PinnedSource to;
        ChangeSetPlan plan;
        long before;
        long target;
        var connector = new IcebergConnectorFactory().create("lake", properties, Optional::empty);
        try {
            var metadata = (IcebergMetadata) connector.getMetadata(SESSION);
            var provider = connector.getMaterializationSourceProvider().orElseThrow();
            metadata.createSchema(SESSION, "db", Map.of());
            var table = metadata.catalog().createTable(ID, SCHEMA,
                    mode == ChangeSetMode.APPEND_ONLY ? PartitionSpec.unpartitioned()
                            : PartitionSpec.builderFor(SCHEMA).identity("region").build(),
                    Map.of(TableProperties.FORMAT_VERSION, "2"));
            assertThat(provider.capabilities(SOURCE).supports(mode)).isTrue();
            var base = createBase(table, mode);
            before = table.currentSnapshot().snapshotId();
            from = pin(metadata, provider, before, "from-fixture");
            change(table, mode, base);
            target = table.currentSnapshot().snapshotId();
            to = pin(metadata, provider, target, "to-fixture");
            plan = provider.changeSet(from, to, mode);
            verify(provider, from, to, plan, before, target);
        } finally {
            connector.shutdown();
        }

        var successor = new IcebergConnectorFactory().create("lake", properties, Optional::empty);
        try {
            var provider = successor.getMaterializationSourceProvider().orElseThrow();
            var table = ((IcebergMetadata) successor.getMetadata(SESSION)).catalog().loadTable(ID);
            verify(provider, from, to, plan, before, target);
            var reopened = provider.changeSet(from, to, mode);
            assertThat(reopened.planFingerprint()).isEqualTo(plan.planFingerprint());
            assertThat(reopened.changedPartitions()).isEqualTo(plan.changedPartitions());
            verifyRows(table, plan, before, target);
            provider.unpin(from);
            provider.unpin(to);
        } finally {
            successor.shutdown();
        }
    }

    private static PinnedSource pin(IcebergMetadata metadata, SourceProvider provider, long snapshot,
            String owner) {
        var handle = (IcebergTableHandle) metadata.getPhysicalTableHandle(SESSION, TABLE);
        var selected = metadata.bindRead(SESSION, handle.withSnapshotId(snapshot));
        var description = provider.describeExactSelected(SOURCE, "fixture", selected, "same-policy");
        assertThat(provider.recognizesExactReadToken(description)).isTrue();
        return provider.pin(SOURCE, "fixture", description, owner);
    }

    private static void verify(SourceProvider provider, PinnedSource from, PinnedSource to, ChangeSetPlan plan,
            long before, long target) {
        assertThat(provider.resolveExactSnapshot(from).snapshotId()).hasValue(before);
        assertThat(provider.resolveExactSnapshot(to).snapshotId()).hasValue(target);
        var proof = provider.verify(from, to, plan);
        assertThat(proof.complete()).isTrue();
        assertThat(proof.fromToken()).isEqualTo(from.snapshot().snapshotToken());
        assertThat(proof.toToken()).isEqualTo(to.snapshot().snapshotToken());
    }

    private static List<DataFile> createBase(Table table, ChangeSetMode mode) throws IOException {
        if (mode == ChangeSetMode.APPEND_ONLY) {
            var initial = write(table, List.of(new Row(1, "eu", 4), new Row(1, "eu", 4)));
            table.newAppend().appendFile(initial).commit();
            return List.of(initial);
        }
        var eu = write(table, List.of(new Row(1, "eu", 4)));
        var us = write(table, List.of(new Row(2, "us", 7)));
        var apac = write(table, List.of(new Row(3, "apac", 9), new Row(3, "apac", 9)));
        table.newAppend().appendFile(eu).appendFile(us).appendFile(apac).commit();
        return List.of(eu, us, apac);
    }

    private static void change(Table table, ChangeSetMode mode, List<DataFile> base) throws IOException {
        if (mode == ChangeSetMode.APPEND_ONLY) {
            table.newAppend().appendFile(write(table, List.of(new Row(2, "us", 7), new Row(3, "eu", 5)))).commit();
            table.newAppend().appendFile(write(table, List.of(new Row(4, "africa", 8)))).commit();
            table.newAppend().appendFile(write(table, List.of(new Row(5, "apac", 11)))).commit();
            return;
        }
        var updated = write(table, List.of(new Row(1, "eu", 5)));
        table.newOverwrite().deleteFile(base.get(0)).deleteFile(base.get(1)).addFile(updated).commit();
        table.newAppend().appendFile(write(table, List.of(new Row(4, "africa", 11)))).commit();
        table.newOverwrite().deleteFile(updated)
                .addFile(write(table, List.of(new Row(1, "eu", 6)))).commit();
    }

    private static void verifyRows(Table table, ChangeSetPlan plan, long before, long target) throws IOException {
        var base = rows(table, before);
        var current = rows(table, target);
        if (plan.mode() == ChangeSetMode.APPEND_ONLY) {
            var expected = new ArrayList<>(base);
            expected.addAll(readAppend(table, table.newIncrementalAppendScan().fromSnapshotExclusive(before)
                    .toSnapshot(target).planFiles()));
            assertThat(expected).containsExactlyInAnyOrderElementsOf(current);
            assertThat(current).containsExactlyInAnyOrder(new Row(1, "eu", 4), new Row(1, "eu", 4),
                    new Row(2, "us", 7), new Row(3, "eu", 5), new Row(4, "africa", 8), new Row(5, "apac", 11));
            return;
        }
        var changed = plan.changedPartitions().stream().flatMap(partition -> partition.values().stream())
                .map(PartitionValue::literal).collect(Collectors.toSet());
        assertThat(changed).containsExactlyInAnyOrder("'eu'", "'us'", "'africa'");
        List<Row> expected = new ArrayList<>(base.stream()
                .filter(row -> !changed.contains("'" + row.region() + "'")).toList());
        expected.addAll(current.stream().filter(row -> changed.contains("'" + row.region() + "'")).toList());
        assertThat(expected).containsExactlyInAnyOrderElementsOf(current);
        assertThat(current).containsExactlyInAnyOrder(new Row(1, "eu", 6), new Row(4, "africa", 11),
                new Row(3, "apac", 9), new Row(3, "apac", 9));
    }

    private static List<Row> rows(Table table, long snapshot) throws IOException {
        var result = new ArrayList<Row>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            records.forEach(record -> result.add(row(record)));
        }
        return result;
    }

    private static List<Row> readAppend(Table table, CloseableIterable<FileScanTask> tasks) throws IOException {
        var result = new ArrayList<Row>();
        try (tasks) {
            for (FileScanTask task : tasks) {
                assertThat(task.deletes()).isEmpty();
                try (CloseableIterable<Record> records = Parquet.read(table.io().newInputFile(task.file().path().toString())).project(SCHEMA)
                        .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(SCHEMA, fileSchema))
                        .build()) {
                    records.forEach(record -> result.add(row(record)));
                }
            }
        }
        return result;
    }

    private static DataFile write(Table table, List<Row> rows) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var builder = Parquet.writeData(output).schema(SCHEMA).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec());
        if (table.spec().isPartitioned()) {
            var key = new PartitionKey(table.spec(), SCHEMA);
            key.partition(record(rows.get(0)));
            builder.withPartition(key);
        }
        var writer = builder.build();
        try (writer) {
            for (var row : rows) writer.write(record(row));
        }
        return writer.toDataFile();
    }

    private static Record record(Row row) {
        var record = GenericRecord.create(SCHEMA);
        record.setField("id", row.id());
        record.setField("region", row.region());
        record.setField("amount", row.amount());
        return record;
    }

    private static Row row(Record record) {
        return new Row(((Number) record.getField("id")).longValue(), record.getField("region").toString(),
                ((Number) record.getField("amount")).longValue());
    }

    private record Row(long id, String region, long amount) {}

    private static Map<String, String> config(DataSource db, String endpoint, String scheme, String region)
            throws Exception {
        String prefix = "native.storage." + scheme + ".";
        var properties = new HashMap<>(Map.ofEntries(
                Map.entry("type", "jdbc"), Map.entry("warehouse", scheme + "://fixture-bucket/warehouse"),
                Map.entry(prefix + "endpoint", endpoint),
                Map.entry(prefix + "region", region),
                Map.entry(prefix + "path-style-access", "true"),
                Map.entry(prefix + "tls-enabled", "true"),
                Map.entry(prefix + "access-key", "fixture"),
                Map.entry(prefix + "secret-key", "fixture")));
        try (var connection = db.getConnection()) {
            properties.put("uri", connection.getMetaData().getURL().split("\\?", 2)[0]);
            properties.put("jdbc.user", connection.getMetaData().getUserName());
            properties.put("jdbc.schema-version", "V1");
            properties.put("jdbc.currentSchema", connection.getSchema());
            if (db instanceof PGSimpleDataSource pg && pg.getPassword() != null) {
                properties.put("jdbc.password", pg.getPassword());
            }
        }
        return Map.copyOf(properties);
    }
}
