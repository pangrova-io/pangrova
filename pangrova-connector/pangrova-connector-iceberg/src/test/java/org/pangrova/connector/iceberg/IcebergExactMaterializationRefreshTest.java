package org.pangrova.connector.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.PartitionChange;
import org.pangrova.connector.api.materialization.PartitionValue;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;

/** Real Parquet rows and official Iceberg snapshot scans, not Native execution qualification. */
class IcebergExactMaterializationRefreshTest {
    private static final SourceRef SOURCE = new SourceRef("iceberg", "lake", "db", "items");
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()),
            Types.NestedField.required(3, "amount", Types.LongType.get()));

    @TempDir Path warehouse;

    @Test
    void appendProofPreservesExactHeldTokensAndMatchesFreshFullRows() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = catalog()) {
            Table table = table(catalog, PartitionSpec.unpartitioned());
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            DataFile initial = write(table, List.of(new Row(1, "eu", 4), new Row(1, "eu", 4)));
            table.newAppend().appendFile(initial).commit();
            long before = table.currentSnapshot().snapshotId();
            var from = pin(provider, table, before, "from-owner");

            table.newAppend().appendFile(write(table, List.of(new Row(2, "us", 7), new Row(3, "eu", 5)))).commit();
            table.newAppend().appendFile(write(table, List.of(new Row(4, "africa", 8)))).commit();
            table.newAppend().appendFile(write(table, List.of(new Row(5, "apac", 11)))).commit();
            long target = table.currentSnapshot().snapshotId();
            var to = pin(provider, table, target, "to-owner");
            var plan = provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY);
            var proof = provider.verify(from, to, plan);
            assertThat(proof.complete()).isTrue();
            assertThat(proof.fromToken()).isEqualTo(from.snapshot().snapshotToken());
            assertThat(proof.toToken()).isEqualTo(to.snapshot().snapshotToken());

            List<Row> incremental = read(table, table.newScan().useSnapshot(before).planFiles());
            incremental.addAll(read(table, table.newIncrementalAppendScan().fromSnapshotExclusive(before)
                    .toSnapshot(target).planFiles()));
            assertThat(incremental).containsExactlyInAnyOrderElementsOf(
                    read(table, table.newScan().useSnapshot(target).planFiles()));
            assertThat(incremental).containsExactlyInAnyOrder(new Row(1, "eu", 4), new Row(1, "eu", 4),
                    new Row(2, "us", 7), new Row(3, "eu", 5), new Row(4, "africa", 8), new Row(5, "apac", 11));

            provider.unpin(from);
            assertThat(table.snapshot(before)).isNotNull();
            assertThatThrownBy(() -> provider.verify(from, to, plan))
                    .isInstanceOf(MaterializationSourceException.class);
            provider.unpin(to);
        }
    }

    @Test
    void partitionReplacementMatchesFullRowsIncludingRemovedAndUnchangedPartitions() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = catalog()) {
            Table table = table(catalog, PartitionSpec.builderFor(SCHEMA).identity("region").build());
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            DataFile eu = write(table, List.of(new Row(1, "eu", 4)));
            DataFile us = write(table, List.of(new Row(2, "us", 7)));
            DataFile apac = write(table, List.of(new Row(3, "apac", 9), new Row(3, "apac", 9)));
            table.newAppend().appendFile(eu).appendFile(us).appendFile(apac).commit();
            long before = table.currentSnapshot().snapshotId();
            var from = pin(provider, table, before, "before-owner");
            DataFile updated = write(table, List.of(new Row(1, "eu", 5)));
            table.newOverwrite().deleteFile(eu).deleteFile(us).addFile(updated).commit();
            table.newAppend().appendFile(write(table, List.of(new Row(4, "africa", 11)))).commit();
            table.newOverwrite().deleteFile(updated)
                    .addFile(write(table, List.of(new Row(1, "eu", 6)))).commit();
            long target = table.currentSnapshot().snapshotId();
            var to = pin(provider, table, target, "target-owner");
            var plan = provider.changeSet(from, to, ChangeSetMode.PARTITION_REPLACE);
            assertThat(plan.changedPartitions()).containsExactlyInAnyOrder(
                    partition("eu"), partition("us"), partition("africa"));
            var proof = provider.verify(from, to, plan);
            assertThat(proof.complete()).isTrue();
            assertThat(proof.fromToken()).isEqualTo(from.snapshot().snapshotToken());
            assertThat(proof.toToken()).isEqualTo(to.snapshot().snapshotToken());

            var changed = plan.changedPartitions().stream().flatMap(partition -> partition.values().stream())
                    .map(PartitionValue::literal).collect(java.util.stream.Collectors.toSet());
            List<Row> incremental = new ArrayList<>(read(table, table.newScan().useSnapshot(before).planFiles())
                    .stream().filter(row -> !changed.contains("'" + row.region() + "'")).toList());
            incremental.addAll(read(table, table.newScan().useSnapshot(target).planFiles())
                    .stream().filter(row -> changed.contains("'" + row.region() + "'")).toList());
            assertThat(incremental).containsExactlyInAnyOrderElementsOf(
                    read(table, table.newScan().useSnapshot(target).planFiles()));
            assertThat(incremental).containsExactlyInAnyOrder(new Row(1, "eu", 6), new Row(4, "africa", 11),
                    new Row(3, "apac", 9), new Row(3, "apac", 9));

            table.refresh();
            table.updateSchema().addColumn("later", Types.StringType.get()).commit();
            assertThat(provider.verify(from, to, plan).complete()).isFalse();
            provider.unpin(from);
            provider.unpin(to);
        }
    }

    @Test
    void observesExactHistoricalSnapshotWithoutCreatingOrGrantingAnyHold() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = catalog()) {
            Table table = table(catalog, PartitionSpec.unpartitioned());
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            table.newAppend().appendFile(write(table, List.of(new Row(1, "eu", 4)))).commit();
            long before = table.currentSnapshot().snapshotId();
            var originallySelected = select(table, before);
            var expected = provider.describeExactSelected(SOURCE, "fixture", originallySelected, "same-policy");
            table.newAppend().appendFile(write(table, List.of(new Row(2, "us", 8)))).commit();
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(before);
            var refs = Map.copyOf(table.refs());
            String metadata = ((HasTableOperations) table).operations().current().metadataFileLocation();

            var read = provider.observeExactSnapshot(SOURCE, "fixture", expected);
            assertThat(read.snapshotId().orElseThrow()).isEqualTo(before);
            assertThat(read.sourceIdentity()).isEqualTo(originallySelected.sourceIdentity());
            assertThat(read.schemaIdentity()).isEqualTo(originallySelected.schemaIdentity());
            assertThat(read.physicalOwner()).isEqualTo(originallySelected.physicalOwner()).isPresent();
            assertThat(provider.describeExactSelected(SOURCE, "fixture", read, expected.policyFingerprint())
                    .snapshotToken()).isEqualTo(expected.snapshotToken());
            table.refresh();
            assertThat(table.refs()).isEqualTo(refs);
            assertThat(((HasTableOperations) table).operations().current().metadataFileLocation()).isEqualTo(metadata);

            // The actual read-only observation did not create an SDK tag. Even the exact original
            // owner cannot resolve a held endpoint until the ordinary provider acquisition succeeds.
            var owner = "original-retention-intent";
            var notHeld = new PinnedSource("fixture", SOURCE, expected, owner);
            assertThatThrownBy(() -> provider.resolveExactSnapshot(notHeld))
                    .isInstanceOf(MaterializationSourceException.class);
            var pinned = provider.pin(SOURCE, "fixture", expected, owner);
            var retained = provider.resolveExactSnapshot(pinned);
            assertThat(retained.sourceIdentity()).isEqualTo(read.sourceIdentity());
            assertThat(retained.physicalOwner()).isEqualTo(read.physicalOwner());
            assertThat(retained.schemaIdentity()).isEqualTo(read.schemaIdentity());
            provider.unpin(pinned);
            table.refresh();
            assertThat(table.refs()).isEqualTo(refs);
        }
    }

    @Test
    void observationRejectsLegacyNumericAndExpiredHistoryWithoutLatestSubstitution() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = catalog()) {
            Table table = table(catalog, PartitionSpec.unpartitioned());
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            table.newAppend().appendFile(write(table, List.of(new Row(1, "eu", 4)))).commit();
            long before = table.currentSnapshot().snapshotId();
            var expected = describeExact(provider, table, before);
            var numeric = provider.describe(SOURCE, "fixture", Long.toString(before), expected.policyFingerprint());
            assertThatThrownBy(() -> provider.observeExactSnapshot(SOURCE, "fixture", numeric))
                    .isInstanceOf(MaterializationSourceException.class)
                    .hasMessageContaining("original exact pinnable");
            var notPinnable = new SourceSnapshotRef(expected.connectorId(), expected.snapshotToken(),
                    expected.schemaFingerprint(), expected.policyFingerprint(), expected.observedAt(), false);
            assertThatThrownBy(() -> provider.observeExactSnapshot(SOURCE, "fixture", notPinnable))
                    .isInstanceOf(MaterializationSourceException.class).hasMessageContaining("original exact pinnable");
            table.newAppend().appendFile(write(table, List.of(new Row(2, "us", 8)))).commit();
            table.expireSnapshots().expireSnapshotId(before).cleanExpiredFiles(false).commit();
            table.refresh();
            assertThat(table.snapshot(before)).isNull();
            assertThat(table.currentSnapshot()).isNotNull();
            var refs = Map.copyOf(table.refs());
            assertThatThrownBy(() -> provider.observeExactSnapshot(SOURCE, "fixture", expected))
                    .isInstanceOf(MaterializationSourceException.class).hasMessageContaining("unavailable");
            table.refresh();
            assertThat(table.refs()).isEqualTo(refs);
        }
    }

    @Test
    void actualSchemaChangeBetweenTwoCatalogObservationsRejectsTheOriginalSelection() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = catalog()) {
            Table table = table(catalog, PartitionSpec.unpartitioned());
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            table.newAppend().appendFile(write(table, List.of(new Row(1, "eu", 4)))).commit();
            long before = table.currentSnapshot().snapshotId();
            var expected = describeExact(provider, table, before);
            var loads = new java.util.concurrent.atomic.AtomicInteger();
            // Both observations load the real catalog. The second ordinary metadata read follows
            // a legitimate same-table schema commit from an independent SDK handle.
            try (var peer = new HadoopCatalog(new Configuration(), warehouse.toUri().toString()) {
                @Override
                public Table loadTable(TableIdentifier identifier) {
                    if (loads.incrementAndGet() == 2) {
                        table.updateSchema().addColumn("later", Types.StringType.get()).commit();
                    }
                    return super.loadTable(identifier);
                }
            }) {
                var observing = new IcebergMaterializationSourceProvider("lake", peer);
                assertThatThrownBy(() -> observing.observeExactSnapshot(SOURCE, "fixture", expected))
                        .isInstanceOf(MaterializationSourceException.class).hasMessageContaining("schema");
                assertThat(loads.get()).isEqualTo(2);
            }
            table.refresh();
            assertThat(table.schema().findField("later")).isNotNull();
            assertThat(table.snapshot(before)).isNotNull();
            // A new shape observation alone cannot reinterpret an older immutable snapshot schema.
            var currentShape = provider.describe(SOURCE, "fixture", expected.snapshotToken(), expected.policyFingerprint());
            assertThatThrownBy(() -> provider.observeExactSnapshot(SOURCE, "fixture", currentShape))
                    .isInstanceOf(MaterializationSourceException.class).hasMessageContaining("schema");
        }
    }

    @Test
    void observationRejectsSameLogicalNameOfDifferentPhysicalTable() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        SourceSnapshotRef original;
        try (var catalog = catalog()) {
            Table table = table(catalog, PartitionSpec.unpartitioned());
            table.newAppend().appendFile(write(table, List.of(new Row(1, "eu", 4)))).commit();
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            original = describeExact(provider, table, table.currentSnapshot().snapshotId());
        }
        try (var replacement = new HadoopCatalog(new Configuration(), warehouse.resolve("distinct-owner").toUri().toString())) {
            replacement.createNamespace(Namespace.of("db"));
            Table table = table(replacement, PartitionSpec.unpartitioned());
            table.newAppend().appendFile(write(table, List.of(new Row(2, "us", 8)))).commit();
            var provider = new IcebergMaterializationSourceProvider("lake", replacement);
            var selected = describeExact(provider, table, table.currentSnapshot().snapshotId());
            assertThat(selected.snapshotToken()).isNotEqualTo(original.snapshotToken());
            assertThatThrownBy(() -> provider.observeExactSnapshot(SOURCE, "fixture", original))
                    .isInstanceOf(MaterializationSourceException.class);
            assertThat(provider.observeExactSnapshot(SOURCE, "fixture", selected).snapshotId().orElseThrow())
                    .isEqualTo(table.currentSnapshot().snapshotId());
        }
    }

    private HadoopCatalog catalog() {
        var catalog = new HadoopCatalog(new Configuration(), warehouse.toUri().toString());
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static Table table(HadoopCatalog catalog, PartitionSpec spec) {
        return catalog.createTable(TableIdentifier.of("db", "items"), SCHEMA, spec,
                java.util.Map.of("format-version", "2"));
    }

    private static PinnedSource pin(IcebergMaterializationSourceProvider provider, Table table,
            long snapshot, String owner) {
        return provider.pin(SOURCE, "fixture", describeExact(provider, table, snapshot), owner);
    }

    private static SourceSnapshotRef describeExact(IcebergMaterializationSourceProvider provider, Table table,
            long snapshot) {
        var observed = provider.describeExactSelected(SOURCE, "fixture", select(table, snapshot), "same-policy");
        assertThat(provider.recognizesExactReadToken(observed)).isTrue();
        return observed;
    }

    private static org.pangrova.connector.api.metadata.table.ConnectorReadSelection select(Table table, long snapshot) {
        table.refresh();
        var handle = IcebergTableHandleFactory.fromTable("db", "items", table).withSnapshotId(snapshot);
        return IcebergReadBinder.bindData(table, handle, null);
    }

    private static PartitionChange partition(String region) {
        return new PartitionChange(List.of(new PartitionValue("region", "'" + region + "'")));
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
            for (Row row : rows) {
                writer.write(record(row));
            }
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

    private static List<Row> read(Table table, CloseableIterable<FileScanTask> tasks) throws IOException {
        var result = new ArrayList<Row>();
        try (tasks) {
            for (FileScanTask task : tasks) {
                assertThat(task.deletes()).isEmpty();
                try (CloseableIterable<Record> records = Parquet.read(table.io().newInputFile(
                                task.file().path().toString())).project(SCHEMA)
                        .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(SCHEMA, fileSchema))
                        .build()) {
                    for (Record record : records) {
                        result.add(new Row(((Number) record.getField("id")).longValue(),
                                record.getField("region").toString(),
                                ((Number) record.getField("amount")).longValue()));
                    }
                }
            }
        }
        return result;
    }

    private record Row(long id, String region, long amount) {}
}
