package org.pangrova.connector.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalTime;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Set;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.PartitionChange;
import org.pangrova.connector.api.materialization.PartitionValue;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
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
    void timeIdentityPartitionReplacementKeepsExactMicrosecondsNullAndUnchangedRows() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = catalog()) {
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "event_time", Types.TimeType.get()),
                    Types.NestedField.required(3, "amount", Types.LongType.get()));
            var spec = PartitionSpec.builderFor(schema).identity("event_time").build();
            var table = catalog.createTable(TableIdentifier.of("db", "items"), schema, spec,
                    Map.of("format-version", "2"));
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            assertThat(provider.capabilities(SOURCE).supports(ChangeSetMode.PARTITION_REPLACE)).isTrue();
            var updated = LocalTime.of(12, 34, 56, 123_456_000);
            var stable = LocalTime.of(12, 34, 56, 123_457_000);
            var late = LocalTime.of(23, 59, 59, 999_999_000);
            var previous = writeTime(table, new TimeRow(1, updated, 4));
            var unchanged = writeTime(table, new TimeRow(2, stable, 7));
            var missing = writeTime(table, new TimeRow(3, null, 9));
            var midnight = writeTime(table, new TimeRow(4, LocalTime.MIDNIGHT, 11));
            table.newAppend().appendFile(previous).appendFile(unchanged).appendFile(missing)
                    .appendFile(midnight).commit();
            long before = table.currentSnapshot().snapshotId();
            var from = pin(provider, table, before, "before-time");
            table.newOverwrite().deleteFile(previous).deleteFile(missing).deleteFile(midnight)
                    .addFile(writeTime(table, new TimeRow(1, updated, 6))).commit();
            table.newAppend().appendFile(writeTime(table, new TimeRow(5, late, 13))).commit();
            long target = table.currentSnapshot().snapshotId();
            var to = pin(provider, table, target, "target-time");

            var plan = provider.changeSet(from, to, ChangeSetMode.PARTITION_REPLACE);
            assertThat(plan.changedPartitions()).containsExactlyInAnyOrder(
                    timePartition("TIME '12:34:56.123456'"), timePartition(null),
                    timePartition("TIME '00:00:00.000000'"), timePartition("TIME '23:59:59.999999'"));
            var reopened = new IcebergMaterializationSourceProvider("lake", catalog);
            assertThat(reopened.verify(from, to, plan).complete()).isTrue();
            Set<LocalTime> changed = plan.changedPartitions().stream().flatMap(partition -> partition.values().stream())
                    .map(PartitionValue::literal).map(literal -> literal == null ? null
                            : LocalTime.parse(literal.substring(6, literal.length() - 1)))
                    .collect(java.util.stream.Collectors.toSet());
            var incremental = new ArrayList<>(readTime(table, before).stream()
                    .filter(row -> !changed.contains(row.time())).toList());
            incremental.addAll(readTime(table, target).stream().filter(row -> changed.contains(row.time())).toList());
            assertThat(incremental).containsExactlyInAnyOrderElementsOf(readTime(table, target));
            assertThat(incremental).containsExactlyInAnyOrder(
                    new TimeRow(1, updated, 6), new TimeRow(2, stable, 7), new TimeRow(5, late, 13));
            provider.unpin(from);
            provider.unpin(to);
        }
    }

    @ParameterizedTest
    @CsvSource({"6,2", "9,3"})
    void localTimestampIdentityReplacementPreservesExactHistoricalRows(int precision, int formatVersion)
            throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = catalog()) {
            var timestamp = precision == 6 ? Types.TimestampType.withoutZone() : Types.TimestampNanoType.withoutZone();
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.optional(2, "event_time", timestamp),
                    Types.NestedField.required(3, "amount", Types.LongType.get()));
            var spec = PartitionSpec.builderFor(schema).identity("event_time").build();
            var table = catalog.createTable(TableIdentifier.of("db", "items"), schema, spec,
                    Map.of("format-version", Integer.toString(formatVersion)));
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            assertThat(provider.capabilities(SOURCE).supports(ChangeSetMode.PARTITION_REPLACE)).isTrue();
            long step = precision == 6 ? 1_000L : 1L;
            var epoch = LocalDateTime.parse("1970-01-01T00:00:00");
            var changed = epoch.minusNanos(step * 2);
            var stable = epoch.minusNanos(step);
            var later = LocalDateTime.parse(precision == 6 ? "2026-12-09T08:30:00.123456"
                    : "2026-12-09T08:30:00.123456789");
            var previous = writeTemporal(table, 1, changed, 4);
            var unchanged = writeTemporal(table, 2, stable, 7);
            var missing = writeTemporal(table, 3, null, 9);
            var atEpoch = writeTemporal(table, 4, epoch, 11);
            table.newAppend().appendFile(previous).appendFile(unchanged).appendFile(missing)
                    .appendFile(atEpoch).commit();
            long before = table.currentSnapshot().snapshotId();
            var from = pin(provider, table, before, "before-local-timestamp");
            table.newOverwrite().deleteFile(previous).deleteFile(missing).deleteFile(atEpoch)
                    .addFile(writeTemporal(table, 1, changed, 6)).commit();
            table.newAppend().appendFile(writeTemporal(table, 5, later, 13)).commit();
            long target = table.currentSnapshot().snapshotId();
            var to = pin(provider, table, target, "target-local-timestamp");

            var plan = provider.changeSet(from, to, ChangeSetMode.PARTITION_REPLACE);
            assertThat(plan.changedPartitions()).containsExactlyInAnyOrder(timePartition(null),
                    timePartition(precision == 6 ? "TIMESTAMP '1969-12-31 23:59:59.999998'"
                            : "TIMESTAMP '1969-12-31 23:59:59.999999998'"),
                    timePartition(precision == 6 ? "TIMESTAMP '1970-01-01 00:00:00.000000'"
                            : "TIMESTAMP '1970-01-01 00:00:00.000000000'"),
                    timePartition(precision == 6 ? "TIMESTAMP '2026-12-09 08:30:00.123456'"
                            : "TIMESTAMP '2026-12-09 08:30:00.123456789'"));
            var reopened = new IcebergMaterializationSourceProvider("lake", catalog);
            assertThat(reopened.verify(from, to, plan).complete()).isTrue();
            Set<LocalDateTime> changedTimes = plan.changedPartitions().stream()
                    .flatMap(partition -> partition.values().stream()).map(PartitionValue::literal)
                    .map(literal -> literal == null ? null
                            : LocalDateTime.parse(literal.substring(11, literal.length() - 1).replace(' ', 'T')))
                    .collect(java.util.stream.Collectors.toSet());
            var incremental = new ArrayList<>(readTimestamp(table, before).stream()
                    .filter(row -> !changedTimes.contains(row.time())).toList());
            incremental.addAll(readTimestamp(table, target).stream()
                    .filter(row -> changedTimes.contains(row.time())).toList());
            assertThat(incremental).containsExactlyInAnyOrderElementsOf(readTimestamp(table, target));
            assertThat(incremental).containsExactlyInAnyOrder(
                    new TimestampRow(1, changed, 6), new TimestampRow(2, stable, 7), new TimestampRow(5, later, 13));
            provider.unpin(from);
            provider.unpin(to);
        }
    }

    private static List<TimestampRow> readTimestamp(Table table, long snapshot) throws IOException {
        var result = new ArrayList<TimestampRow>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : records) {
                Object value = row.getField("event_time");
                // Iceberg's generic reader supplies TIMESTAMP_NANO identity constants
                // in its physical long representation. Convert with the official SDK.
                LocalDateTime time = value instanceof Long nanos ? DateTimeUtil.timestampFromNanos(nanos)
                        : (LocalDateTime) value;
                result.add(new TimestampRow(((Number) row.getField("id")).longValue(),
                        time, ((Number) row.getField("amount")).longValue()));
            }
        }
        return result;
    }

    private record TimestampRow(long id, LocalDateTime time, long amount) {}

    private static PartitionChange timePartition(String literal) {
        return new PartitionChange(List.of(new PartitionValue("event_time", literal)));
    }

    private static DataFile writeTime(Table table, TimeRow row) throws IOException {
        return writeTemporal(table, row.id(), row.time(), row.amount());
    }

    private static DataFile writeTemporal(Table table, long id, Object time, long amount) throws IOException {
        var schema = table.schema();
        var record = GenericRecord.create(schema);
        record.setField("id", id);
        record.setField("event_time", time);
        record.setField("amount", amount);
        var partition = new PartitionKey(table.spec(), schema);
        partition.partition(new InternalRecordWrapper(schema.asStruct()).wrap(record));
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(schema).withSpec(table.spec()).withPartition(partition)
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            writer.write(record);
        }
        return writer.toDataFile();
    }

    private static List<TimeRow> readTime(Table table, long snapshot) throws IOException {
        var result = new ArrayList<TimeRow>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : records) {
                result.add(new TimeRow(((Number) row.getField("id")).longValue(),
                        (LocalTime) row.getField("event_time"), ((Number) row.getField("amount")).longValue()));
            }
        }
        return result;
    }

    private record TimeRow(long id, LocalTime time, long amount) {}

    @ParameterizedTest
    @CsvSource({"1,1", "2,1000"})
    void streamsOnlyOriginalChangedManifestsAndPreservesActualPartitionMembership(
            int version, int mergeThreshold) throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = catalog()) {
            var spec = PartitionSpec.builderFor(SCHEMA).identity("region").build();
            var table = catalog.createTable(TableIdentifier.of("db", "items"), SCHEMA, spec,
                    Map.of("format-version", Integer.toString(version),
                            "commit.manifest.min-count-to-merge", Integer.toString(mergeThreshold)));
            DataFile eu = write(table, List.of(new Row(1, "eu", 4)));
            DataFile us = write(table, List.of(new Row(2, "us", 7), new Row(3, "us", 9)));
            table.newFastAppend().appendFile(eu).commit();
            table.newFastAppend().appendFile(us).commit();
            var provider = new IcebergMaterializationSourceProvider("lake", catalog);
            var from = pin(provider, table, table.currentSnapshot().snapshotId(), "before");
            table.refresh();
            table.newOverwrite().deleteFile(eu).addFile(write(table, List.of(new Row(1, "eu", 5)))).commit();
            verifyChangedManifestStreams(table, version == 2);

            if (version == 2) {
                table.newRowDelta().addDeletes(positionDelete(table, us)).commit();
            }
            var to = pin(provider, table, table.currentSnapshot().snapshotId(), "target");
            var plan = provider.changeSet(from, to, ChangeSetMode.PARTITION_REPLACE);
            var expected = version == 2 ? List.of(partition("eu"), partition("us")) : List.of(partition("eu"));
            assertThat(plan.changedPartitions()).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(provider.verify(from, to, plan).complete()).isTrue();
            var logicalRows = new ArrayList<Row>();
            try (var records = IcebergGenerics.read(table).useSnapshot(table.currentSnapshot().snapshotId()).build()) {
                for (var record : records) {
                    logicalRows.add(new Row((Long) record.getField("id"), record.getField("region").toString(),
                            (Long) record.getField("amount")));
                }
            }
            var expectedRows = new ArrayList<>(List.of(new Row(1, "eu", 5), new Row(3, "us", 9)));
            if (version == 1) expectedRows.add(new Row(2, "us", 7));
            assertThat(logicalRows).containsExactlyInAnyOrderElementsOf(expectedRows);
            provider.unpin(from);
            provider.unpin(to);
        }
    }

    private static DeleteFile positionDelete(Table table, DataFile file) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        PositionDeleteWriter<Record> writer = Parquet.writeDeletes(output).withSpec(table.spec())
                .withPartition(file.partition()).metricsConfig(MetricsConfig.forPositionDelete()).buildPositionWriter();
        try (writer) {
            writer.write(PositionDelete.<Record>create().set(file.location(), 0));
        }
        return writer.toDeleteFile();
    }

    private static void verifyChangedManifestStreams(Table table, boolean separateUnchangedManifest) {
        var snapshot = table.currentSnapshot();
        var manifests = snapshot.allManifests(table.io());
        Set<String> changed = manifests.stream().filter(manifest -> Long.valueOf(snapshot.snapshotId())
                .equals(manifest.snapshotId())).map(org.apache.iceberg.ManifestFile::path)
                .collect(java.util.stream.Collectors.toSet());
        Set<String> unchanged = manifests.stream().filter(manifest -> !changed.contains(manifest.path()))
                .map(org.apache.iceberg.ManifestFile::path).collect(java.util.stream.Collectors.toSet());
        if (separateUnchangedManifest) assertThat(unchanged).isNotEmpty();
        var io = new TrackingManifestIo(table.io());
        var selected = new BaseTable(new StaticTableOperations(
                ((HasTableOperations) table).operations().current(), io), table.name());
        var observed = new ArrayList<String>();
        new IcebergMaterializationPartitionEntries(selected, table.spec(), SOURCE, SplitPlanningBudget.standard())
                .visit(snapshot, partition -> observed.add(partition.get(0, CharSequence.class).toString()));
        // A merged manifest retains existing US entries, but only EU's add/delete are changes.
        assertThat(observed).containsExactly("eu", "eu");
        assertThat(io.opens.keySet()).containsAll(changed);
        assertThat(unchanged.stream().filter(io.opens::containsKey).toList()).isEmpty();
        assertThat(io.closed).isEqualTo(io.opens);
    }

    /** Real SDK reads are delegated, counting physical stream lifetime rather than metadata task objects. */
    private static final class TrackingManifestIo implements FileIO {
        private final FileIO delegate;
        private final Map<String, Integer> opens = new HashMap<>();
        private final Map<String, Integer> closed = new HashMap<>();

        private TrackingManifestIo(FileIO delegate) { this.delegate = delegate; }

        @Override public InputFile newInputFile(String path) {
            var input = delegate.newInputFile(path);
            return new InputFile() {
                @Override public long getLength() { return input.getLength(); }
                @Override public String location() { return input.location(); }
                @Override public boolean exists() { return input.exists(); }
                @Override public SeekableInputStream newStream() {
                    var stream = input.newStream();
                    opens.merge(path, 1, Integer::sum);
                    return new SeekableInputStream() {
                        private boolean released;
                        @Override public long getPos() throws IOException { return stream.getPos(); }
                        @Override public void seek(long position) throws IOException { stream.seek(position); }
                        @Override public int read() throws IOException { return stream.read(); }
                        @Override public int read(byte[] buffer, int offset, int length) throws IOException {
                            return stream.read(buffer, offset, length);
                        }
                        @Override public void close() throws IOException {
                            if (released) return;
                            released = true;
                            stream.close();
                            closed.merge(path, 1, Integer::sum);
                        }
                    };
                }
            };
        }
        @Override public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException("Read-only manifest fixture");
        }
        @Override public void deleteFile(String path) {
            throw new UnsupportedOperationException("Read-only manifest fixture");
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

    @Test
    void externalBindingDoesNotGrantPhysicalOrStatisticsOwnership() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = catalog()) {
            Table table = table(catalog, PartitionSpec.unpartitioned());
            table.newAppend().appendFile(write(table, List.of(new Row(1, "eu", 4)))).commit();
            var snapshot = table.currentSnapshot();
            String root = "oss://frozen-fixture/table";
            String metadataUri = root + "/metadata/v1.json";
            var localMetadata = ((HasTableOperations) table).operations().current();
            var scopedMetadata = TableMetadata.buildFrom(localMetadata).setLocation(root).build();
            var metadata = TableMetadataParser.fromJson(metadataUri, TableMetadataParser.toJson(scopedMetadata));
            // Deserialize the official frozen metadata with a canonical OSS identity; fixture Parquet stays local.
            var frozen = new BaseTable(new StaticTableOperations(metadata, table.io()), table.name());
            var handle = IcebergTableHandleFactory.fromTable("db", "items", frozen);
            var exact = IcebergReadBinder.bindRetainedData(frozen, handle.withSnapshotId(snapshot.snapshotId()),
                    "3".repeat(64));
            String scope = "1".repeat(64);
            var revision = new ExactObjectRevision(StorageType.OSS, scope, "table/metadata/v1.json", "fixture-v1", 10);
            var original = new ExternalIcebergReadSnapshot(new SourceCatalogDeployment("lake", "test", 1),
                    new SourceTableKey("fixture", new SchemaTableName("db", "items")),
                    "registration", UUID.fromString(metadata.uuid()), root,
                    metadata.metadataFileLocation(), snapshot.snapshotId(), snapshot.sequenceNumber(), scope,
                    "2".repeat(64), List.of(new MetadataReceipt(metadata.metadataFileLocation(), revision, scope)));
            assertThatThrownBy(() -> IcebergReadBinder.bindExternalReadOnly(frozen, handle, original, null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("original ACL callback");
            var selected = IcebergReadBinder.bindExternalReadOnly(frozen, handle, original,
                    identity -> assertThat(identity).isPresent());
            assertThat(selected.snapshotId()).isEqualTo(exact.snapshotId());
            assertThat(selected.schemaIdentity()).isEqualTo(exact.schemaIdentity()).isPresent();
            assertThat(exact.physicalOwner()).isPresent();
            assertThat(selected.physicalOwner()).isEmpty();
            assertThat(selected.statisticsVersion()).isEmpty();
            var bound = (IcebergTableHandle) selected.handle();
            assertThat(bound.properties()).containsEntry(IcebergTableHandle.RETAINED_READ_ONLY_PROPERTY, "true")
                    .containsEntry(IcebergAcceptedReads.MEMBERSHIP_PROPERTY, original.registrationSha256());
            assertThat(selected.sourceIdentity()).isNotEqualTo(exact.sourceIdentity());
            IcebergReadBinder.validateExternalReadOnly(frozen, bound, selected, original);
            assertThatThrownBy(() -> IcebergReadBinder.validate(frozen, bound, selected))
                    .isInstanceOf(IllegalStateException.class);
            var newRegistration = new ExternalIcebergReadSnapshot(original.deployment(), original.key(),
                    original.registrationId(), original.tableUuid(), original.tableRoot(), original.metadataUri(),
                    original.snapshot(), original.sequence(), original.storageScopeSha256(),
                    "4".repeat(64), original.members());
            assertThatThrownBy(() -> IcebergReadBinder.validateExternalReadOnly(frozen, bound, selected,
                    newRegistration)).isInstanceOf(IllegalStateException.class).hasMessageContaining("registration");
            assertThatThrownBy(() -> IcebergReadBinder.bindExternalReadOnly(frozen,
                    handle.withSnapshotId(snapshot.snapshotId() == 1L ? 2L : 1L), original, ignored -> {}))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("frozen registration");
        }
    }

    private record Row(long id, String region, long amount) {}
}
