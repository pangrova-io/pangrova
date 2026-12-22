package org.pangrova.testfixtures.iceberg;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Official SDK mixed-delete test seed uploaded as exact OSS object revisions.
 * Deliberately does not replace any original object before registration.
 */
public final class MixedIcebergOssSdkFixture {
    private static final String DATA = "data/part.parquet";
    public static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "label", Types.StringType.get()));
    public static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).build();

    private MixedIcebergOssSdkFixture() {}

    public static Published publishSnapshot(StagedFileIO staging, ObjectStoreAccessor accessor,
            ObjectLocation location) throws IOException {
        return publishSnapshot(staging, accessor, location, Map.of());
    }

    /** Snapshot-local declaration evidence must be committed before the independent newer append. */
    public static Published publishSnapshot(StagedFileIO staging, ObjectStoreAccessor accessor,
            ObjectLocation location, Map<String, String> declarations) throws IOException {
        String root = staging.tableRoot;
        var operations = new StagedOperations(staging);
        var table = new BaseTable(operations, "sdk-retained-closure");
        String dataUri = root + "/" + DATA;
        String deleteUri = root + "/data/position-delete.parquet";
        String equalityUri = root + "/data/equality-delete.parquet";
        var dataPath = staging.local(dataUri);
        Files.createDirectories(dataPath.getParent());
        writeParquet(dataPath, 1, 2, 3);
        var data = DataFiles.builder(table.spec()).withPath(dataUri).withFormat("PARQUET")
                .withFileSizeInBytes(Files.size(dataPath)).withRecordCount(3).build();
        table.newFastAppend().appendFile(data).commit();
        var first = table.currentSnapshot();

        var deleteWriter = positionWriter(staging.newOutputFile(deleteUri), table.spec());
        try (deleteWriter) {
            deleteWriter.write(PositionDelete.<Record>create().set(dataUri, 1));
        }
        var equalityWriter = equalityWriter(staging.newOutputFile(equalityUri), table.spec());
        try (equalityWriter) {
            var deletion = GenericRecord.create(SCHEMA.select("id"));
            deletion.setField("id", 3L);
            equalityWriter.write(deletion);
        }
        var delta = table.newRowDelta().addDeletes(deleteWriter.toDeleteFile()).addDeletes(equalityWriter.toDeleteFile());
        declarations.forEach(delta::set);
        delta.commit();
        var snapshot = table.currentSnapshot();

        String unretainedUri = root + "/data/unretained-later.parquet";
        var unretained = staging.local(unretainedUri);
        writeParquet(unretained, 99);
        table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath(unretainedUri)
                .withFormat("PARQUET").withFileSizeInBytes(Files.size(unretained)).withRecordCount(1).build()).commit();
        assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(snapshot.snapshotId());

        String metadataUri = root + "/metadata/retained.metadata.json";
        TableMetadataParser.write(operations.current(), staging.newOutputFile(metadataUri));

        Map<String, ExactObjectRevision> receipts = new LinkedHashMap<>();
        for (String uri : List.of(metadataUri, snapshot.manifestListLocation(), dataUri, deleteUri, equalityUri)) {
            receipts.put(uri, upload(accessor, location, staging.relative(uri), staging.local(uri)));
        }
        for (var manifest : snapshot.allManifests(staging)) {
            String uri = manifest.path();
            receipts.put(uri, upload(accessor, location, staging.relative(uri), staging.local(uri)));
        }
        assertThat(receipts).hasSize(7);
        return new Published(operations.current().uuid(), table.location(), metadataUri, snapshot.snapshotId(),
                snapshot.sequenceNumber(), snapshot.manifestListLocation(), first.manifestListLocation(),
                dataUri, deleteUri, equalityUri, Map.copyOf(receipts));
    }

    public record Published(String tableUuid, String tableRoot, String metadataUri, long snapshotId,
            long sequenceNumber, String manifestListUri, String firstManifestListUri, String dataUri,
            String deleteUri, String equalityUri, Map<String, ExactObjectRevision> receipts) {}

    /** Local test staging only; SDK owns manifest/list/metadata creation, not a fabricated catalog response. */
    public static final class StagedOperations implements TableOperations {
        private final StagedFileIO io;
        private TableMetadata current;

        public StagedOperations(StagedFileIO io) {
            this.io = io;
            current = TableMetadata.newTableMetadata(SCHEMA, SPEC, io.tableRoot,
                    Map.of(TableProperties.FORMAT_VERSION, "2", TableProperties.MANIFEST_MERGE_ENABLED, "false"));
        }
        @Override public TableMetadata current() { return current; }
        @Override public TableMetadata refresh() { return current; }
        @Override public FileIO io() { return io; }
        @Override public LocationProvider locationProvider() {
            return LocationProviders.locationsFor(io.tableRoot, current.properties());
        }
        @Override public String metadataFileLocation(String name) { return io.tableRoot + "/metadata/" + name; }
        @Override public void commit(TableMetadata base, TableMetadata updated) {
            if (base != current) throw new IllegalStateException("Staged SDK metadata advanced");
            current = updated;
        }
    }

    public static final class StagedFileIO implements FileIO {
        private final Path directory;

        private final String tableRoot;

        public StagedFileIO(Path directory, String tableRoot) {
            this.directory = directory.toAbsolutePath().normalize();
            this.tableRoot = tableRoot;
        }

        public Path local(String uri) {
            Path local = directory.resolve(relative(uri)).normalize();
            if (!local.startsWith(directory) || local.equals(directory)) {
                throw new IllegalArgumentException("Outside fixture staging directory");
            }
            return local;
        }

        private String relative(String uri) {
            if (!uri.startsWith(tableRoot + "/")) throw new IllegalArgumentException("Outside fixture table");
            return uri.substring(tableRoot.length() + 1);
        }

        @Override
        public InputFile newInputFile(String uri) {
            var file = org.apache.iceberg.Files.localInput(local(uri).toFile());
            return new InputFile() {
                @Override public long getLength() { return file.getLength(); }
                @Override public String location() { return uri; }
                @Override public boolean exists() { return file.exists(); }
                @Override public SeekableInputStream newStream() { return file.newStream(); }
            };
        }

        @Override
        public OutputFile newOutputFile(String uri) {
            var path = local(uri);
            try {
                Files.createDirectories(path.getParent());
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            var file = org.apache.iceberg.Files.localOutput(path.toFile());
            return new OutputFile() {
                @Override public PositionOutputStream create() { return file.create(); }
                @Override public PositionOutputStream createOrOverwrite() { return file.createOrOverwrite(); }
                @Override public String location() { return uri; }
                @Override public InputFile toInputFile() { return newInputFile(uri); }
            };
        }

        @Override
        public void deleteFile(String uri) {
            try {
                Files.deleteIfExists(local(uri));
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }

    public static PositionDeleteWriter<Record> positionWriter(OutputFile output, PartitionSpec spec)
            throws IOException {
        return Parquet.writeDeletes(output).metricsConfig(MetricsConfig.forPositionDelete())
                .withSpec(spec).buildPositionWriter();
    }

    public static EqualityDeleteWriter<Record> equalityWriter(OutputFile output, PartitionSpec spec)
            throws IOException {
        return Parquet.writeDeletes(output).withSpec(spec).createWriterFunc(GenericParquetWriter::create)
                .equalityFieldIds(1).rowSchema(SCHEMA.select("id")).buildEqualityWriter();
    }

    public static ExactObjectRevision upload(ObjectStoreAccessor accessor, ObjectLocation location,
            String path, Path local) throws IOException {
        try (var input = Files.newInputStream(local)) {
            return accessor.putReservedRevision(location, path, input, Files.size(local), "application/octet-stream");
        }
    }

    public static void writeParquet(Path path, long... ids) throws IOException {
        try (var appender = Parquet.write(org.apache.iceberg.Files.localOutput(path.toFile())).schema(SCHEMA)
                .createWriterFunc(GenericParquetWriter::create).build()) {
            for (long id : ids) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", id);
                row.setField("label", "row-" + id);
                appender.add(row);
            }
        }
    }
}
