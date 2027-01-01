package org.pangrova.connector.iceberg;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Build a real Iceberg v2 snapshot, then reopen only its exact retained MinIO objects. */
public final class LiveQualityTable {
    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final List<Long> IDS = List.of(2L, -1L, 0L, 4L, 7L);
    private static final int MAX_BYTES = 1024 * 1024;
    private final VersionedTestBucket bucket;
    private final Map<String, Original> originals = new LinkedHashMap<>();
    private final Map<String, ExactObjectRevision> replacements = new LinkedHashMap<>();
    private String manifestList;
    private String manifest;
    private String data;
    private String current;
    private long snapshotId;

    private record Original(ExactObjectRevision revision, String sha256) {}

    public LiveQualityTable(VersionedTestBucket bucket) {
        this.bucket = bucket;
    }

    private String warehouse() {
        String root = tableRoot();
        if (org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.ICEBERG_CREATE) return root;
        assertTrue(root.endsWith("/sales/orders"));
        return root.substring(0, root.length() - "/sales/orders".length());
    }

    private String tableRoot() {
        var location = bucket.location();
        return "s3://" + location.profile().bucket() + "/" + location.baseKey();
    }

    public Map<String, String> catalogProperties() {
        var profile = bucket.location().profile();
        return Map.of("type", "meta", "warehouse", warehouse(),
                "native.storage.s3.endpoint", profile.endpoint(),
                "native.storage.s3.region", profile.region(),
                "native.storage.s3.tls-enabled", "false",
                "native.storage.s3.path-style-access", profile.options().get("path-style-access"),
                "native.storage.s3.access-key", "${ENV:PANGROVA_QUALITY_ACCESS}",
                "native.storage.s3.secret-key", "${ENV:PANGROVA_QUALITY_SECRET}");
    }

    public MetadataReceipt manifestList() {
        return receipt(manifestList);
    }

    public MetadataReceipt manifest() {
        return receipt(manifest);
    }

    public MetadataReceipt data() {
        return receipt(data);
    }

    private MetadataReceipt receipt(String uri) {
        var value = originals.get(uri);
        return new MetadataReceipt(
                uri, value.revision(), value.sha256());
    }

    public ExactObjectRevision metadataRevision() {
        return originals.get(current).revision();
    }

    public String metadataSha256() {
        return originals.get(current).sha256();
    }

    public TableMetadata publish() throws IOException {
        assertTrue(originals.isEmpty());
        assertTrue(bucket.versions().isEmpty());
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        String root = tableRoot();
        try (var catalog = new InMemoryCatalog()) {
            catalog.initialize("lake", Map.of("warehouse", warehouse()));
            catalog.createNamespace(Namespace.of("sales"));
            var table = catalog.createTable(TableIdentifier.of("sales", "orders"), schema,
                    PartitionSpec.unpartitioned(), root, Map.of("format-version", "2"));
            var ops = ((HasTableOperations) table).operations();
            String before = ops.current().metadataFileLocation();
            String path = root + "/data/part-0.parquet";
            DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(path))
                    .schema(table.schema()).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
            try (writer) {
                for (var id : IDS) {
                    var row = GenericRecord.create(table.schema());
                    row.setField("id", id);
                    writer.write(row);
                }
            }
            table.newFastAppend().appendFile(writer.toDataFile()).commit();
            var metadata = ops.current();
            current = metadata.metadataFileLocation();
            var snapshot = metadata.currentSnapshot();
            snapshotId = snapshot.snapshotId();
            var manifests = snapshot.allManifests(table.io());
            assertEquals(1, manifests.size());
            manifestList = snapshot.manifestListLocation();
            manifest = manifests.get(0).path();
            data = path;
            for (var object : List.of(data, manifest, manifestList, before, current)) {
                upload(table.io(), object);
            }
        }
        return verify();
    }

    private void upload(FileIO source, String uri) throws IOException {
        assertTrue(uri.startsWith(tableRoot() + "/"));
        String relative = uri.substring(tableRoot().length() + 1);
        try (var input = source.newInputFile(uri).newStream(); var access = bucket.newProvider()) {
            var bytes = input.readNBytes(MAX_BYTES + 1);
            assertTrue(bytes.length > 0 && bytes.length <= MAX_BYTES);
            String hash = Sha256Digests.sha256Hex(bytes);
            var location = bucket.location();
            var store = access.accessor(location.profile());
            var target = ReservedObjectTransfer.preflight(store, location, relative, bytes.length, hash);
            var revision = ReservedObjectTransfer.putOriginal(store, location, relative, target.target(),
                    new ByteArrayInputStream(bytes), uri.endsWith(".json") ? "application/json"
                            : "application/octet-stream", LIMIT);
            assertFalse(originals.containsKey(uri));
            originals.put(uri, new Original(revision, hash));
        }
    }

    /** Replace only the unqualified object heads after Meta has committed all five immutable members. */
    public void replacePublishedKeys() throws IOException {
        assertEquals(5, originals.size());
        assertTrue(replacements.isEmpty());
        var location = bucket.location();
        try (var access = bucket.newProvider()) {
            var store = access.accessor(location.profile());
            for (var entry : originals.entrySet()) {
                String key = entry.getKey().substring(tableRoot().length() + 1);
                var original = entry.getValue();
                byte[] invalid = new byte[Math.toIntExact(original.revision().sizeBytes())];
                assertFalse(original.sha256().equals(Sha256Digests.sha256Hex(invalid)));
                var put = store.put(location, key, new ByteArrayInputStream(invalid), invalid.length,
                        "application/octet-stream");
                var replacement = location.exactTarget(key, invalid.length).acknowledged(put.immutableVersionId());
                assertFalse(original.revision().equals(replacement));
                assertEquals(replacement.versionId(), store.head(location, key).immutableVersionId());
                replacements.put(entry.getKey(), replacement);
            }
        }
        verify();
        System.out.println("PASS all five current Iceberg keys replaced after authoritative publication");
    }

    public TableMetadata verify() throws IOException {
        return original(5);
    }

    public TableMetadata verifyRefreshSource() throws IOException {
        return original(10);
    }

    public TableMetadata verifyRefresh(String execution) throws IOException {
        var source = verifyRefreshSource();
        var root = warehouse() + "/__pangrova_materializations/" + Sha256Digests.sha256Hex("tenant-a")
                + "/" + Sha256Digests.sha256Hex(execution);
        var retained = new LinkedHashMap<String, ExactObjectRevision>();
        for (var version : bucket.versions()) {
            String uri = "s3://" + bucket.location().profile().bucket() + "/" + version.objectKey();
            if (uri.startsWith(root + "/")) org.junit.jupiter.api.Assertions.assertNull(retained.put(uri, version));
        }
        assertEquals(5, retained.size());
        var metadata = retained.keySet().stream().filter(uri -> uri.endsWith(".metadata.json")).toList();
        assertEquals(2, metadata.size());
        try (var exact = IcebergRetainedFileIO.open(root, bucket.location(), bucket.newProvider(),
                retained, 64 * 1024, 16)) {
            var a = TableMetadataParser.read(exact, metadata.get(0));
            var b = TableMetadataParser.read(exact, metadata.get(1));
            var initial = a.currentSnapshot() == null ? a : b;
            var table = a.currentSnapshot() == null ? b : a;
            assertTrue(initial.snapshots().isEmpty());
            assertTrue(initial.previousFiles().isEmpty());
            assertEquals(initial.uuid(), table.uuid());
            assertFalse(source.uuid().equals(table.uuid()));
            assertEquals(root, table.location());
            assertEquals(1, table.previousFiles().size());
            assertEquals(initial.metadataFileLocation(), table.previousFiles().get(0).file());
            var snapshot = table.currentSnapshot();
            assertEquals(1L, snapshot.sequenceNumber());
            assertEquals("5", snapshot.summary().get("total-records"));
            var manifests = snapshot.allManifests(exact);
            assertEquals(1, manifests.size());
            try (var files = ManifestFiles.read(manifests.get(0), exact, table.specsById())) {
                var it = files.iterator();
                assertTrue(it.hasNext());
                verifyRows(table.schema(), exact, it.next());
                assertFalse(it.hasNext());
            }
        }
        return source;
    }

    public TableMetadata reopenGeneratedAppend() throws IOException {
        var retained = new LinkedHashMap<String, ExactObjectRevision>();
        for (var version : bucket.versions()) {
            String uri = "s3://" + bucket.location().profile().bucket() + "/" + version.objectKey();
            assertTrue(uri.startsWith(warehouse() + "/sales/orders-"));
            assertFalse(retained.containsKey(uri));
            retained.put(uri, version);
        }
        assertEquals(5, retained.size());
        var metadata = retained.keySet().stream().filter(uri -> uri.endsWith(".metadata.json")).toList();
        assertEquals(2, metadata.size());
        try (var exact = IcebergRetainedFileIO.open(warehouse(), bucket.location(), bucket.newProvider(),
                retained, 64 * 1024, 16)) {
            var a = TableMetadataParser.read(exact, metadata.get(0));
            var b = TableMetadataParser.read(exact, metadata.get(1));
            var initial = a.currentSnapshot() == null ? a : b;
            var table = a.currentSnapshot() == null ? b : a;
            assertTrue(initial.snapshots().isEmpty());
            assertTrue(initial.previousFiles().isEmpty());
            assertEquals(initial.uuid(), table.uuid());
            assertEquals(initial.location(), table.location());
            assertEquals(1, table.previousFiles().size());
            assertEquals(initial.metadataFileLocation(), table.previousFiles().get(0).file());
            assertTrue(table.schema().sameSchema(initial.schema()));
            assertEquals(initial.properties(), table.properties());
            var declaration = org.pangrova.planner.metadata.TableDeclarationCompiler
                    .generatedDeclaration(table.properties()).orElseThrow();
            assertEquals(org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.generatedDeclaration(),
                    declaration.sha256());
            var snapshot = table.currentSnapshot();
            org.junit.jupiter.api.Assertions.assertNull(snapshot.parentId());
            assertEquals(1, table.snapshots().size());
            assertEquals(1, table.lastSequenceNumber());
            assertEquals("1", snapshot.summary().get("added-records"));
            var manifests = snapshot.allManifests(exact);
            assertEquals(1, manifests.size());
            try (var files = ManifestFiles.read(manifests.get(0), exact, table.specsById())) {
                var it = files.iterator();
                var file = it.next();
                assertEquals(1, file.recordCount());
                assertFalse(it.hasNext());
                var input = exact.newInputFile(file.location());
                assertEquals(file.fileSizeInBytes(), input.getLength());
                try (var rows = Parquet.read(input).project(table.schema())
                        .createReaderFunc(value -> GenericParquetReaders.buildReader(table.schema(), value))
                        .<Record>build()) {
                    var records = rows.iterator();
                    var row = records.next();
                    assertEquals(7L, row.getField("id"));
                    assertEquals("Pangrova red apple", row.getField("content").toString());
                    org.junit.jupiter.api.Assertions.assertNull(row.getField("embedding"));
                    assertFalse(records.hasNext());
                }
            }
            return table;
        }
    }

    public TableMetadata reopenCreate(boolean generated) throws IOException {
        var inventory = bucket.versions();
        assertEquals(1, inventory.size());
        var original = inventory.get(0);
        String metadata = "s3://" + bucket.location().profile().bucket() + "/" + original.objectKey();
        assertTrue(metadata.startsWith(warehouse() + "/sales/orders-"));
        assertTrue(metadata.endsWith(".metadata.json"));
        try (var exact = IcebergRetainedFileIO.open(warehouse(), bucket.location(), bucket.newProvider(),
                Map.of(metadata, original), 64 * 1024, 8)) {
            var table = TableMetadataParser.read(exact, metadata);
            assertTrue(metadata.startsWith(table.location() + "/metadata/"));
            assertTrue(table.previousFiles().isEmpty());
            assertTrue(table.snapshots().isEmpty());
            var names = generated ? List.of("id", "content", "embedding") : List.of("id");
            assertEquals(names, table.schema().columns().stream().map(Types.NestedField::name).toList());
            if (generated) {
                var columns = org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec.decode(table.properties());
                assertEquals(1, columns.getDefinitionsCount());
                var vector = columns.getDefinitions(0);
                assertEquals("embedding", vector.getTargetColumn());
                assertEquals("local_all_minilm", vector.getLogicalModelName());
                assertEquals(List.of("content"), vector.getSourceColumnsList());
                assertEquals(org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC, vector.getExecutionMode());
                assertEquals(384, org.pangrova.protocol.type.VectorLogicalType.requireDimension(vector.getOutputType()));
                assertEquals(Types.StringType.get(), table.schema().findType("content"));
                assertTrue(table.schema().findType("embedding").isListType());
                System.out.println("PASS exact Iceberg metadata retains the ASYNC model, source and vector dimension");
            }
            assertEquals(Types.LongType.get(), table.schema().findType("id"));
            return table;
        }
    }

    public TableMetadata verifyWrite(boolean committed) throws IOException {
        return original(committed ? 9 : 5);
    }

    private TableMetadata original(int expected) throws IOException {
        assertEquals(5, originals.size());
        var inventory = bucket.versions();
        assertEquals(expected + replacements.size(), inventory.size());
        if (!replacements.isEmpty()) {
            assertEquals(originals.keySet(), replacements.keySet());
            assertTrue(inventory.containsAll(replacements.values()));
        }
        Map<String, ExactObjectRevision> retained = new LinkedHashMap<>();
        for (var entry : originals.entrySet()) {
            var original = entry.getValue();
            assertTrue(inventory.contains(original.revision()));
            var bytes = bucket.readExact(original.revision(), LIMIT);
            assertEquals(original.sha256(), Sha256Digests.sha256Hex(bytes));
            retained.put(entry.getKey(), original.revision());
        }
        try (var exact = IcebergRetainedFileIO.open(tableRoot(), bucket.location(), bucket.newProvider(),
                retained, 64 * 1024, 8)) {
            assertThrows(IllegalArgumentException.class, () -> exact.newInputFile(current + ".unbound"));
            assertThrows(UnsupportedOperationException.class, () -> exact.newOutputFile(current));
            assertThrows(UnsupportedOperationException.class, () -> exact.deleteFile(current));
            var table = TableMetadataParser.read(exact, current);
            assertEquals(2, table.formatVersion());
            assertEquals(tableRoot(), table.location());
            assertEquals(1, table.previousFiles().size());
            var previousFile = table.previousFiles().get(0).file();
            assertThrows(IllegalArgumentException.class, () -> exact.requireRevision(current, retained.get(previousFile)));
            var previous = TableMetadataParser.read(exact, previousFile);
            assertEquals(table.uuid(), previous.uuid());
            assertTrue(previous.snapshots().isEmpty());
            var snapshot = table.currentSnapshot();
            assertEquals(snapshotId, snapshot.snapshotId());
            assertEquals(1, snapshot.sequenceNumber());
            assertEquals(snapshot.sequenceNumber(), table.lastSequenceNumber());
            var manifests = snapshot.allManifests(exact);
            assertEquals(1, manifests.size());
            try (var files = ManifestFiles.read(manifests.get(0), exact, table.specsById())) {
                var it = files.iterator();
                assertTrue(it.hasNext());
                verifyRows(table.schema(), exact, it.next());
                assertFalse(it.hasNext());
            }
            System.out.println("PASS exact Iceberg table=" + table.uuid() + " snapshot=" + snapshotId
                    + " metadataSha256=" + originals.get(current).sha256() + " objects=5 rows=5 failed=2");
            return table;
        }
    }

    public void verifyAppend(String next) throws IOException {
        verifyAppend(next, 1);
    }

    public void verifyCdc(String next) throws IOException {
        verifyAppend(next, 11);
    }

    private void verifyAppend(String next, int added) throws IOException {
        var retained = new LinkedHashMap<String, ExactObjectRevision>();
        for (var version : bucket.versions()) {
            String uri = "s3://" + bucket.location().profile().bucket() + "/" + version.objectKey();
            assertFalse(retained.containsKey(uri));
            retained.put(uri, version);
        }
        assertEquals(9, retained.size());
        try (var exact = IcebergRetainedFileIO.open(tableRoot(), bucket.location(), bucket.newProvider(),
                retained, 64 * 1024, 16)) {
            var after = TableMetadataParser.read(exact, next);
            var snapshot = after.currentSnapshot();
            assertEquals(snapshotId, snapshot.parentId().longValue());
            assertEquals(2, snapshot.sequenceNumber());
            assertEquals(Integer.toString(IDS.size() + added), snapshot.summary().get("total-records"));
            assertEquals(Integer.toString(added), snapshot.summary().get("added-records"));
            if (added == 11) {
                var files = snapshot.addedDataFiles(exact).iterator();
                var data = files.next();
                assertFalse(files.hasNext());
                var input = exact.newInputFile(data.location());
                try (var rows = Parquet.read(input).project(after.schema())
                        .createReaderFunc(value -> GenericParquetReaders.buildReader(after.schema(), value))
                        .<Record>build()) {
                    var values = new ArrayList<Long>();
                    for (var row : rows) values.add((Long) row.getField("id"));
                    assertEquals(java.util.stream.LongStream.range(0, added)
                            .map(index -> index + 4_294_967_296L).boxed().toList(), values);
                }
            }
        }
    }

    private static void verifyRows(Schema schema, FileIO exact, DataFile file) throws IOException {
        assertEquals(IDS.size(), file.recordCount());
        var input = exact.newInputFile(file.location());
        assertEquals(file.fileSizeInBytes(), input.getLength());
        try (var rows = Parquet.read(input).project(schema)
                .createReaderFunc(value -> GenericParquetReaders.buildReader(schema, value)).<Record>build()) {
            var actual = new ArrayList<Long>();
            for (var row : rows) actual.add((Long) row.getField("id"));
            assertEquals(IDS, actual);
            assertEquals(2L, actual.stream().filter(id -> id <= 0).count());
        }
    }
}
