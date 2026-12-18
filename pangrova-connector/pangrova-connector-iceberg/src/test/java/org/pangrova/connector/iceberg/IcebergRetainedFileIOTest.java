package org.pangrova.connector.iceberg;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.read.IcebergEqualityKeyFields;
import org.pangrova.persistence.catalog.postgresql.source.ExternalIcebergInventoryFixture;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture.Request;
import org.pangrova.testing.testkit.file.ReadOnlyObjectStoreAccessor;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLContext;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.ObjectOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergRetainedFileIOTest {
    private static final String ROOT = "oss://fixture-bucket/root";
    private static final String DATA = "data/part.parquet";
    private static final String MANIFEST = "metadata/manifest.avro";
    private static final String ACCESS = "fixture-access";
    private static final String TOKEN = "fixture-token";
    private static final int WINDOW = 256;
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "label", Types.StringType.get()));
    private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).build();

    @TempDir Path directory;

    @Test
    @Timeout(90)
    void actualPinnedManifestAndParquetReadOnlyTheirOriginalOssRevisions() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("retained-iceberg", "localhost", false)));
                var provider = provider(TestHttpsEndpoint.trustContext(ca.root()))) {
            var location = location(wire);
            var accessor = provider.accessor(location.profile());
            var parquet = directory.resolve("original.parquet");
            writeParquet(parquet, 1, 2, 3);
            var originalData = upload(accessor, location, DATA, parquet);
            var avro = directory.resolve("original.avro");
            var manifest = writeManifest(avro, originalData.sizeBytes(), 3, 11);
            var originalManifest = upload(accessor, location, MANIFEST, avro);

            var replacementData = directory.resolve("replacement.parquet");
            writeParquet(replacementData, 7, 8, 9);
            var newerData = replace(accessor, location, DATA, replacementData);
            var replacementManifest = directory.resolve("replacement.avro");
            writeManifest(replacementManifest, Files.size(replacementData), 2, 12);
            var newerManifest = replace(accessor, location, MANIFEST, replacementManifest);
            assertThat(newerData).isNotEqualTo(originalData.versionId());
            assertThat(newerManifest).isNotEqualTo(originalManifest.versionId());
            assertThat(wire.requests().stream().filter(request -> request.method().equals("PUT"))).hasSize(4);
            assertSignedRequests(wire.requests());

            wire.clearRequests();
            try (var retained = IcebergRetainedFileIO.open(ROOT, location,
                    provider(TestHttpsEndpoint.trustContext(ca.root())),
                    Map.of(ROOT + "/" + DATA, originalData, ROOT + "/" + MANIFEST, originalManifest), WINDOW, 4)) {
                List<DataFile> files = new ArrayList<>();
                try (var reader = ManifestFiles.read(manifest, retained, Map.of(SPEC.specId(), SPEC))) {
                    reader.forEach(file -> files.add(file.copy()));
                }
                assertThat(files).singleElement().satisfies(file -> {
                    assertThat(file.location()).isEqualTo(ROOT + "/" + DATA);
                    assertThat(file.fileSizeInBytes()).isEqualTo(originalData.sizeBytes());
                    assertThat(file.recordCount()).isEqualTo(3);
                });
                var data = files.get(0);
                List<Long> ids = new ArrayList<>();
                try (org.apache.iceberg.io.CloseableIterable<Record> rows = Parquet.read(retained.newInputFile(data.location(), data.fileSizeInBytes()))
                        .project(SCHEMA).createReaderFunc(schema -> GenericParquetReaders.buildReader(SCHEMA, schema))
                        .build()) {
                    for (Record row : rows) {
                        ids.add((Long) row.getField("id"));
                        assertThat(row.getField("label")).isEqualTo("row-" + row.getField("id"));
                    }
                }
                assertThat(ids).containsExactly(1L, 2L, 3L);
                assertThat(wire.requests().stream().filter(req -> req.method().equals("GET")
                        && req.path().endsWith(MANIFEST)).count()).isGreaterThan(1);
                assertThat(wire.requests().stream().filter(req -> req.method().equals("GET")
                        && req.path().endsWith(DATA)).count()).isGreaterThan(1);
                assertThat(wire.requests()).allSatisfy(request -> {
                    assertThat(request.method()).isIn("GET", "HEAD");
                    assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256").contains(ACCESS, "cn-hangzhou");
                    assertThat(request.token()).isEqualTo(TOKEN);
                    String version = request.path().endsWith(DATA) ? originalData.versionId() : originalManifest.versionId();
                    assertThat(request.query()).isEqualTo("versionId=" + version);
                    if (request.method().equals("GET")) assertThat(request.bytes()).isBetween(1, WINDOW);
                });

                int before = wire.requests().size();
                assertThatThrownBy(() -> retained.newInputFile(ROOT + "/metadata/unadmitted.avro"))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> retained.newInputFile(ROOT + "/" + DATA, originalData.sizeBytes() + 1))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> retained.newOutputFile(ROOT + "/" + DATA))
                        .isInstanceOf(UnsupportedOperationException.class);
                assertThatThrownBy(() -> retained.deleteFile(ROOT + "/" + DATA))
                        .isInstanceOf(UnsupportedOperationException.class);
                try (var stream = new ObjectOutputStream(new ByteArrayOutputStream())) {
                    assertThatThrownBy(() -> stream.writeObject(retained))
                            .isInstanceOf(java.io.NotSerializableException.class);
                }
                assertThat(wire.requests()).hasSize(before);
            }
        }
    }

    @Test
    @Timeout(90)
    void readOnlyPortRejectsAllMutationsWithoutTouchingProviderAndRetainsExactReads() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("read-only-port", "localhost", false)));
                var writer = provider(TestHttpsEndpoint.trustContext(ca.root()));
                var readerOwner = ReadOnlyObjectStoreAccessor.provider(provider(TestHttpsEndpoint.trustContext(ca.root())))) {
            var location = location(wire);
            byte[] data = {7, 8, 9};
            var receipt = writer.accessor(location.profile()).putReservedRevision(location, DATA,
                    new ByteArrayInputStream(data), data.length, "application/octet-stream");
            var reader = readerOwner.accessor(location.profile());
            var upload = new MultipartUpload("ordinary-test-upload", location, "data/draft.parquet");
            var part = new UploadedPart(1, "test-etag", data.length);
            int before = wire.requests().size();
            assertThatThrownBy(() -> reader.put(location, "data/new.parquet", new ByteArrayInputStream(data),
                    data.length, "application/octet-stream")).isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Read-only object accessor cannot put an object");
            assertThatThrownBy(() -> reader.beginMultipart(location, upload.path(), "application/octet-stream"))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Read-only object accessor cannot begin a multipart upload");
            assertThatThrownBy(() -> reader.uploadPart(upload, 1, new ByteArrayInputStream(data), data.length))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Read-only object accessor cannot upload a multipart part");
            assertThatThrownBy(() -> reader.completeMultipart(upload, List.of(part)))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Read-only object accessor cannot complete a multipart upload");
            assertThatThrownBy(() -> reader.abortMultipart(upload)).isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Read-only object accessor cannot abort a multipart upload");
            assertThatThrownBy(() -> reader.delete(location, DATA, receipt.versionId()))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Read-only object accessor cannot delete an object");
            assertThat(wire.requests()).hasSize(before);
            assertThat(reader.supportsExactVersionReads()).isTrue();
            assertThat(reader.statRevision(location, receipt).immutableVersionId()).isEqualTo(receipt.versionId());
            try (var stream = reader.openRevisionRange(location, receipt, 0, data.length)) {
                assertThat(stream.readAllBytes()).isEqualTo(data);
            }
            assertThat(wire.requests().subList(before, wire.requests().size())).isNotEmpty().allSatisfy(request -> {
                assertThat(request.method()).isIn("HEAD", "GET");
                assertThat(request.query()).isEqualTo("versionId=" + receipt.versionId());
            });
        }
    }

    @Test
    @Timeout(90)
    void boundedSeekAndDrainingKeepTheAdmittedStreamOwner() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("retained-owner", "localhost", false)));
                var writer = provider(TestHttpsEndpoint.trustContext(ca.root()))) {
            var location = location(wire);
            Path stored = directory.resolve("bytes");
            byte[] bytes = new byte[1025];
            for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) i;
            Files.write(stored, bytes);
            var receipt = upload(writer.accessor(location.profile()), location, DATA, stored);
            var invalid = provider(TestHttpsEndpoint.trustContext(ca.root()));
            int before = wire.requests().size();
            assertThatThrownBy(() -> IcebergRetainedFileIO.open(ROOT, location, invalid,
                    Map.of(ROOT + "/" + DATA, receipt), 8 * 1024 * 1024, 9))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> invalid.accessor(location.profile())).hasMessageContaining("provider is closed");
            assertThat(wire.requests()).hasSize(before);

            var owner = provider(TestHttpsEndpoint.trustContext(ca.root()));
            var retained = IcebergRetainedFileIO.open(ROOT, location, owner,
                    Map.of(ROOT + "/" + DATA, receipt), 64, 1);
            try (retained) {
                var inputFile = retained.newInputFile(ROOT + "/" + DATA);
                assertThat(inputFile.exists()).isTrue();
                try (var stream = inputFile.newStream()) {
                    assertThatThrownBy(inputFile::newStream).hasMessageContaining("stream limit");
                    stream.seek(1019);
                    assertThatThrownBy(retained::close).hasMessageContaining("not drained");
                    assertThatThrownBy(inputFile::newStream).hasMessageContaining("draining");
                    assertThat(stream.readAllBytes()).isEqualTo(Arrays.copyOfRange(bytes, 1019, bytes.length));
                }
            }
            retained.close();
            assertThatThrownBy(() -> owner.accessor(location.profile())).hasMessageContaining("provider is closed");
            assertThat(wire.requests().stream().filter(req -> req.method().equals("GET")
                    && req.query().startsWith("versionId="))).allSatisfy(req -> assertThat(req.bytes()).isBetween(1, 64));
            byte[] empty = new byte[0];
            Path emptyFile = directory.resolve("empty");
            Files.write(emptyFile, empty);
            String emptyPath = "metadata/empty";
            var emptyReceipt = upload(writer.accessor(location.profile()), location, emptyPath, emptyFile);
            wire.clearRequests();
            try (var zero = IcebergRetainedFileIO.open(ROOT, location,
                    provider(TestHttpsEndpoint.trustContext(ca.root())),
                    Map.of(ROOT + "/" + emptyPath, emptyReceipt), 64, 1)) {
                var input = zero.newInputFile(ROOT + "/" + emptyPath, 0);
                assertThat(input.exists()).isTrue();
                try (var stream = input.newStream()) {
                    assertThat(stream.read()).isEqualTo(-1);
                    assertThat(stream.getPos()).isZero();
                }
                assertThat(wire.requests()).hasSize(2).allSatisfy(req -> {
                    assertThat(req.method()).isEqualTo("HEAD");
                    assertThat(req.query()).isEqualTo("versionId=" + emptyReceipt.versionId());
                });
                try (var withdrawn = wire.withdraw("/fixture-bucket/root/" + emptyPath, emptyReceipt.versionId())) {
                    wire.clearRequests();
                    assertThat(input.exists()).isFalse();
                    assertThatThrownBy(input::newStream).isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
                    assertThat(wire.requests()).hasSize(2).allSatisfy(req -> {
                        assertThat(req.method()).isEqualTo("HEAD");
                        assertThat(req.query()).isEqualTo("versionId=" + emptyReceipt.versionId());
                    });
                }
            }
        }
    }

    @Test
    @Timeout(90)
    void actualIcebergSnapshotListClosesOverExactDataAndDeleteVersions() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("retained-closure", "localhost", false)));
                var writer = provider(TestHttpsEndpoint.trustContext(ca.root()));
                var staging = new StagedFileIO(directory.resolve("sdk-snapshot"))) {
            var location = location(wire);
            var fixture = publishSnapshot(staging, writer.accessor(location.profile()), location);
            wire.clearRequests();
            try (var io = IcebergRetainedFileIO.open(ROOT, location, provider(TestHttpsEndpoint.trustContext(ca.root())),
                    fixture.receipts(), WINDOW, 4)) {
                var evidence = IcebergRetainedSnapshotClosure.verifyExactRoster(
                        fixture.selection(), io, fixture.receipts().keySet());
                var extra = new java.util.HashSet<>(fixture.receipts().keySet());
                extra.add(ROOT + "/unreferenced.parquet");
                assertThatThrownBy(() -> IcebergRetainedSnapshotClosure.verifyExactRoster(
                        fixture.selection(), io, extra))
                        .hasMessage("External Iceberg read roster includes unreferenced members");
                extra.remove(ROOT + "/unreferenced.parquet");
                extra.remove(fixture.equalityUri());
                assertThatThrownBy(() -> IcebergRetainedSnapshotClosure.verifyExactRoster(
                        fixture.selection(), io, extra))
                        .hasMessage("Unexpected or duplicate member in external Iceberg read roster");
                assertThat(evidence.manifests()).isEqualTo(2);
                assertThat(evidence.dataFiles()).isEqualTo(1);
                assertThat(evidence.deleteFiles()).isEqualTo(2);
                assertThat(evidence.dataBytes()).isEqualTo(fixture.receipts().get(ROOT + "/" + DATA).sizeBytes());
                assertThat(evidence.deleteBytes()).isEqualTo(fixture.receipts().get(fixture.deleteUri()).sizeBytes()
                        + fixture.receipts().get(fixture.equalityUri()).sizeBytes());
                assertOriginalContent(io, fixture);
            }
            assertRetainedRequests(wire, fixture);
            wire.clearRequests();
            assertExternalClosureSpi(staging, writer.accessor(location.profile()), location, fixture);
            assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
                assertThat(request.method()).isEqualTo("GET");
                var expected = fixture.receipts().get("oss:/" + request.path());
                assertThat(expected).isNotNull();
                assertThat(request.query()).isEqualTo("versionId=" + expected.versionId());
            });
            verifyMissingDeleteReceipt(ca, wire, location, fixture);
            verifyUnavailableDeleteVersion(ca, wire, location, fixture);
        }
    }

    private static void assertExternalClosureSpi(StagedFileIO staging, ObjectStoreAccessor accessor,
            ObjectLocation location, SnapshotFixture fixture) throws IOException {
        var roster = new LinkedHashMap<String, ExternalTableMetadataFormat.MetadataReceipt>();
        for (var entry : fixture.receipts().entrySet()) {
            var sha = Sha256Digests.sha256Hex(Files.readAllBytes(staging.local(entry.getKey())));
            roster.put(entry.getKey(), new ExternalTableMetadataFormat.MetadataReceipt(
                    entry.getKey(), entry.getValue(), sha));
        }
        var source = fixture.selection();
        var selection = new ExternalTableMetadataFormat.Selection(ROOT, source.metadataUri(), source.snapshotId(),
                location.revisionScopeSha256(), ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES);
        ExternalTableMetadataFormat.MetadataReader reader = (uri, limit) -> {
            var receipt = java.util.Objects.requireNonNull(roster.get(uri));
            long length = receipt.revision().sizeBytes();
            if (length > limit) throw new IOException("External metadata exceeds fixture read budget");
            try (var input = accessor.openRevisionRange(location, receipt.revision(), 0, length)) {
                return new ExternalTableMetadataFormat.MetadataObject(receipt, input.readAllBytes());
            }
        };
        var format = new IcebergExternalTableMetadataFormat();
        var metadata = format.observe(selection, reader);
        format.verifyReadClosure(selection, metadata, source.sequenceNumber(), roster, reader);
        assertMeasuredInventoryParity(selection, metadata, source.sequenceNumber(), roster);
        var missing = new LinkedHashMap<>(roster);
        missing.remove(fixture.equalityUri());
        assertThatThrownBy(() -> format.verifyReadClosure(selection, metadata, source.sequenceNumber(), missing, reader))
                .hasMessageContaining("absent from the verified external roster");
        assertThatThrownBy(() -> format.verifyReadClosure(selection, metadata, source.sequenceNumber(), roster,
                (uri, limit) -> { throw new IOException("External metadata exceeds fixture read budget"); }))
                .hasMessageContaining("External metadata exceeds fixture read budget");
    }

    private static void assertMeasuredInventoryParity(ExternalTableMetadataFormat.Selection selection,
            ExternalTableMetadataFormat.Observation observation, long sequence,
            Map<String, ExternalTableMetadataFormat.MetadataReceipt> roster) throws IOException {
        var deployment = new SourceCatalogDeployment("lake", "sdk-fixture", 1);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "tbl"));
        String registration = "test-only-observed-roster";
        var measured = List.copyOf(roster.values());
        var encoded = ExternalIcebergInventoryFixture.encodeObserved(
                deployment, key, registration, selection, observation, sequence, measured);
        String digest = Sha256Digests.sha256Hex(encoded);
        var permuted = new ArrayList<>(measured);
        java.util.Collections.reverse(permuted);
        assertThat(ExternalIcebergInventoryFixture.encodeObserved(
                deployment, key, registration, selection, observation, sequence, permuted)).isEqualTo(encoded);
        assertThat(ExternalIcebergInventoryFixture.verifiedMembers(encoded, digest))
                .containsExactlyInAnyOrderElementsOf(measured);

        var member = measured.stream().filter(receipt -> !observation.receipts().contains(receipt))
                .findFirst().orElseThrow();
        int index = permuted.indexOf(member);
        var revision = member.revision();
        permuted.set(index, new ExternalTableMetadataFormat.MetadataReceipt(member.uri(),
                new ExactObjectRevision(revision.provider(), revision.scopeSha256(), revision.objectKey(),
                        "different-version", revision.sizeBytes()), member.sha256()));
        var changed = ExternalIcebergInventoryFixture.encodeObserved(
                deployment, key, registration, selection, observation, sequence, permuted);
        assertThatThrownBy(() -> ExternalIcebergInventoryFixture.verifiedMembers(changed, digest))
                .hasMessageContaining("differs from its signed document");
    }

    private void assertOriginalContent(IcebergRetainedFileIO io, SnapshotFixture fixture) throws IOException {
        List<Long> ids = new ArrayList<>();
        try (org.apache.iceberg.io.CloseableIterable<Record> rows = Parquet.read(io.newInputFile(ROOT + "/" + DATA))
                .project(SCHEMA).createReaderFunc(schema -> GenericParquetReaders.buildReader(SCHEMA, schema)).build()) {
            for (var row : rows) ids.add((Long) row.getField("id"));
        }
        assertThat(ids).containsExactly(1L, 2L, 3L);

        var deleteSchema = new Schema(MetadataColumns.DELETE_FILE_PATH, MetadataColumns.DELETE_FILE_POS);
        List<Long> positions = new ArrayList<>();
        try (org.apache.iceberg.io.CloseableIterable<Record> rows = Parquet.read(io.newInputFile(fixture.deleteUri()))
                .project(deleteSchema).createReaderFunc(schema -> GenericParquetReaders.buildReader(deleteSchema, schema))
                .build()) {
            for (var row : rows) {
                assertThat(row.getField("file_path").toString()).isEqualTo(ROOT + "/" + DATA);
                positions.add((Long) row.getField("pos"));
            }
        }
        assertThat(positions).containsExactly(1L);

        var equalitySchema = SCHEMA.select("id");
        List<Long> equalities = new ArrayList<>();
        try (org.apache.iceberg.io.CloseableIterable<Record> rows = Parquet.read(io.newInputFile(fixture.equalityUri()))
                .project(equalitySchema)
                .createReaderFunc(schema -> GenericParquetReaders.buildReader(equalitySchema, schema)).build()) {
            for (var row : rows) equalities.add((Long) row.getField("id"));
        }
        assertThat(equalities).containsExactly(3L);
    }

    private static void assertRetainedRequests(OssVersionedObjectFixture wire, SnapshotFixture fixture) {
        assertSignedRequests(wire.requests());
        for (var entry : fixture.receipts().entrySet()) {
            String path = "/fixture-bucket" + entry.getKey().substring("oss://fixture-bucket".length());
            var used = wire.requests().stream().filter(request -> request.path().equals(path)).toList();
            assertThat(used).isNotEmpty().allSatisfy(request -> {
                assertThat(request.method()).isIn("HEAD", "GET");
                assertThat(request.query()).isEqualTo("versionId=" + entry.getValue().versionId());
                if (request.method().equals("GET")) assertThat(request.bytes()).isBetween(1, WINDOW);
            });
        }
        assertThat(wire.requests()).allSatisfy(request -> {
            assertThat(request.path()).startsWith("/fixture-bucket/");
            String uri = "oss:/" + request.path();
            assertThat(fixture.receipts()).containsKey(uri);
        });
    }

    private static void verifyMissingDeleteReceipt(TestTlsAuthority ca, OssVersionedObjectFixture wire, ObjectLocation location,
            SnapshotFixture fixture) throws Exception {
        var incomplete = new LinkedHashMap<>(fixture.receipts());
        incomplete.remove(fixture.deleteUri());
        wire.clearRequests();
        try (var io = IcebergRetainedFileIO.open(ROOT, location,
                provider(TestHttpsEndpoint.trustContext(ca.root())), incomplete, WINDOW, 4)) {
            assertThatThrownBy(() -> IcebergRetainedSnapshotClosure.verify(fixture.selection(), io))
                    .hasMessageContaining("outside the retained object set");
        }
        assertThat(wire.requests()).noneSatisfy(request -> assertThat(request.path()).endsWith("position-delete.parquet"));
    }

    private static void verifyUnavailableDeleteVersion(TestTlsAuthority ca, OssVersionedObjectFixture wire,
            ObjectLocation location, SnapshotFixture fixture) throws Exception {
        var revision = fixture.receipts().get(fixture.deleteUri());
        String path = "/fixture-bucket/" + revision.objectKey();
        try (var withdrawn = wire.withdraw(path, revision.versionId())) {
            wire.clearRequests();
            try (var io = IcebergRetainedFileIO.open(ROOT, location,
                    provider(TestHttpsEndpoint.trustContext(ca.root())), fixture.receipts(), WINDOW, 4)) {
                assertThatThrownBy(() -> IcebergRetainedSnapshotClosure.verify(fixture.selection(), io))
                        .hasMessageContaining("content version is unavailable");
            }
            assertThat(wire.requests().stream().filter(request -> request.path().equals(path))).singleElement()
                    .satisfies(request -> {
                        assertThat(request.method()).isEqualTo("HEAD");
                        assertThat(request.query()).isEqualTo("versionId=" + revision.versionId());
                    });
        }
    }

    private SnapshotFixture publishSnapshot(StagedFileIO staging, ObjectStoreAccessor accessor, ObjectLocation location)
            throws IOException {
        var operations = new StagedOperations(staging);
        var table = new BaseTable(operations, "sdk-retained-closure");
        String dataUri = ROOT + "/" + DATA;
        String deleteUri = ROOT + "/data/position-delete.parquet";
        String equalityUri = ROOT + "/data/equality-delete.parquet";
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
        table.newRowDelta().addDeletes(deleteWriter.toDeleteFile()).addDeletes(equalityWriter.toDeleteFile()).commit();
        var snapshot = table.currentSnapshot();

        String unretainedUri = ROOT + "/data/unretained-later.parquet";
        var unretained = staging.local(unretainedUri);
        writeParquet(unretained, 99);
        table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath(unretainedUri)
                .withFormat("PARQUET").withFileSizeInBytes(Files.size(unretained)).withRecordCount(1).build()).commit();
        assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(snapshot.snapshotId());

        String metadataUri = ROOT + "/metadata/retained.metadata.json";
        TableMetadataParser.write(operations.current(), staging.newOutputFile(metadataUri));

        Map<String, ExactObjectRevision> receipts = new LinkedHashMap<>();
        for (String uri : List.of(metadataUri, snapshot.manifestListLocation(), dataUri, deleteUri, equalityUri)) {
            receipts.put(uri, upload(accessor, location, relative(uri), staging.local(uri)));
        }
        for (var manifest : snapshot.allManifests(staging)) {
            receipts.put(manifest.path(), upload(accessor, location, relative(manifest.path()), staging.local(manifest.path())));
        }
        assertThat(receipts).hasSize(7);
        var selected = new IcebergRetainedSnapshotClosure.Selection(operations.current().uuid(), table.location(),
                metadataUri, snapshot.snapshotId(), snapshot.sequenceNumber());

        // A later provider version at the selected list key references only the first snapshot's data.
        // It must never substitute for the original list, which also references the position delete.
        var newerList = replace(accessor, location, relative(snapshot.manifestListLocation()),
                staging.local(first.manifestListLocation()));
        assertThat(newerList).isNotEqualTo(receipts.get(snapshot.manifestListLocation()).versionId());
        Path newerData = directory.resolve("closure-newer.parquet");
        writeParquet(newerData, 7, 8, 9);
        assertThat(replace(accessor, location, relative(dataUri), newerData))
                .isNotEqualTo(receipts.get(dataUri).versionId());
        String newerDeleteUri = ROOT + "/data/later-delete.parquet";
        try (var later = positionWriter(staging.newOutputFile(newerDeleteUri), table.spec())) {
            later.write(PositionDelete.<Record>create().set(dataUri, 2));
        }
        assertThat(replace(accessor, location, relative(deleteUri), staging.local(newerDeleteUri)))
                .isNotEqualTo(receipts.get(deleteUri).versionId());
        return new SnapshotFixture(selected, Map.copyOf(receipts), deleteUri, equalityUri);
    }

    private static PositionDeleteWriter<Record> positionWriter(OutputFile output, PartitionSpec spec) throws IOException {
        return Parquet.writeDeletes(output).metricsConfig(MetricsConfig.forPositionDelete())
                .withSpec(spec).buildPositionWriter();
    }

    @Test
    @Timeout(90)
    void comparesPhysicalFieldIdsAcrossOriginalDataAndRenamedDeleteFile() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("retained-equality", "localhost", false)));
                var provider = provider(TestHttpsEndpoint.trustContext(ca.root()))) {
            var location = location(wire);
            var accessor = provider.accessor(location.profile());
            var data = directory.resolve("physical-data.parquet");
            writeParquet(data, 41);
            var originalData = upload(accessor, location, DATA, data);
            var selected = new Schema(Types.NestedField.required(1, "new_id", Types.LongType.get()));
            var deletion = directory.resolve("physical-equality.parquet");
            try (EqualityDeleteWriter<Record> writer = Parquet.writeDeletes(
                    org.apache.iceberg.Files.localOutput(deletion.toFile()))
                    .withSpec(PartitionSpec.unpartitioned()).createWriterFunc(GenericParquetWriter::create)
                    .equalityFieldIds(1).rowSchema(selected).buildEqualityWriter()) {
                var key = GenericRecord.create(selected);
                key.setField("new_id", 41L);
                writer.write(key);
            }
            String deleteKey = "data/equality.parquet";
            var originalDelete = upload(accessor, location, deleteKey, deletion);
            assertThat(replace(accessor, location, deleteKey, data)).isNotEqualTo(originalDelete.versionId());
            wire.clearRequests();
            String dataUri = ROOT + "/" + DATA;
            String deleteUri = ROOT + "/" + deleteKey;
            try (var retained = IcebergRetainedFileIO.open(ROOT, location,
                    provider(TestHttpsEndpoint.trustContext(ca.root())),
                    Map.of(dataUri, originalData, deleteUri, originalDelete), WINDOW, 4)) {
                var binding = IcebergEqualityKeyFields.bind(List.of(1), SCHEMA, selected);
                var budget = new IcebergRetainedEqualityProjection.FooterBudget(65_536);
                assertThat(readEqualityFields(retained, dataUri, originalData.sizeBytes(),
                        deleteUri, originalDelete.sizeBytes(), binding, budget))
                        .containsExactly(new IcebergRetainedEqualityProjection.PhysicalField(1, "id", "new_id"));
                assertThat(wire.requests()).allSatisfy(request -> {
                    var expected = request.path().endsWith(DATA) ? originalData : originalDelete;
                    assertThat(request.query()).isEqualTo("versionId=" + expected.versionId());
                });
                assertThatThrownBy(() -> readEqualityFields(retained, dataUri,
                        originalData.sizeBytes(), deleteUri, originalDelete.sizeBytes(), binding,
                        new IcebergRetainedEqualityProjection.FooterBudget(1)))
                        .isInstanceOf(IOException.class).hasMessageContaining("budget exceeded");
                var wrong = new Schema(Types.NestedField.required(7, "id", Types.LongType.get()));
                var wrongBinding = IcebergEqualityKeyFields.bind(List.of(7), wrong, wrong);
                assertThatThrownBy(() -> readEqualityFields(retained, dataUri,
                        originalData.sizeBytes(), deleteUri, originalDelete.sizeBytes(), wrongBinding,
                        new IcebergRetainedEqualityProjection.FooterBudget(65_536)))
                        .isInstanceOf(IOException.class).hasMessageContaining("Missing physical");
            }
        }
    }

    private static List<IcebergRetainedEqualityProjection.PhysicalField> readEqualityFields(
            IcebergRetainedFileIO source, String dataUri, long dataSize, String deleteUri, long deleteSize,
            List<IcebergEqualityKeyFields.EqualityFieldMapping> keys,
            IcebergRetainedEqualityProjection.FooterBudget budget) throws IOException {
        return IcebergRetainedEqualityProjection.readData(source, dataUri, dataSize, budget)
                .resolveDelete(deleteUri, deleteSize, keys);
    }

    @Test
    @Timeout(90)
    void originalSdkPlanBindsOnlyTheOlderFileToAnExactEqualityDependency() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("sdk-equality-inputs", "localhost", false)));
                var writer = provider(TestHttpsEndpoint.trustContext(ca.root()));
                var staging = new StagedFileIO(directory.resolve("equality-candidate"))) {
            var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", "original", 1),
                    "iceberg", Map.of("type", "jdbc", "warehouse", "oss://fixture-bucket/",
                            "native.storage.oss.endpoint", wire.endpoint(), "native.storage.oss.region", "cn-hangzhou",
                            "native.storage.oss.path-style-access", "true"), java.util.Set.of());
            var location = IcebergReservedWritePlan.location(declaration, ROOT);
            var retained = equalityCandidate(staging, writer.accessor(location.profile()), location, declaration);
            String dataUri = ROOT + "/" + DATA;
            String equalityUri = ROOT + "/data/original-equality.parquet";
            var planning = SplitPlanningBudget.standard();
            long before = planning.encodedMetadata().remainingBytes();
            wire.clearRequests();
            var trust = TestHttpsEndpoint.trustContext(ca.root());
            var result = IcebergRetainedFileScan.planEqualityQualification(retained,
                    () -> provider(trust), planning, 65_536);
            assertThat(result).singleElement().satisfies(qualified -> {
                var candidate = qualified.inputs();
                assertThat(org.pangrova.protocol.source.ExactSourceReadContract.inspectIcebergEqualityCandidate(
                        qualified.sealedSplit())).isEqualTo(candidate.data().revision());
                assertThatThrownBy(() -> org.pangrova.protocol.source.ExactSourceReadContract.require(
                        qualified.sealedSplit())).hasMessageContaining("dependent files");
                assertThat(candidate.data().uri()).isEqualTo(dataUri);
                assertThat(candidate.data().revision()).isEqualTo(retained.members().get(dataUri).revision());
                assertThat(candidate.deletes()).singleElement().satisfies(delete -> {
                    assertThat(delete.receipt().uri()).isEqualTo(equalityUri);
                    assertThat(delete.receipt().revision()).isEqualTo(retained.members().get(equalityUri).revision());
                    assertThat(delete.dataSequence()).isGreaterThan(candidate.dataSequence());
                    assertThat(delete.fields()).containsExactly(
                            new IcebergRetainedEqualityProjection.PhysicalField(1, "id", "id"));
                });
            });
            var encoded = org.pangrova.protocol.v2.DeleteFileDetail.parseFrom(
                    result.get(0).sealedSplit().getFileDetail().getIceberg().getDeleteFiles(0).toByteArray());
            assertThat(encoded.getEqualityFieldIdsList()).containsExactly(1);
            assertThat(encoded.getEqualityDependency().getFields(0).getDataColumn()).isEqualTo("id");
            assertThat(encoded.getEqualityDependency().getFields(0).getDeleteColumn()).isEqualTo("id");
            assertThat(org.pangrova.protocol.storage.ObjectRevisionCodec.decode(
                    encoded.getEqualityDependency().getOriginalRevision()))
                    .isEqualTo(retained.members().get(equalityUri).revision());
            assertThat(encoded.getFileSize()).isEqualTo(retained.members().get(equalityUri).revision().sizeBytes());
            assertThat(planning.encodedMetadata().remainingBytes()).isBetween(before - 65_536, before - 1);
            assertThat(wire.requests()).noneSatisfy(request -> assertThat(request.path()).endsWith("replacement.parquet"));

            var productionSplits = new java.util.ArrayList<org.pangrova.protocol.v2.DataSplit>();
            var qualifiedRead = IcebergRetainedFileScan.open(retained, () -> provider(trust), null, null,
                    SplitPlanningBudget.standard(), true, ignored -> {});
            try {
                while (!qualifiedRead.isFinished()) {
                    qualifiedRead.getNextBatch(2).forEach(split -> productionSplits.add(
                            org.pangrova.protocol.source.CanonicalConnectorSplit.from(split)));
                }
            } finally {
                qualifiedRead.close();
            }
            assertThat(productionSplits).hasSize(2).filteredOn(org.pangrova.protocol.source.IcebergEqualityReadContract
                    ::isCandidate).singleElement().isEqualTo(result.get(0).sealedSplit());

            var original = retained.members().get(equalityUri).revision();
            var other = location.exactRevision(relative(equalityUri), "not-the-original-version", original.sizeBytes());
            wire.clearRequests();
            try (var io = IcebergRetainedFileIO.open(ROOT, location,
                    provider(TestHttpsEndpoint.trustContext(ca.root())), Map.of(equalityUri, original), WINDOW, 4)) {
                assertThatThrownBy(() -> io.requireRevision(equalityUri, other))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("file revision");
                assertThat(wire.requests()).isEmpty();
            }
        }
    }

    @Test
    @Timeout(90)
    void twoExactDeletesReuseOneOriginalDataFooter() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("sdk-two-equality-inputs", "localhost", false)));
                var writer = provider(TestHttpsEndpoint.trustContext(ca.root()));
                var staging = new StagedFileIO(directory.resolve("two-equality-deletes"))) {
            var trust = TestHttpsEndpoint.trustContext(ca.root());
            var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", "original", 1),
                    "iceberg", Map.of("type", "jdbc", "warehouse", "oss://fixture-bucket/",
                            "native.storage.oss.endpoint", wire.endpoint(), "native.storage.oss.region", "cn-hangzhou",
                            "native.storage.oss.path-style-access", "true"), java.util.Set.of());
            var location = IcebergReservedWritePlan.location(declaration, ROOT);
            var retained = equalityCandidate(staging, writer.accessor(location.profile()), location, declaration, 2);
            String dataUri = ROOT + "/" + DATA;
            var original = retained.members().get(dataUri).revision();

            wire.clearRequests();
            try (var source = IcebergRetainedFileIO.open(ROOT, location, provider(trust), Map.of(dataUri, original),
                    IcebergExactInputFile.MAX_WINDOW_BYTES, 4)) {
                IcebergRetainedEqualityProjection.readData(source, dataUri, original.sizeBytes(),
                        new IcebergRetainedEqualityProjection.FooterBudget(65_536));
            }
            long oneFooterRequests = dataGets(wire);
            assertThat(oneFooterRequests).isPositive();
            wire.clearRequests();
            var result = IcebergRetainedFileScan.planEqualityQualification(retained,
                    () -> provider(trust), SplitPlanningBudget.standard(), 65_536);
            assertThat(result).singleElement().satisfies(candidate ->
                    assertThat(candidate.inputs().deletes()).hasSize(2).allSatisfy(delete -> {
                        assertThat(delete.fields()).containsExactly(
                                new IcebergRetainedEqualityProjection.PhysicalField(1, "id", "id"));
                        assertThat(delete.receipt().revision())
                                .isEqualTo(retained.members().get(delete.receipt().uri()).revision());
                    }));
            assertThat(dataGets(wire)).isEqualTo(oneFooterRequests);
        }
    }

    @Test
    @Timeout(90)
    void mixedSdkDeletesMakePrivateCandidateButRemainUnavailableToExistingReaders() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("sdk-mixed-delete-inputs", "localhost", false)));
                var writer = provider(TestHttpsEndpoint.trustContext(ca.root()));
                var staging = new StagedFileIO(directory.resolve("mixed-delete-inputs"))) {
            var trust = TestHttpsEndpoint.trustContext(ca.root());
            var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", "original", 1),
                    "iceberg", Map.of("type", "jdbc", "warehouse", "oss://fixture-bucket/",
                            "native.storage.oss.endpoint", wire.endpoint(), "native.storage.oss.region", "cn-hangzhou",
                            "native.storage.oss.path-style-access", "true"), java.util.Set.of());
            var location = IcebergReservedWritePlan.location(declaration, ROOT);
            var retained = equalityCandidate(staging, writer.accessor(location.profile()), location, declaration, 1,
                    true);
            assertThat(retained.members()).containsKeys(ROOT + "/data/original-equality.parquet",
                    ROOT + "/data/original-position.parquet");
            wire.clearRequests();
            assertThatThrownBy(() -> IcebergRetainedFileScan.planEqualityQualification(retained,
                    () -> provider(trust), SplitPlanningBudget.standard(), 65_536))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("dependency lacks an exact equality identity");
            assertThat(wire.requests()).filteredOn(request -> request.method().equals("GET"))
                    .noneSatisfy(request -> assertThat(request.path()).endsWith(".parquet"));
            var candidates = IcebergRetainedFileScan.planEqualityQualification(retained,
                    () -> provider(trust), SplitPlanningBudget.standard(), 65_536, true);
            assertThat(candidates).singleElement().satisfies(qualified -> {
                var split = qualified.sealedSplit();
                assertThat(org.pangrova.protocol.source.ExactSourceReadContract.inspectIcebergMixedCandidate(split))
                        .isEqualTo(retained.members().get(ROOT + "/" + DATA).revision());
                assertThatThrownBy(() -> org.pangrova.protocol.source.ExactSourceReadContract
                        .inspectIcebergEqualityCandidate(split)).isInstanceOf(IllegalArgumentException.class);
                var deleted = split.getFileDetail().getIceberg().getDeleteFilesList();
                assertThat(deleted).hasSize(2);
                assertThat(deleted.get(0).hasEqualityDependency()).isTrue();
                var position = deleted.get(1).getPositionDependency();
                assertThat(position.getDataRecordCount()).isEqualTo(3);
                assertThat(org.pangrova.protocol.storage.ObjectRevisionCodec.decode(position.getOriginalRevision()))
                        .isEqualTo(retained.members().get(ROOT + "/data/original-position.parquet").revision());
                assertThat(deleted.get(1).getRecordCount()).isEqualTo(1);
            });
            var emitted = new ArrayList<org.pangrova.protocol.v2.DataSplit>();
            var source = IcebergRetainedFileScan.open(retained, () -> provider(trust), null, null,
                    SplitPlanningBudget.standard(), false, true, ignored -> {});
            try {
                while (!source.isFinished()) {
                    source.getNextBatch(2).forEach(split -> emitted.add(
                            org.pangrova.protocol.source.CanonicalConnectorSplit.from(split)));
                }
            } finally {
                source.close();
            }
            assertThat(emitted).hasSize(2).filteredOn(
                    org.pangrova.protocol.source.IcebergMixedReadContract::hasPositions)
                    .singleElement().isEqualTo(candidates.get(0).sealedSplit());
        }
    }

    @Test
    @Timeout(90)
    void externalFrozenSdkPlanUsesTheOriginalVersionedOssMixedDeleteObjects() throws Exception {
        try (var ca = new TestTlsAuthority(directory);
                var wire = versionedWire(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("external-iceberg-plan", "localhost", false)));
                var store = provider(TestHttpsEndpoint.trustContext(ca.root()));
                var staging = new StagedFileIO(directory.resolve("external-plan"))) {
            var location = ObjectLocation.forRoot("external-table-metadata-observation-v1", StorageType.OSS,
                    ROOT, wire.endpoint(), "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
            var declaration = new SourceCatalogDeclaration(new SourceCatalogDeployment("lake", "original", 1),
                    "iceberg", Map.of("external_read_root", ROOT), java.util.Set.of());
            var accessor = store.accessor(location.profile());
            var accepted = equalityCandidate(staging, accessor, location, declaration, 1, true, false);
            var members = accepted.members().entrySet().stream().map(entry ->
                    new ExternalTableMetadataFormat.MetadataReceipt(
                            entry.getKey(), entry.getValue().revision(), entry.getValue().sha256())).toList();
            // Use the measured original membership digest for this SDK-only plan, not a fictional V161 receipt.
            // The real REGISTER path computes its own full durable payload digest and cannot reuse this marker.
            var frozen = new ExternalIcebergReadSnapshot(declaration.deployment(), accepted.key(), "sdk-fixture",
                    accepted.tableUuid(), ROOT, accepted.metadataUri(), accepted.snapshot(), accepted.sequence(),
                    location.revisionScopeSha256(), accepted.membershipDigest(), members);
            var metadata = IcebergPublicationMetadata.read(staging, frozen.metadataUri());
            var table = new BaseTable(new StaticTableOperations(metadata, staging), "lake.db.tbl");
            var selector = IcebergTableHandleFactory.fromTable("db", "tbl", table);
            var allowedPaths = members.stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                    member -> "/fixture-bucket/" + member.revision().objectKey(), member -> member.revision()));
            var version = accepted.members().get(ROOT + "/" + DATA).revision().versionId();
            var physical = List.of(DATA, "data/original-equality.parquet", "data/original-position.parquet");
            var replacement = Files.writeString(directory.resolve("external-version-replacement"), "later-object");
            for (String key : physical) {
                var original = accepted.members().get(ROOT + "/" + key);
                assertThat(replace(accessor, location, key, replacement)).isNotEqualTo(original.revision().versionId());
                assertThat(Sha256Digests.sha256Hex(Files.readAllBytes(replacement))).isNotEqualTo(original.sha256());
            }
            wire.clearRequests();
            requireOfficialRowsFromFrozenMixedSeed(accepted, location, TestHttpsEndpoint.trustContext(ca.root()));
            var executionRequests = wire.requests();
            assertThat(executionRequests).isNotEmpty().allSatisfy(request -> {
                assertThat(request.method()).isIn("GET", "HEAD");
                assertThat(allowedPaths).containsKey(request.path());
                assertThat(request.query()).isEqualTo("versionId=" + allowedPaths.get(request.path()).versionId());
            });
            for (String key : physical) {
                var revision = accepted.members().get(ROOT + "/" + key).revision();
                assertThat(executionRequests).anySatisfy(request -> {
                    assertThat(request.method()).isEqualTo("GET");
                    assertThat(request.path()).isEqualTo("/fixture-bucket/" + revision.objectKey());
                    assertThat(request.query()).isEqualTo("versionId=" + revision.versionId());
                });
            }
            assertSignedRequests(executionRequests);
            wire.clearRequests();

            var format = new IcebergExternalTableMetadataFormat();
            assertThatThrownBy(() -> format.bindFrozenIcebergDeclaration(frozen, (uri, limit) -> {
                throw new AssertionError("read without a SELECT authority");
            }, null)).isInstanceOf(NullPointerException.class);
            var primary = members.stream().filter(member -> member.uri().equals(frozen.metadataUri()))
                    .findFirst().orElseThrow();
            var selected = format.bindFrozenIcebergDeclaration(frozen, (uri, limit) -> {
                assertThat(uri).isEqualTo(primary.uri());
                assertThat(limit).isEqualTo(primary.revision().sizeBytes());
                try (var input = accessor.openRevisionRange(location, primary.revision(), 0, limit)) {
                    return new ExternalTableMetadataFormat.MetadataObject(
                            primary, input.readNBytes(Math.toIntExact(limit)));
                }
            }, identity -> assertThat(identity).isPresent());
            assertThat(selected.snapshotId()).hasValue(frozen.snapshot());
            assertThat(selected.physicalOwner()).isEmpty();
            assertThat(wire.requests()).singleElement().satisfies(request -> {
                assertThat(request.path()).isEqualTo("/fixture-bucket/" + primary.revision().objectKey());
                assertThat(request.query()).isEqualTo("versionId=" + primary.revision().versionId());
            });
            wire.clearRequests();

            var plan = format.planFrozenIcebergRead(
                    frozen, declaration, selector, ROOT, SplitPlanningBudget.standard(), 65_536,
                    (member, offset, length) -> {
                        try (var input = accessor.openRevisionRange(location, member.revision(), offset, length)) {
                            return input.readNBytes(length);
                        }
                    }, identity -> assertThat(identity).isPresent());
            assertThat(plan.selection().sourceIdentity()).isEqualTo(selected.sourceIdentity());
            assertThat(plan.selection().snapshotId()).hasValue(frozen.snapshot());
            assertThat(plan.selection().physicalOwner()).isEmpty();
            assertThat(plan.selection().statisticsVersion()).isEmpty();
            assertThat(plan.splits()).singleElement().satisfies(candidate -> {
                var split = org.pangrova.protocol.source.CanonicalConnectorSplit.from(candidate);
                var original = org.pangrova.protocol.source.ExactSourceReadContract
                        .inspectExternalIcebergMixedCandidate(split);
                assertThat(original.versionId()).isEqualTo(version);
                assertThat(split.getExternalIcebergRead().getExternalRoot()).isEqualTo(ROOT);
                assertThat(split.getExternalIcebergRead().getRegistrationId()).isEqualTo(frozen.registrationId());
                assertThat(frozen.registrationSha256()).isEqualTo(accepted.membershipDigest());
                assertThat(split.getExternalIcebergRead().getRegistrationSha256()).isEqualTo(
                        com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of().parseHex(frozen.registrationSha256())));
                assertThat(split.getFileDetail().getIceberg().getDeleteFilesList()).hasSize(2).allSatisfy(delete -> {
                    var wireRevision = delete.hasPositionDependency()
                            ? delete.getPositionDependency().getOriginalRevision()
                            : delete.getEqualityDependency().getOriginalRevision();
                    assertThat(org.pangrova.protocol.storage.ObjectRevisionCodec.decode(wireRevision))
                            .isEqualTo(accepted.members().get(delete.getOpaqueLocation()).revision());
                });
            });
            var requests = wire.requests();
            assertThat(requests).isNotEmpty().allSatisfy(request -> {
                assertThat(request.method()).isEqualTo("GET");
                assertThat(allowedPaths).containsKey(request.path());
                assertThat(request.query()).isEqualTo("versionId=" + allowedPaths.get(request.path()).versionId());
            });
            assertSignedRequests(requests);
        }
    }

    /** Data-plane SDK readback of the original official seed; does not claim Native or registration admission. */
    private static void requireOfficialRowsFromFrozenMixedSeed(RetainedIcebergSnapshot accepted,
            ObjectLocation location, SSLContext trust) throws IOException {
        var exact = new LinkedHashMap<String, ExactObjectRevision>();
        accepted.members().forEach((uri, receipt) -> exact.put(uri, receipt.revision()));
        try (var io = IcebergRetainedFileIO.open(accepted.tableRoot(), location, provider(trust), exact, WINDOW, 4)) {
            var metadata = IcebergPublicationMetadata.read(io, accepted.metadataUri());
            var table = new BaseTable(new StaticTableOperations(metadata, io), "lake.db.tbl");
            try (var rows = IcebergGenerics.read(table).useSnapshot(accepted.snapshot()).select("label").build()) {
                var labels = new ArrayList<String>();
                for (var row : rows) labels.add(row.getField("label").toString());
                assertThat(labels).containsExactly("row-43");
            }
        }
    }

    private static long dataGets(OssVersionedObjectFixture wire) {
        return wire.requests().stream()
                .filter(request -> request.method().equals("GET") && request.path().endsWith(DATA)).count();
    }

    private static RetainedIcebergSnapshot equalityCandidate(StagedFileIO staging, ObjectStoreAccessor accessor,
            ObjectLocation location, SourceCatalogDeclaration declaration) throws IOException {
        return equalityCandidate(staging, accessor, location, declaration, 1);
    }

    private static RetainedIcebergSnapshot equalityCandidate(StagedFileIO staging, ObjectStoreAccessor accessor,
            ObjectLocation location, SourceCatalogDeclaration declaration, int deleteCount) throws IOException {
        return equalityCandidate(staging, accessor, location, declaration, deleteCount, false);
    }

    private static RetainedIcebergSnapshot equalityCandidate(StagedFileIO staging, ObjectStoreAccessor accessor,
            ObjectLocation location, SourceCatalogDeclaration declaration, int deleteCount, boolean includePosition)
            throws IOException {
        return equalityCandidate(staging, accessor, location, declaration, deleteCount, includePosition, true);
    }

    private static RetainedIcebergSnapshot equalityCandidate(StagedFileIO staging, ObjectStoreAccessor accessor,
            ObjectLocation location, SourceCatalogDeclaration declaration, int deleteCount, boolean includePosition,
            boolean includeReplacement) throws IOException {
        var operations = new StagedOperations(staging);
        var table = new BaseTable(operations, "sdk-equality-candidate");
        String dataUri = ROOT + "/" + DATA;
        String replacementUri = ROOT + "/data/replacement.parquet";
        var original = includePosition ? candidateData(staging, dataUri, 41, 42, 43)
                : candidateData(staging, dataUri, 41);
        table.newFastAppend().appendFile(original).commit();
        var rowDelta = table.newRowDelta();
        if (includeReplacement) rowDelta.addRows(candidateData(staging, replacementUri, 41));
        var deleteUris = new ArrayList<String>();
        for (int ordinal = 0; ordinal < deleteCount; ordinal++) {
            String name = ordinal == 0 ? "original-equality.parquet" : "extra-equality-" + ordinal + ".parquet";
            String equalityUri = ROOT + "/data/" + name;
            var equality = equalityWriter(staging.newOutputFile(equalityUri), SPEC);
            try (equality) {
                var key = GenericRecord.create(SCHEMA.select("id"));
                key.setField("id", 41L + ordinal);
                equality.write(key);
            }
            rowDelta.addDeletes(equality.toDeleteFile());
            deleteUris.add(equalityUri);
        }
        if (includePosition) {
            String uri = ROOT + "/data/original-position.parquet";
            var position = positionWriter(staging.newOutputFile(uri), SPEC);
            try (position) {
                position.write(PositionDelete.<Record>create().set(dataUri, 1));
            }
            rowDelta.addDeletes(position.toDeleteFile());
            deleteUris.add(uri);
        }
        rowDelta.commit();
        var snapshot = table.currentSnapshot();
        if (includePosition) {
            // Position 1 belongs to the original file, not the batch after id=41 was removed.
            // Project away the equality key and assert exact surviving labels, not just COUNT.
            try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot.snapshotId()).select("label").build()) {
                var labels = new ArrayList<String>();
                rows.forEach(row -> labels.add(row.getField("label").toString()));
                if (includeReplacement) {
                    assertThat(labels).containsExactlyInAnyOrder("row-43", "row-41");
                } else {
                    assertThat(labels).containsExactly("row-43");
                }
            }
        }
        String metadata = ROOT + "/metadata/equality-candidate.metadata.json";
        TableMetadataParser.write(operations.current(), staging.newOutputFile(metadata));

        var paths = new ArrayList<>(List.of(metadata, snapshot.manifestListLocation(), dataUri));
        if (includeReplacement) paths.add(replacementUri);
        paths.addAll(deleteUris);
        snapshot.allManifests(staging).forEach(manifest -> paths.add(manifest.path()));
        paths.sort(org.pangrova.common.text.Utf8Order::compareUnsigned);
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
        var members = new LinkedHashMap<String, RetainedIcebergSnapshot.Member>();
        var receipts = new ArrayList<CatalogObjectMembership.Receipt>();
        for (String path : paths) {
            Path local = staging.local(path);
            var revision = upload(accessor, location, relative(path), local);
            String sha = org.pangrova.common.crypto.Sha256Digests.sha256Hex(Files.readAllBytes(local));
            members.put(path, new RetainedIcebergSnapshot.Member(revision, sha));
            receipts.add(new CatalogObjectMembership.ExactReceipt(path, revision, sha).toMembershipReceipt(scope));
        }
        return new RetainedIcebergSnapshot(declaration, new SourceTableKey("tenant", new SchemaTableName("db", "tbl")),
                java.util.UUID.fromString(operations.current().uuid()), ROOT, metadata,
                snapshot.snapshotId(), snapshot.sequenceNumber(),
                CatalogObjectMembership.retained(scope, receipts.iterator()).digest(scope), members);
    }

    private static DataFile candidateData(StagedFileIO staging, String uri, long... ids) throws IOException {
        Path path = staging.local(uri);
        Files.createDirectories(path.getParent());
        writeParquet(path, ids);
        return DataFiles.builder(SPEC).withPath(uri).withFormat("PARQUET")
                .withFileSizeInBytes(Files.size(path)).withRecordCount(ids.length).build();
    }

    private static EqualityDeleteWriter<Record> equalityWriter(OutputFile output, PartitionSpec spec) throws IOException {
        return Parquet.writeDeletes(output).withSpec(spec).createWriterFunc(GenericParquetWriter::create)
                .equalityFieldIds(1).rowSchema(SCHEMA.select("id")).buildEqualityWriter();
    }

    private static String relative(String uri) { return uri.substring(ROOT.length() + 1); }

    private record SnapshotFixture(IcebergRetainedSnapshotClosure.Selection selection,
            Map<String, ExactObjectRevision> receipts, String deleteUri, String equalityUri) {}

    /** Local test staging only; SDK owns manifest/list/metadata creation, not a fabricated catalog response. */
    private static final class StagedOperations implements TableOperations {
        private final StagedFileIO io;
        private TableMetadata current = TableMetadata.newTableMetadata(SCHEMA, SPEC, ROOT,
                Map.of(TableProperties.FORMAT_VERSION, "2", TableProperties.MANIFEST_MERGE_ENABLED, "false"));

        private StagedOperations(StagedFileIO io) { this.io = io; }
        @Override public TableMetadata current() { return current; }
        @Override public TableMetadata refresh() { return current; }
        @Override public FileIO io() { return io; }
        @Override public LocationProvider locationProvider() { return LocationProviders.locationsFor(ROOT, current.properties()); }
        @Override public String metadataFileLocation(String name) { return ROOT + "/metadata/" + name; }
        @Override public void commit(TableMetadata base, TableMetadata updated) {
            if (base != current) throw new IllegalStateException("Staged SDK metadata advanced");
            current = updated;
        }
    }

    private static final class StagedFileIO implements FileIO {
        private final Path directory;

        private StagedFileIO(Path directory) { this.directory = directory; }
        private Path local(String uri) { return directory.resolve(relative(uri)); }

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

    private static void assertSignedRequests(List<Request> requests) {
        assertThat(requests).allSatisfy(request -> {
            assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256").contains(ACCESS, "cn-hangzhou");
            assertThat(request.token()).isEqualTo(TOKEN);
        });
    }

    static OssObjectStoreAccessorProvider provider(SSLContext tls) {
        return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider(ACCESS, "fixture-secret", TOKEN), tls);
    }

    static ObjectLocation location(OssVersionedObjectFixture wire) {
        return ObjectLocation.forRoot("retained-iceberg", StorageType.OSS, ROOT, wire.endpoint(),
                "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
    }

    private static ExactObjectRevision upload(ObjectStoreAccessor accessor, ObjectLocation location,
            String path, Path local) throws IOException {
        try (var input = Files.newInputStream(local)) {
            return accessor.putReservedRevision(location, path, input, Files.size(local), "application/octet-stream");
        }
    }

    private static String replace(ObjectStoreAccessor accessor, ObjectLocation location, String path, Path local)
            throws IOException {
        try (var input = Files.newInputStream(local)) {
            return accessor.put(location, path, input, Files.size(local), "application/octet-stream").immutableVersionId();
        }
    }

    private static void writeParquet(Path path, long... ids) throws IOException {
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

    private static ManifestFile writeManifest(Path path, long size, long rows, long snapshot) throws IOException {
        var data = DataFiles.builder(SPEC).withPath(ROOT + "/" + DATA).withFormat("PARQUET")
                .withFileSizeInBytes(size).withRecordCount(rows).build();
        var writer = ManifestFiles.write(2, SPEC, manifestOutput(path), snapshot);
        try (writer) {
            writer.add(data, 1L);
        }
        return writer.toManifestFile();
    }

    private static OutputFile manifestOutput(Path path) {
        var local = org.apache.iceberg.Files.localOutput(path.toFile());
        return new OutputFile() {
            @Override public PositionOutputStream create() { return local.create(); }
            @Override public PositionOutputStream createOrOverwrite() { return local.createOrOverwrite(); }
            @Override public String location() { return ROOT + "/" + MANIFEST; }
            @Override public InputFile toInputFile() { return local.toInputFile(); }
        };
    }

    static OssVersionedObjectFixture versionedWire(SSLContext tls) throws IOException {
        return new OssVersionedObjectFixture(tls, bytes -> {
            var crc = new CRC64();
            crc.update(bytes, 0, bytes.length);
            return crc.getValue();
        });
    }

    @Test
    void externalClosureTransportAuthorityCannotBeSerialized() throws IOException {
        var closure = new IcebergExternalClosureFileIO(null, Map.of(), null);
        try (var output = new java.io.ObjectOutputStream(new java.io.ByteArrayOutputStream())) {
            assertThatThrownBy(() -> output.writeObject(closure)).isInstanceOf(java.io.NotSerializableException.class)
                    .hasMessage("External Iceberg transport authority is local only");
        }
    }
}
