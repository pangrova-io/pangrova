package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.file.ReadOnlyObjectStoreAccessor;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLContext;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK format output and real PostgreSQL receipt transaction fixture; no production catalog publication. */
final class IcebergReservedWriterScenario {
    private static final String ROOT = "oss://fixture-bucket/root";
    private static final String DATA = ROOT + "/data/direct.parquet";
    private static final String DELETE = ROOT + "/data/direct-delete.parquet";
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).build();
    private static final IcebergReservedFileIO.Limits LIMITS =
            new IcebergReservedFileIO.Limits(1024 * 1024, 2 * 1024 * 1024, 256, 4);

    private IcebergReservedWriterScenario() {}

    static void run(String url, String user, String password, Path directory) throws Exception {
        try (var ledger = new IcebergReceiptLedgerFixture(url, user, password);
                var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("reserved-sdk", "localhost", false)), bytes -> {
                    var crc = new CRC64();
                    crc.update(bytes, 0, bytes.length);
                    return crc.getValue();
                })) {
            SSLContext tls = TestHttpsEndpoint.trustContext(ca.root());
            var location = IcebergRetainedFileIOTest.location(wire);
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), ROOT);
            var spool = Files.createDirectory(directory.resolve("spool"));
            var selected = authorSnapshot(ledger, tls, location, scope, spool);
            var durable = new HashMap<>(ledger.verified("sdk-first", scope));
            durable.putAll(ledger.verified("sdk-write", scope));
            assertThat(durable).containsExactlyInAnyOrderEntriesOf(selected.inventory);
            assertThat(wire.requests().stream().filter(req -> req.method().equals("PUT"))).hasSize(selected.inventory.size());
            assertThat(wire.requests()).allSatisfy(req -> {
                assertThat(req.method()).isNotEqualTo("DELETE");
                assertThat(req.authorization()).startsWith("OSS4-HMAC-SHA256");
                assertThat(req.token()).isEqualTo("fixture-token");
            });
            verifyRetained(selected, wire, tls, location, scope);
            verifyReadCancellation(ledger, selected, wire, tls, location, scope, spool);
            verifyUnknownAcknowledgment(ledger, wire, tls, location, scope, spool);
            verifyAcknowledgedRecovery(ledger, wire, tls, location, scope, spool);
            verifySpoolLimit(ledger, wire, tls, location, scope, spool);
            verifyBoundedLargeWrite(ledger, wire, tls, location, scope, spool);
            try (var files = Files.list(spool)) {
                assertThat(files).isEmpty();
            }
        }
    }

    private static First authorFirst(IcebergReceiptLedgerFixture ledger, SSLContext tls,
            ObjectLocation location, CatalogObjectMembership.Scope scope, Path spool) throws IOException {
        try (var stage = IcebergReservedFileIO.open("sdk-first", scope, location,
                IcebergRetainedFileIOTest.provider(tls), ledger, spool, LIMITS, Map.of())) {
            var ops = new SdkOperations(stage, TableMetadata.newTableMetadata(SCHEMA, SPEC, ROOT,
                    Map.of(TableProperties.FORMAT_VERSION, "2", TableProperties.MANIFEST_MERGE_ENABLED, "false")));
            var table = new BaseTable(ops, "reserved-iceberg");
            DataWriter<Record> writer = Parquet.writeData(stage.newOutputFile(DATA)).schema(SCHEMA)
                    .withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
            try (writer) {
                for (long id : List.of(1L, 2L, 3L)) {
                    var row = GenericRecord.create(SCHEMA);
                    row.setField("id", id);
                    writer.write(row);
                }
            }
            table.newFastAppend().appendFile(writer.toDataFile()).commit();
            return new First(ops.metadataUri, stage.freeze());
        }
    }

    private static Selected authorSnapshot(IcebergReceiptLedgerFixture ledger, SSLContext tls,
            ObjectLocation location, CatalogObjectMembership.Scope scope, Path spool) throws IOException {
        var first = authorFirst(ledger, tls, location, scope, spool);
        // Borrow only the durable original parent receipts, not the process-local
        // stage inventory or current-key metadata, in the next operation.
        var admitted = ledger.verified("sdk-first", scope);
        assertThat(admitted).containsExactlyInAnyOrderEntriesOf(first.inventory);
        try (var stage = IcebergReservedFileIO.open("sdk-write", scope, location,
                IcebergRetainedFileIOTest.provider(tls), ledger, spool, LIMITS, admitted)) {
            var base = TableMetadataParser.read(stage.newInputFile(first.metadataUri));
            var ops = new SdkOperations(stage, base);
            var table = new BaseTable(ops, "reserved-iceberg");
            PositionDeleteWriter<Record> deletes = Parquet.writeDeletes(stage.newOutputFile(DELETE))
                    .withSpec(table.spec()).buildPositionWriter();
            try (deletes) {
                deletes.write(PositionDelete.<Record>create().set(DATA, 1));
            }
            table.newRowDelta().addDeletes(deletes.toDeleteFile()).commit();
            var snapshot = table.currentSnapshot();
            var selection = new IcebergRetainedSnapshotClosure.Selection(ops.current().uuid(), table.location(),
                    ops.metadataUri, snapshot.snapshotId(), snapshot.sequenceNumber());
            List<CatalogObjectMembership.Required> required = new ArrayList<>();
            required.add(new CatalogObjectMembership.Required(ops.metadataUri, -1));
            required.add(new CatalogObjectMembership.Required(snapshot.manifestListLocation(), -1));
            required.add(new CatalogObjectMembership.Required(DATA, admitted.get(DATA).bytes()));
            required.add(new CatalogObjectMembership.Required(DELETE, deletes.toDeleteFile().fileSizeInBytes()));
            for (var manifest : snapshot.allManifests(stage)) {
                required.add(new CatalogObjectMembership.Required(manifest.path(), manifest.length()));
            }
            required.sort(Comparator.comparing(CatalogObjectMembership.Required::uri));
            assertThatThrownBy(() -> stage.newOutputFile(DATA).createOrOverwrite()).hasMessageContaining("reuse");
            var inventory = stage.freeze();
            assertThatThrownBy(() -> stage.newOutputFile(ROOT + "/later")).hasMessageContaining("cannot admit");
            return new Selected(selection, List.copyOf(required), inventory);
        }
    }

    private static void verifyRetained(Selected selected, OssVersionedObjectFixture wire,
            SSLContext tls, ObjectLocation location, CatalogObjectMembership.Scope scope) throws IOException {
        var receipts = selected.required.stream().map(row -> selected.inventory.get(row.uri())).toList();
        var membership = CatalogObjectMembership.verify(scope, selected.required.iterator(), receipts.iterator());
        assertThat(membership.digest(scope)).isEqualTo(CatalogObjectMembership.retained(scope, receipts.iterator()).digest(scope));
        Map<String, ExactObjectRevision> revisions = new HashMap<>();
        for (var receipt : receipts) {
            String relative = receipt.uri().substring(ROOT.length() + 1);
            revisions.put(receipt.uri(), location.exactRevision(relative, receipt.version(), receipt.bytes()));
        }
        wire.clearRequests();
        try (var retained = IcebergRetainedFileIO.open(ROOT, location,
                IcebergRetainedFileIOTest.provider(tls), revisions, 256, 4)) {
            var evidence = IcebergRetainedSnapshotClosure.verify(selected.selection, retained);
            assertThat(evidence.manifests()).isEqualTo(2);
            assertThat(evidence.dataFiles()).isEqualTo(1);
            assertThat(evidence.deleteFiles()).isEqualTo(1);
        }
        assertThat(wire.requests()).allSatisfy(req -> {
            assertThat(req.method()).isIn("HEAD", "GET");
            String uri = "oss:/" + req.path();
            assertThat(req.query()).isEqualTo("versionId=" + revisions.get(uri).versionId());
            if (req.method().equals("GET")) assertThat(req.bytes()).isBetween(1, 256);
        });
    }

    private static void verifyReadCancellation(IcebergReceiptLedgerFixture ledger, Selected selected,
            OssVersionedObjectFixture wire, SSLContext tls, ObjectLocation location,
            CatalogObjectMembership.Scope scope, Path spool) throws IOException {
        var receipt = selected.inventory.get(DATA);
        String relative = DATA.substring(ROOT.length() + 1);
        var revision = location.exactRevision(relative, receipt.version(), receipt.bytes());
        var stopped = new AtomicBoolean();
        var cancelled = new CancellationException("original task stopped");
        Runnable local = () -> {
            if (stopped.get()) throw cancelled;
        };
        wire.clearRequests();
        try (var retained = IcebergRetainedFileIO.open(ROOT, location,
                IcebergRetainedFileIOTest.provider(tls), Map.of(DATA, revision), 16, 1, local)) {
            var input = retained.newInputFile(DATA);
            try (var stream = input.newStream()) {
                assertThat(stream.read()).isEqualTo((int) 'P');
                stream.seek(2);
                stopped.set(true);
                // The SDK has a fully buffered Parquet header. A cache hit must still check its owner.
                assertThatThrownBy(stream::read).isSameAs(cancelled);
                assertThatThrownBy(stream::read).hasMessageContaining("closed");
                assertThatThrownBy(input::newStream).isSameAs(cancelled);
            }
        }
        assertThat(wire.requests()).extracting(request -> request.method()).containsExactly("HEAD", "GET");
        assertThat(wire.requests()).allSatisfy(request ->
                assertThat(request.query()).isEqualTo("versionId=" + receipt.version()));

        wire.clearRequests();
        stopped.set(false);
        var provider = IcebergRetainedFileIOTest.provider(tls);
        var member = new CatalogObjectMembership.Required(DATA, receipt.bytes());
        // Keep the real group meter and lease. Stop the task after the first debit
        // while the authority callback is returning, before its GET can be issued.
        try (var stage = IcebergReservedFileIO.open("sdk-read", scope, location, provider,
                     ledger, spool, LIMITS, Map.of(DATA, receipt));
                var group = stage.openGroupRead(List.of(member), 16, () -> stopped.set(true))) {
            var file = new IcebergExactInputFile(DATA, relative, revision, location,
                    provider.accessor(location.profile()), 16, stage, local);
            try (var stream = file.newStream()) {
                assertThatThrownBy(stream::read).isSameAs(cancelled);
                assertThatThrownBy(stream::read).hasMessageContaining("closed");
            }
            assertThatThrownBy(() -> stage.chargeRange(DATA, 1)).isInstanceOf(IOException.class)
                    .hasMessageContaining("original input budget");
        }
        assertThat(wire.requests()).extracting(request -> request.method()).containsExactly("HEAD");
    }

    private static void verifyUnknownAcknowledgment(IcebergReceiptLedgerFixture ledger,
            OssVersionedObjectFixture wire, SSLContext tls, ObjectLocation location,
            CatalogObjectMembership.Scope scope, Path spool) throws IOException {
        String lost = ROOT + "/metadata/lost-ack.bin";
        wire.clearRequests();
        wire.omitPutVersion(true);
        try (var stage = IcebergReservedFileIO.open("lost-ack", scope, location,
                IcebergRetainedFileIOTest.provider(tls), ledger, spool, LIMITS, Map.of())) {
            var output = stage.newOutputFile(lost).create();
            output.write(7);
            assertThatThrownBy(output::close).isInstanceOf(RuntimeException.class);
            assertThatThrownBy(output::close).isInstanceOf(IOException.class);
            assertThatThrownBy(stage::freeze).hasMessageContaining("cannot freeze");
        } finally {
            wire.omitPutVersion(false);
        }
        assertThat(ledger.state(lost)).isEqualTo("STARTED");
        assertThat(wire.requests().stream().filter(req -> req.method().equals("PUT"))).hasSize(1);
        try (var stage = IcebergReservedFileIO.open("another-owner", scope, location,
                IcebergRetainedFileIOTest.provider(tls), ledger, spool, LIMITS, Map.of())) {
            var output = stage.newOutputFile(lost).createOrOverwrite();
            output.write(7);
            assertThatThrownBy(output::close).isInstanceOf(IOException.class);
        }
        assertThat(wire.requests().stream().filter(req -> req.method().equals("PUT"))).hasSize(1);
        assertThat(ledger.state(lost)).isEqualTo("STARTED");
    }

    private static void verifyAcknowledgedRecovery(IcebergReceiptLedgerFixture ledger,
            OssVersionedObjectFixture wire, SSLContext tls, ObjectLocation location,
            CatalogObjectMembership.Scope scope, Path spool) throws IOException {
        String path = ROOT + "/metadata/recover.bin";
        wire.clearRequests();
        byte[] bytes = {3, 4, 5};
        String sha = Sha256Digests.sha256Hex(bytes);
        try (var provider = IcebergRetainedFileIOTest.provider(tls)) {
            var objects = new IcebergExactObjectScope(ROOT, location, provider);
            var accessor = provider.accessor(location.profile());
            var readOnly = new IcebergReservedObjectWriter("recover", scope, objects, location,
                    ReadOnlyObjectStoreAccessor.of(accessor), ledger);
            assertThatThrownBy(() -> readOnly.upload(path, new ByteArrayInputStream(bytes), bytes.length, sha))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThat(ledger.state(path)).isNull();
            var writer = new IcebergReservedObjectWriter("recover", scope, objects, location, accessor, ledger);
            String relative = "data/" + "a".repeat(1024 - location.baseKey().length() - 1 - "data/".length());
            String tooLong = ROOT + "/" + relative;
            assertThat(location.exactTarget(relative, bytes.length).objectKey()).hasSize(1024);
            assertThatThrownBy(() -> writer.upload(tooLong, new ByteArrayInputStream(bytes), bytes.length, sha))
                    .hasMessageContaining("byte limit");
            assertThat(ledger.state(tooLong)).isNull();
            assertThat(wire.requests()).isEmpty();
        }
        ledger.failConfirmation = true;
        try (var stage = IcebergReservedFileIO.open("recover", scope, location,
                IcebergRetainedFileIOTest.provider(tls), ledger, spool, LIMITS, Map.of())) {
            var output = stage.newOutputFile(path).create();
            output.write(new byte[]{3, 4, 5});
            assertThatThrownBy(output::close).hasMessageContaining("fixture confirmation interruption");
        } finally {
            ledger.failConfirmation = false;
        }
        assertThat(ledger.state(path)).isEqualTo("ACKNOWLEDGED");
        assertThat(wire.requests().stream().filter(req -> req.method().equals("PUT"))).hasSize(1);
        try (var provider = IcebergRetainedFileIOTest.provider(tls)) {
            var writer = new IcebergReservedObjectWriter("recover", scope,
                    new IcebergExactObjectScope(ROOT, location, provider), location,
                    ReadOnlyObjectStoreAccessor.of(provider.accessor(location.profile())), ledger);
            var slot = ledger.slot(path);
            var receipt = writer.recoverAcknowledged(slot);
            assertThat(receipt.sha256()).isEqualTo(slot.sha256());
            assertThat(writer.recoverAcknowledged(slot)).isEqualTo(receipt);
        }
        assertThat(ledger.state(path)).isEqualTo("VERIFIED");
        assertThat(wire.requests().stream().filter(req -> req.method().equals("PUT"))).hasSize(1);
    }

    private static void verifySpoolLimit(IcebergReceiptLedgerFixture ledger, OssVersionedObjectFixture wire,
            SSLContext tls, ObjectLocation location, CatalogObjectMembership.Scope scope, Path spool) throws IOException {
        String path = ROOT + "/metadata/too-large.bin";
        wire.clearRequests();
        try (var stage = IcebergReservedFileIO.open("spool", scope, location,
                IcebergRetainedFileIOTest.provider(tls), ledger, spool,
                new IcebergReservedFileIO.Limits(8, 8, 64, 1), Map.of())) {
            var output = stage.newOutputFile(path).create();
            assertThatThrownBy(() -> output.write(new byte[9])).isInstanceOf(IOException.class);
            assertThatThrownBy(output::close).isInstanceOf(IOException.class);
            assertThatThrownBy(stage::freeze).hasMessageContaining("cannot freeze");
        }
        assertThat(wire.requests()).isEmpty();
        assertThat(ledger.state(path)).isNull();

        String first = ROOT + "/metadata/spool-first.bin";
        String second = ROOT + "/metadata/spool-second.bin";
        try (var stage = IcebergReservedFileIO.open("aggregate-spool", scope, location,
                IcebergRetainedFileIOTest.provider(tls), ledger, spool,
                new IcebergReservedFileIO.Limits(8, 8, 64, 1), Map.of())) {
            var output = stage.newOutputFile(first).create();
            output.write(1);
            assertThatThrownBy(() -> stage.newOutputFile(second).create()).hasMessageContaining("aggregate draft");
            assertThatThrownBy(output::close).hasMessageContaining("no remaining write admission");
        }
        assertThat(wire.requests()).isEmpty();
        assertThat(ledger.state(first)).isNull();
        assertThat(ledger.state(second)).isNull();
    }

    private static void verifyBoundedLargeWrite(IcebergReceiptLedgerFixture ledger,
            OssVersionedObjectFixture wire, SSLContext tls, ObjectLocation location,
            CatalogObjectMembership.Scope scope, Path spool) throws IOException {
        String path = ROOT + "/data/large-stream.bin";
        long size = 16L * 1024 * 1024 + 17;
        byte[] chunk = new byte[64 * 1024];
        java.util.Arrays.fill(chunk, (byte) 17);
        var digest = Sha256Digests.sha256();
        wire.clearRequests();
        try (var stage = IcebergReservedFileIO.open("large", scope, location,
                IcebergRetainedFileIOTest.provider(tls), ledger, spool,
                new IcebergReservedFileIO.Limits(24L * 1024 * 1024, 24L * 1024 * 1024, 256, 1), Map.of())) {
            try (var output = stage.newOutputFile(path).create()) {
                for (long remaining = size; remaining > 0;) {
                    int count = (int) Math.min(remaining, chunk.length);
                    output.write(chunk, 0, count);
                    digest.update(chunk, 0, count);
                    remaining -= count;
                }
            }
            var receipt = stage.freeze().get(path);
            assertThat(receipt.bytes()).isEqualTo(size);
            assertThat(receipt.sha256()).isEqualTo(java.util.HexFormat.of().formatHex(digest.digest()));
        }
        assertThat(ledger.state(path)).isEqualTo("VERIFIED");
        assertThat(wire.requests().stream().filter(req -> req.method().equals("PUT"))).hasSize(1);
        assertThat(wire.requests().stream().filter(req -> req.method().equals("GET") && req.bytes() != 0)
                .map(OssVersionedObjectFixture.Request::bytes)).containsExactly(8 * 1024 * 1024, 8 * 1024 * 1024, 17);
    }

    private record First(String metadataUri, Map<String, CatalogObjectMembership.Receipt> inventory) {}

    private record Selected(IcebergRetainedSnapshotClosure.Selection selection,
            List<CatalogObjectMembership.Required> required, Map<String, CatalogObjectMembership.Receipt> inventory) {}

    /** SDK commit hook writes real metadata through the stage; this is deliberately not a catalog CAS. */
    private static final class SdkOperations implements TableOperations {
        private final FileIO stage;
        private TableMetadata current;
        private String metadataUri;

        private SdkOperations(FileIO stage, TableMetadata current) {
            this.stage = stage;
            this.current = current;
        }
        @Override public TableMetadata current() { return current; }
        @Override public TableMetadata refresh() { return current; }
        @Override public FileIO io() { return stage; }
        @Override public LocationProvider locationProvider() { return LocationProviders.locationsFor(ROOT, current.properties()); }
        @Override public String metadataFileLocation(String name) { return ROOT + "/metadata/" + name; }
        @Override public void commit(TableMetadata base, TableMetadata updated) {
            if (base != current) throw new IllegalStateException("Staged SDK metadata advanced");
            String next = metadataFileLocation(UUID.randomUUID() + ".metadata.json");
            TableMetadataParser.write(updated, stage.newOutputFile(next));
            metadataUri = next;
            current = updated;
        }
    }
}
