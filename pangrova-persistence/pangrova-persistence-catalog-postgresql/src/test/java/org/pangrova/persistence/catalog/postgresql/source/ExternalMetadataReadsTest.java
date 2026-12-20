package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Selection;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.UploadedPart;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExternalMetadataReadsTest {
    @Test
    void bindsActualFixedRevisionsAndIndependentlyReadsBothBodiesWithinOriginalGrant() throws Exception {
        String root = "s3://fixture/external";
        String table = root + "/events";
        var route = ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.S3, root,
                "https://s3.fixture.example", "us-east-1", Map.of(), Map.of("path-style-access", "true"));
        byte[] snapshot = "sdk-snapshot".getBytes(StandardCharsets.UTF_8);
        byte[] schema = "sdk-schema".getBytes(StandardCharsets.UTF_8);
        var snapshotRevision = route.exactRevision("events/snapshot/snapshot-7", "snapshot-v7", snapshot.length);
        var schemaRevision = route.exactRevision("events/schema/schema-3", "schema-v3", schema.length);
        var accessor = new FixtureAccessor(Map.of(snapshotRevision, snapshot, schemaRevision, schema));
        long observationBudget = (long) snapshot.length + schema.length;
        var selection = new Selection(root, table + "/snapshot/snapshot-7", 7,
                route.revisionScopeSha256(), observationBudget);
        var checkpoints = new AtomicInteger();
        var reader = new ExternalMetadataReads(selection, route, accessor, checkpoints::incrementAndGet);
        var first = selection.read(reader, selection.metadataUri(), observationBudget);
        var second = selection.read(reader, table + "/schema/schema-3", schema.length);
        var observed = selection.observed(table, Sha256Digests.sha256Hex(schema), Optional.empty(),
                "original-sdk-snapshot", List.of(first.receipt(), second.receipt()));
        assertThat(reader.requireObserved(observed)).isSameAs(observed);
        var payload = JdbcExternalTableMetadata.MetadataPayload.from("paimon", observed);
        byte[] wire = JsonMapperFactory.shared().writeValueAsBytes(payload);
        var decoded = JsonMapperFactory.shared().readValue(wire, JdbcExternalTableMetadata.MetadataPayload.class);
        assertThat(selection.requireObservation(decoded.observation())).isEqualTo(observed);
        assertThat(decoded.tableIdentity()).isNull();
        reader.verifyReadback();
        assertThat(accessor.heads).containsExactly("events/snapshot/snapshot-7", "events/schema/schema-3");
        assertThat(accessor.stats).containsExactly(snapshotRevision, schemaRevision);
        assertThat(accessor.reads).containsExactly(snapshotRevision, schemaRevision, snapshotRevision, schemaRevision);
        var replay = new ExternalMetadataReads(selection, route, accessor, checkpoints::incrementAndGet,
                Optional.of(decoded.observation()));
        var replaySnapshot = selection.read(replay, selection.metadataUri(), observationBudget);
        var replaySchema = selection.read(replay, table + "/schema/schema-3", schema.length);
        assertThat(replaySnapshot.receipt()).isEqualTo(first.receipt());
        assertThat(replaySchema.receipt()).isEqualTo(second.receipt());
        replay.requireObserved(observed);
        replay.verifyReadback();
        // A replay never resolves the current provider version of either metadata object again.
        assertThat(accessor.heads).containsExactly("events/snapshot/snapshot-7", "events/schema/schema-3");
        assertThat(accessor.reads).containsExactly(snapshotRevision, schemaRevision, snapshotRevision, schemaRevision,
                snapshotRevision, schemaRevision, snapshotRevision, schemaRevision);
        assertThat(checkpoints.get()).isPositive();
    }

    @Test
    void metadataAndIndependentDigestCloseEachExactWindowBeforeTheNextRead() throws Exception {
        String root = "s3://fixture/external";
        var route = ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.S3, root,
                "https://s3.fixture.example", "us-east-1", Map.of(), Map.of("path-style-access", "true"));
        int window = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
        byte[] bytes = new byte[window + 3];
        bytes[window - 1] = 11;
        bytes[window] = 12;
        bytes[window + 2] = 13;
        var revision = route.exactRevision("events/manifest", "manifest-v1", bytes.length);
        var accessor = new FixtureAccessor(Map.of(revision, bytes));
        var selection = new Selection(root, root + "/events/manifest", 1, route.revisionScopeSha256(), bytes.length);
        var reader = new ExternalMetadataReads(selection, route, accessor, () -> {});
        var object = reader.read(selection.metadataUri(), bytes.length);
        assertThat(object.receipt().sha256()).isEqualTo(Sha256Digests.sha256Hex(bytes));
        reader.verifyReadback();
        assertThat(accessor.offsets).containsExactly(0L, (long) window, 0L, (long) window);
        assertThat(accessor.open).isFalse();
    }

    @Test
    void closureReadbackFailsBeforeIoOnBudgetAndHashesOnlyAdmittedProviderVersions() throws Exception {
        String root = "s3://fixture/external";
        String path = "metadata/v7.json";
        var route = ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.S3, root,
                "https://s3.fixture.example", "us-east-1", Map.of(), Map.of("path-style-access", "true"));
        byte[] original = "snapshot".getBytes(StandardCharsets.UTF_8);
        var revision = route.exactRevision(path, "v7-exact", original.length);
        var later = route.exactRevision(path, "v8-exact", original.length);
        var actual = new FixtureAccessor(Map.of(revision, original, later, new byte[original.length]));
        var id = new ExternalIcebergReadClosure.Identity(
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment("ice", "original", 1L),
                "tenant", "schema", "table", "original", root,
                java.util.UUID.fromString("fce806b8-14bf-446a-a353-2442abfc6ba0"),
                7L, 3L, root + "/" + path, Sha256Digests.sha256Hex(original), route.revisionScopeSha256());
        var receipt = new org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt(
                id.metadataUri(), revision, Sha256Digests.sha256Hex(original));
        var body = new ExternalIcebergReadClosure.Body(ExternalIcebergReadClosure.PROFILE, id, List.of(receipt));
        assertThatThrownBy(() -> ExternalIcebergClosureReadback.verify(
                body, route, actual, original.length - 1L, () -> {}))
                .hasMessage("External Iceberg readback exceeds its admitted I/O budget");
        assertThat(actual.stats).isEmpty();
        assertThat(actual.reads).isEmpty();
        ExternalIcebergClosureReadback.verify(body, route, actual, original.length, () -> {});
        assertThat(actual.heads).isEmpty();
        assertThat(actual.stats).containsExactly(revision);
        assertThat(actual.reads).containsExactly(revision);
        var replaced = new FixtureAccessor(Map.of(revision, original, later, original));
        replaced.observed = later;
        assertThatThrownBy(() -> ExternalIcebergClosureReadback.verify(
                body, route, replaced, original.length, () -> {}))
                .isInstanceOf(java.io.IOException.class).hasMessageContaining("admitted revision");
        assertThat(replaced.stats).containsExactly(revision);
        assertThat(replaced.reads).isEmpty();
        var alteredBody = new FixtureAccessor(Map.of(revision, new byte[original.length]));
        assertThatThrownBy(() -> ExternalIcebergClosureReadback.verify(
                body, route, alteredBody, original.length, () -> {}))
                .hasMessage("External metadata readback differs from its original receipt");
    }

    private static final class FixtureAccessor implements ObjectStoreAccessor {
        private final Map<ExactObjectRevision, byte[]> objects;
        private final List<Long> offsets = new ArrayList<>();
        private boolean open;
        private ExactObjectRevision observed;
        private final List<String> heads = new ArrayList<>();
        private final List<ExactObjectRevision> stats = new ArrayList<>();
        private final List<ExactObjectRevision> reads = new ArrayList<>();

        FixtureAccessor(Map<ExactObjectRevision, byte[]> objects) {
            this.objects = objects;
        }

        @Override public StorageType storageType() { return StorageType.S3; }
        @Override public boolean supportsExactVersionReads() { return true; }

        @Override public FileStat head(ObjectLocation location, String path) {
            heads.add(path);
            var revision = objects.keySet().stream()
                    .filter(value -> location.key(path).equals(value.objectKey())).findFirst().orElseThrow();
            return stat(location, revision);
        }

        @Override public FileStat statRevision(ObjectLocation location, ExactObjectRevision revision) {
            stats.add(revision);
            return stat(location, observed == null ? revision : observed);
        }

        private FileStat stat(ObjectLocation location, ExactObjectRevision revision) {
            assertThat(objects).containsKey(revision);
            return new FileStat(location.requireRevisionPath(storageType(), revision),
                    revision.sizeBytes(), Instant.EPOCH, null, null, revision.versionId(), null, revision.versionId());
        }

        @Override public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision revision,
                long offset, long length) {
            stat(location, revision);
            assertThat(open).isFalse();
            assertThat(length).isEqualTo(Math.min(revision.sizeBytes() - offset,
                    ExactObjectRangeTransfer.MAX_RANGE_BYTES));
            reads.add(revision);
            offsets.add(offset);
            open = true;
            return new ByteArrayInputStream(objects.get(revision), Math.toIntExact(offset), Math.toIntExact(length)) {
                @Override public void close() throws java.io.IOException {
                    super.close();
                    open = false;
                }
            };
        }

        @Override public InputStream openRange(ObjectLocation l, String p, long o, long n, String version) {
            throw new AssertionError("The metadata owner reads only admitted immutable revisions");
        }

        @Override public FileStat put(ObjectLocation l, String p, InputStream in, long n, String type) {
            throw new AssertionError("Metadata observation does not write");
        }

        @Override public MultipartUpload beginMultipart(ObjectLocation l, String p, String type) {
            throw new AssertionError("Metadata observation does not write");
        }

        @Override public UploadedPart uploadPart(MultipartUpload u, int part, InputStream in, long n) {
            throw new AssertionError("Metadata observation does not write");
        }

        @Override public FileStat completeMultipart(MultipartUpload u, List<UploadedPart> parts) {
            throw new AssertionError("Metadata observation does not write");
        }

        @Override public void abortMultipart(MultipartUpload upload) {
            throw new AssertionError("Metadata observation does not write");
        }

        @Override public FileListing list(ObjectLocation l, String p, String token, int limit) {
            throw new AssertionError("Metadata observation does not list");
        }

        @Override public void delete(ObjectLocation l, String p, String version) {
            throw new AssertionError("Metadata observation does not delete");
        }
    }
}
