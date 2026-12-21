package org.pangrova.connector.paimon;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonObjectReservationAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonDraftReadbackTest {
    @Test
    void exactDraftUsesOriginalAcknowledgementAndNeverPutsAnUnaffordableOutput() throws Exception {
        for (var type : List.of(StorageType.S3, StorageType.OSS)) {
            var fixture = fixture(type);
            int window = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
            byte[] bytes = new byte[window + 7];
            bytes[0] = 17;
            bytes[window + 6] = 3;
            String sha = Sha256Digests.sha256Hex(bytes);
            var meter = new PaimonStageReadBudget(bytes.length + 3L);
            meter.accept(3);
            var writer = fixture.writer(meter);
            var result = writer.writeDraft(fixture.uri("original"), new ByteArrayInputStream(bytes), bytes.length, sha);
            assertThat(result.receipt()).isEqualTo(result.slot().verified(fixture.ledger().acknowledged, sha));
            assertThat(meter.charged()).isEqualTo(bytes.length + 3L);
            assertThat(fixture.store().ranges).containsExactly((long) window, 7L);
            assertThatThrownBy(() -> writer.writeDraft(fixture.uri("too-large"), new ByteArrayInputStream(bytes),
                    bytes.length, sha)).isInstanceOf(IOException.class).hasMessageContaining("complete output");
            fixture.assertNoNewWrite();
            assertThat(fixture.ledger().verified).isOne();
        }
    }

    @Test
    void providerReadFailureKeepsOriginalAcknowledgementForIndependentRecoveryWithoutAnotherPut() throws Exception {
        var fixture = fixture(StorageType.OSS);
        int window = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
        byte[] bytes = new byte[window + 7];
        bytes[0] = 5;
        var meter = new PaimonStageReadBudget(bytes.length);
        fixture.store().failNextRange = true;
        var writer = fixture.writer(meter);
        assertThatThrownBy(() -> writer.writeDraft(fixture.uri("original"), new ByteArrayInputStream(bytes),
                bytes.length, Sha256Digests.sha256Hex(bytes))).hasMessageContaining("ordinary response failure");
        fixture.assertNoNewWrite();
        assertThat(fixture.ledger().acknowledged).isNotNull();
        assertThat(fixture.ledger().verified).isZero();
        assertThat(meter.charged()).isEqualTo(window);
        meter.accept(7);
        var recoveryBudget = new PaimonStageReadBudget(bytes.length);
        var recovered = fixture.writer(recoveryBudget).verify(fixture.ledger().slot);
        assertThat(recovered.version()).isEqualTo(fixture.ledger().acknowledged.versionId());
        assertThat(recoveryBudget.charged()).isEqualTo(bytes.length);
        fixture.assertNoNewWrite();
        assertThat(fixture.ledger().verified).isOne();
        assertThat(fixture.store().ranges).containsExactly((long) window, (long) window, 7L);
    }

    private record Fixture(String root, ObjectLocation location, PaimonStagedObject.Plan plan,
            DraftStore store, DraftLedger ledger) {
        String uri(String file) { return root + "/manifest/" + file; }

        PaimonReservedObjectWriter writer(PaimonStageReadBudget budget) {
            return new PaimonReservedObjectWriter(plan, ledger, store, location, budget, () -> {});
        }

        void assertNoNewWrite() {
            assertThat(ledger.allocations).isOne();
            assertThat(ledger.starts).isOne();
            assertThat(store.puts).isOne();
        }
    }

    private static Fixture fixture(StorageType type) {
        String root = type.name().toLowerCase(Locale.ROOT) + "://bucket/warehouse/events";
        var location = ObjectLocation.forRoot("fixture", type, root, "https://localhost", "region",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"), Map.of());
        var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), root);
        var identity = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", UUID.randomUUID(), "main", "db", "events", scope, 0, "1".repeat(64));
        return new Fixture(root, location,
                new PaimonStagedObject.Plan(identity, UUID.randomUUID(), 0, "1".repeat(64)),
                new DraftStore(type), new DraftLedger());
    }

    private static final class DraftLedger implements PaimonObjectReservationAuthority {
        private PaimonStagedObject slot;
        private ExactObjectRevision acknowledged;
        private int allocations;
        private int starts;
        private int verified;

        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha) {
            allocations++;
            slot = new PaimonStagedObject(UUID.randomUUID(), plan, uri, bytes, sha);
            return slot;
        }

        @Override public void start(PaimonStagedObject selected) {
            assertThat(selected).isEqualTo(slot);
            starts++;
        }

        @Override public void acknowledge(PaimonStagedObject selected, ExactObjectRevision revision) {
            assertThat(selected).isEqualTo(slot);
            acknowledged = revision;
        }

        @Override public ExactObjectRevision observed(PaimonStagedObject selected) {
            assertThat(selected).isEqualTo(slot);
            return acknowledged;
        }

        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject selected,
                ExactObjectRevision revision, String digest) {
            assertThat(revision).isEqualTo(observed(selected));
            verified++;
            return selected.verified(revision, digest);
        }
    }

    private static final class DraftStore implements ObjectStoreAccessor {
        private final StorageType provider;
        private final List<Long> ranges = new ArrayList<>();
        private ExactObjectRevision acknowledged;
        private byte[] bytes;
        private int puts;
        private boolean failNextRange;

        DraftStore(StorageType provider) { this.provider = provider; }

        @Override public StorageType storageType() { return provider; }
        @Override public boolean supportsExactVersionReads() { return true; }
        @Override public boolean supportsReservedPut(ObjectLocation route) { return route.profile().type() == provider; }

        @Override public ExactObjectRevision.Target requireReservedPutTarget(ObjectLocation route, String path,
                long size) {
            return route.exactTarget(path, size);
        }

        @Override public ExactObjectRevision putReservedRevision(ObjectLocation route, String path,
                InputStream input, long size, String contentType) throws IOException {
            puts++;
            bytes = input.readAllBytes();
            assertThat(bytes).hasSize(Math.toIntExact(size));
            acknowledged = route.exactRevision(path, "original-version", size);
            return acknowledged;
        }

        @Override public FileStat statReservedRevision(ObjectLocation route, ExactObjectRevision revision) {
            assertThat(revision).isEqualTo(acknowledged);
            String path = route.requireRevisionPath(provider, revision);
            String version = revision.versionId();
            return new FileStat(path, revision.sizeBytes(), Instant.EPOCH, "etag", null, version, null, version);
        }

        @Override public InputStream openRevisionRange(ObjectLocation route, ExactObjectRevision revision,
                long offset, long length) throws IOException {
            assertThat(revision).isEqualTo(acknowledged);
            ranges.add(length);
            if (failNextRange) {
                failNextRange = false;
                throw new IOException("ordinary response failure");
            }
            return new ByteArrayInputStream(bytes, Math.toIntExact(offset), Math.toIntExact(length));
        }

        @Override public FileStat head(ObjectLocation route, String path) { throw unexpected(); }
        @Override public InputStream openRange(ObjectLocation route, String path, long offset, long length,
                String version) { throw unexpected(); }
        @Override public FileStat put(ObjectLocation route, String path, InputStream data, long size,
                String contentType) { throw unexpected(); }
        @Override public MultipartUpload beginMultipart(ObjectLocation route, String path, String contentType) {
            throw unexpected();
        }
        @Override public UploadedPart uploadPart(MultipartUpload upload, int partNumber, InputStream data, long size) {
            throw unexpected();
        }
        @Override public FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts) {
            throw unexpected();
        }
        @Override public void abortMultipart(MultipartUpload upload) { throw unexpected(); }
        @Override public FileListing list(ObjectLocation route, String prefix, String token, int pageSize) {
            throw unexpected();
        }
        @Override public void delete(ObjectLocation route, String path, String expectedVersion) { throw unexpected(); }
        private static AssertionError unexpected() { return new AssertionError("Unexpected object method"); }
    }
}
