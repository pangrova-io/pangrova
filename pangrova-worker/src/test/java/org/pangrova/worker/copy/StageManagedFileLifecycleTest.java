package org.pangrova.worker.copy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobInputStream;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner;
import org.pangrova.filesystem.api.blob.enums.ManagedPublicationPresence;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.local.blob.FileSystemBlobStorage;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.worker.exception.CopyPreparationHaltedException;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Stage producer and real local content bytes, with explicit test storage/admission ports. */
class StageManagedFileLifecycleTest {
    @TempDir Path directory;
    private static final String BACKEND = "b".repeat(64);
    private static final StorageProfile PROFILE = new StorageProfile("profile", StorageType.S3, "source",
            "files", "https://fixture.example", "us-east-1", Map.of(), Map.of("path-style-access", "true"));
    private static final ObjectLocation LOCATION = new ObjectLocation(PROFILE, "files");

    @Test
    void emptySourceUsesExactStatCanonicalContentAndVerifiedRetryWithoutSourcePayload() throws Exception {
        var source = new SourcePort(new byte[0]);
        var storage = new ManagedLocal(directory.resolve("objects"));
        var sink = new Sink(storage);
        var stager = stager(storage, Duration.ofMinutes(1));
        try (var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            var first = stager.stageManagedFile(() -> source, LOCATION, scope(0), null,
                    "text/plain", signer, sink, budget(0));
            assertThat(first.receipt().object().checksum()).isEqualTo(Sha256Digests.sha256Hex(new byte[0]));
            assertThat(source.stats).isOne();
            assertThat(source.reads).isZero();
            assertThat(storage.publications).isOne();
            assertThat(storage.emptyVerifications).isOne();
            var resumed = stager.stageManagedFile(() -> {
                throw new AssertionError("Retry must not acquire the source provider");
            }, LOCATION, scope(0), sink.prepared, "text/plain", signer, sink, budget(0));
            assertThat(resumed).isEqualTo(first);
            assertThat(storage.publications).isOne();
            assertThat(storage.emptyVerifications).isEqualTo(2);
            storage.unknownProbe = true;
            assertThatThrownBy(() -> stager.stageManagedFile(() -> {
                throw new AssertionError("Unqualified probe must not acquire the source provider");
            }, LOCATION, scope(0), sink.prepared, "text/plain", signer, sink, budget(0)))
                    .isInstanceOf(IOException.class).hasMessageContaining("definite presence or absence");
            assertThat(storage.publications).isOne();
            assertThat(storage.emptyVerifications).isEqualTo(2);
        }
        assertDraftsEmpty();
    }

    @Test
    void emptySourceStillRequiresTheExactManifestVersionBeforeAnyPublication() throws Exception {
        var source = new SourcePort(new byte[0]);
        source.statVersion = "another-version";
        var storage = new ManagedLocal(directory.resolve("objects"));
        var sink = new Sink(storage);
        try (var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            assertThatThrownBy(() -> stager(storage, Duration.ofMinutes(1)).stageManagedFile(
                    () -> source, LOCATION, scope(0), null, "text/plain", signer, sink, budget(0)))
                    .isInstanceOf(IOException.class).hasMessageContaining("historical stat");
            assertThat(source.stats).isOne();
            assertThat(source.reads).isZero();
            assertThat(storage.publications).isZero();
            assertThat(sink.prepared).isNull();
        }
        assertDraftsEmpty();
    }

    @Test
    void boundedActualProducerCopiesAndVerifiesWithExactCumulativeUsage() throws Exception {
        byte[] data = new byte[300_000];
        new java.util.Random(11).nextBytes(data);
        var source = new SourcePort(data);
        var storage = new ManagedLocal(directory.resolve("objects"));
        var sink = new Sink(storage);
        var budget = budget(data.length);
        try (var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            var verified = stager(storage, Duration.ofMinutes(1)).stageManagedFile(() -> source, LOCATION,
                    scope(data.length), null, "text/plain", signer, sink, budget);
            assertThat(verified.receipt().object().checksum()).isEqualTo(Sha256Digests.sha256Hex(data));
            assertThat(source.reads).isOne();
            assertThat(source.maximumReadBuffer).isLessThanOrEqualTo(64 * 1024);
            assertThat(budget.usage().getObjectStoreReadBytes()).isEqualTo(2L * data.length);
            assertThat(budget.usage().getObjectStoreWriteBytes()).isEqualTo(data.length);
            assertThat(budget.usage().getSpillBytes()).isEqualTo(data.length);
            assertThat(storage.publications).isOne();
        }
        assertDraftsEmpty();
    }

    @Test
    void cancellationAfterExactStatStopsPhysicalPayloadAndReleasesPrivateDraft() throws Exception {
        var source = new SourcePort(new byte[10]);
        var storage = new ManagedLocal(directory.resolve("objects"));
        var sink = new Sink(storage);
        var budget = budget(10);
        source.onStat = budget::cancel;
        try (var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            assertThatThrownBy(() -> stager(storage, Duration.ofMinutes(1)).stageManagedFile(
                    () -> source, LOCATION, scope(10), null, "text/plain", signer, sink, budget))
                    .isInstanceOfSatisfying(CopyPreparationHaltedException.class,
                            failure -> assertThat(failure.category()).isEqualTo(ErrorClass.ERROR_CLASS_CANCELLED));
            assertThat(source.stats).isOne();
            assertThat(source.reads).isZero();
            assertThat(storage.publications).isZero();
            assertThat(sink.prepared).isNull();
        }
        assertDraftsEmpty();
    }

    @Test
    void currentReceiptCanBeRetainedButExpiredPhaseCannotStartPublication() throws Exception {
        var source = new SourcePort(new byte[3]);
        var storage = new ManagedLocal(directory.resolve("objects"));
        var sink = new Sink(storage);
        sink.onPrepared = () -> {
            try {
                assertThat(new CountDownLatch(1).await(1200, TimeUnit.MILLISECONDS)).isFalse();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            }
        };
        try (var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            assertThatThrownBy(() -> stager(storage, Duration.ofSeconds(1)).stageManagedFile(
                    () -> source, LOCATION, scope(3), null, "text/plain", signer, sink, budget(3)))
                    .isInstanceOfSatisfying(CopyPreparationHaltedException.class,
                            failure -> assertThat(failure.category()).isEqualTo(ErrorClass.ERROR_CLASS_DEADLINE));
            assertThat(sink.prepared).isNotNull();
            assertThat(sink.verified).isNull();
            assertThat(storage.publications).isZero();
        }
        assertDraftsEmpty();
    }

    @Test
    void literalSourcePathAndExplicitAddressingUseTheResolvedStageRoot() throws Exception {
        String relativePath = "nested/a-file.txt";
        byte[] bytes = {11, 22, 33};
        var profile = new StageImportSourceHttp.Profile("profile", StorageType.S3, "source", "files",
                "https://fixture.example", "us-east-1", StorageAddressingMode.PATH_STYLE, "incarnation", 1);
        var wire = new StageImportSourceHttp.Source("files", relativePath, "v1", "etag", bytes.length, "text/plain");
        var location = StageSourceAdmission.sourceLocation(StageSourceAdmission.profile(profile), wire);
        assertThat(location.profile().addressingMode()).isEqualTo(StorageAddressingMode.PATH_STYLE);
        assertThat(location.key(relativePath)).isEqualTo("files/" + relativePath);
        // An ordinary noncanonical root spelling is not silently normalized into a different wire identity.
        var noncanonical = new StageImportSourceHttp.Source("files/", relativePath, "v1", "etag",
                bytes.length, "text/plain");
        assertThatThrownBy(() -> StageSourceAdmission.sourceLocation(
                StageSourceAdmission.profile(profile), noncanonical))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
        var source = new SourcePort(bytes);
        source.relativePath = relativePath;
        var storage = new ManagedLocal(directory.resolve("objects"));
        var sink = new Sink(storage);
        try (var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            var verified = stager(storage, Duration.ofMinutes(1)).stageManagedFile(() -> source, location,
                    scope(bytes.length, relativePath), null, "text/plain", signer, sink, budget(bytes.length));
            assertThat(verified.receipt().object().checksum()).isEqualTo(Sha256Digests.sha256Hex(bytes));
            assertThat(source.stats).isOne();
            assertThat(source.reads).isOne();
        }
        assertDraftsEmpty();
    }

    @Test
    void aNonprogressingByteStreamNeverProducesAPreparedReceipt() throws Exception {
        var source = new SourcePort(new byte[3]);
        source.noProgress = true;
        var storage = new ManagedLocal(directory.resolve("objects"));
        var sink = new Sink(storage);
        try (var signer = new ManagedFileCapabilitySigner(new byte[32])) {
            assertThatThrownBy(() -> stager(storage, Duration.ofMinutes(1)).stageManagedFile(
                    () -> source, LOCATION, scope(3), null, "text/plain", signer, sink, budget(3)))
                    .isInstanceOf(IOException.class).hasMessageContaining("no progress");
            assertThat(sink.prepared).isNull();
            assertThat(storage.publications).isZero();
        }
        assertDraftsEmpty();
    }

    private VersionedCopyStager stager(ManagedLocal storage, Duration wallTime) {
        return new VersionedCopyStager(storage, directory.resolve("drafts"), 1024 * 1024, wallTime);
    }

    private void assertDraftsEmpty() throws IOException {
        try (var drafts = Files.list(directory.resolve("drafts"))) {
            assertThat(drafts.toList()).isEmpty();
        }
    }

    private static StageImportManifest.CopyScope scope(long size) {
        return scope(size, "file.txt");
    }

    private static StageImportManifest.CopyScope scope(long size, String relativePath) {
        return new StageImportManifest.CopyScope("tenant", "profile", BACKEND,
                new StageImportManifest.Source(relativePath, "v1", "etag", size));
    }

    private static CopyPreparation budget(long bytes) {
        return new CopyPreparation(StageResourceGrant.newBuilder().setGrantId("fixture").setCpuSlots(1)
                .setJvmHeapBytes(1024 * 1024).setObjectStoreReadBytes(2 * bytes)
                .setObjectStoreWriteBytes(bytes).setSpillBytes(bytes).build(),
                System.currentTimeMillis() + 60_000, Clock.systemUTC());
    }

    private static final class Sink implements VersionedCopyStager.StageReceiptSink {
        private final ManagedLocal storage;
        private StageImportManifest.CopyReceipt prepared;
        private StageImportManifest.VerifiedCopy verified;
        private Runnable onPrepared = () -> {};

        Sink(ManagedLocal storage) { this.storage = storage; }
        @Override public void prepared(StageImportManifest.CopyReceipt receipt) {
            assertThat(storage.publications).isZero();
            prepared = receipt;
            onPrepared.run();
        }
        @Override public void verified(StageImportManifest.VerifiedCopy receipt) { verified = receipt; }
    }

    /** Test-only admitted source; actual provider range/TLS verification is independently qualified. */
    private static final class SourcePort implements ObjectStoreAccessor {
        private final byte[] data;
        private int stats;
        private int reads;
        private int maximumReadBuffer;
        private boolean noProgress;
        private String statVersion = "v1";
        private String relativePath = "file.txt";
        private Runnable onStat = () -> {};

        SourcePort(byte[] data) { this.data = data; }
        @Override public StorageType storageType() { return StorageType.S3; }
        @Override public FileStat statRevision(ObjectLocation location, ExactObjectRevision receipt) {
            assertThat(receipt.versionId()).isEqualTo("v1");
            assertThat(receipt.sizeBytes()).isEqualTo(data.length);
            assertThat(location.baseKey()).isEqualTo("files");
            assertThat(receipt.objectKey()).isEqualTo("files/" + relativePath);
            stats++;
            onStat.run();
            return new FileStat(relativePath, data.length, Instant.EPOCH, "etag", null,
                    statVersion, null, statVersion);
        }
        @Override public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
                long offset, long length) {
            assertThat(receipt.versionId()).isEqualTo("v1");
            assertThat(receipt.objectKey()).isEqualTo("files/" + relativePath);
            reads++;
            return new ByteArrayInputStream(data, Math.toIntExact(offset), Math.toIntExact(length)) {
                @Override public synchronized int read(byte[] bytes, int position, int count) {
                    maximumReadBuffer = Math.max(maximumReadBuffer, count);
                    return noProgress ? 0 : super.read(bytes, position, count);
                }
            };
        }
        @Override public FileStat head(ObjectLocation location, String path) { throw unsupported(); }
        @Override public InputStream openRange(ObjectLocation l, String p, long o, long n, String v) { throw unsupported(); }
        @Override public FileStat put(ObjectLocation l, String p, InputStream i, long s, String t) { throw unsupported(); }
        @Override public MultipartUpload beginMultipart(ObjectLocation l, String p, String t) { throw unsupported(); }
        @Override public UploadedPart uploadPart(MultipartUpload u, int p, InputStream i, long s) { throw unsupported(); }
        @Override public FileStat completeMultipart(MultipartUpload u, List<UploadedPart> p) { throw unsupported(); }
        @Override public void abortMultipart(MultipartUpload u) { throw unsupported(); }
        @Override public FileListing list(ObjectLocation l, String p, String t, int s) { throw unsupported(); }
        @Override public void delete(ObjectLocation l, String p, String v) { throw unsupported(); }
        private static UnsupportedOperationException unsupported() { return new UnsupportedOperationException(); }
    }

    /** Test-only managed port delegates actual bytes and digest verification to real local blob storage. */
    private static final class ManagedLocal implements ManagedBlobStorage {
        private final FileSystemBlobStorage storage;
        private int publications;
        private int emptyVerifications;
        private boolean unknownProbe;

        ManagedLocal(Path root) { storage = new FileSystemBlobStorage(root); }
        @Override public void publish(BlobObjectId object, Path draft) throws IOException {
            publish(object, draft, ignored -> {});
        }
        @Override public void publish(BlobObjectId object, Path draft, java.util.function.LongConsumer admission)
                throws IOException {
            admission.accept(object.size());
            storage.publish(object, draft);
            publications++;
        }
        @Override public InputStream open(BlobObjectId object) throws IOException { return storage.open(object); }
        @Override public BlobInputStream open(BlobObjectId object, java.util.function.LongConsumer admission)
                throws IOException {
            admission.accept(object.size());
            var input = storage.open(object);
            return new BlobInputStream(input, () -> {
                try {
                    input.close();
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
        }
        @Override public void verifyEmptyPublication(BlobObjectId object) throws IOException {
            assertThat(object.size()).isZero();
            try (var input = storage.open(object)) {
                assertThat(input.read()).isEqualTo(-1);
            }
            emptyVerifications++;
        }
        @Override public ManagedPublicationPresence probePublication(BlobObjectId object) {
            return unknownProbe ? null
                    : publications == 0 ? ManagedPublicationPresence.ABSENT : ManagedPublicationPresence.PRESENT;
        }
        @Override public String objectUri(BlobObjectId object) {
            return rootUri() + "/" + object.tenantScope() + "/" + object.checksum();
        }
        @Override public String rootUri() { return "file:///fixture"; }
        @Override public String backendIdentitySha256() { return BACKEND; }
    }
}
