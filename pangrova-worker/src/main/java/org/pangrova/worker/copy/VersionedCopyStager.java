package org.pangrova.worker.copy;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Objects;
import java.util.function.Supplier;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilitySigner;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.security.api.exception.AccessDeniedException;

/**
 * Stages immutable source revisions into managed content. The filesystem provider owns
 * version-specific reads, range validation and closing unread bodies without draining them.
 */
final class VersionedCopyStager {

    private static final int BUFFER_BYTES = 64 * 1024;
    private static final long MANAGED_RANGE_BYTES = 8L * 1024 * 1024;
    private static final Duration MAX_STAGE_WALL_TIME = Duration.ofMinutes(10);

    private final ManagedBlobStorage managedStorage;
    private final Path stagingRoot;
    private final long maxSourceBytes;
    private final long maxStageNanos;

    VersionedCopyStager(ManagedBlobStorage managedStorage,
                          Path stagingRoot, long maxSourceBytes) {
        this(managedStorage, stagingRoot, maxSourceBytes, MAX_STAGE_WALL_TIME);
    }

    VersionedCopyStager(ManagedBlobStorage managedStorage,
                          Path stagingRoot, long maxSourceBytes, Duration maxStageWallTime) {
        this.managedStorage = Objects.requireNonNull(managedStorage, "managedStorage must not be null");
        this.stagingRoot = Objects.requireNonNull(stagingRoot, "stagingRoot must not be null")
                .toAbsolutePath().normalize();
        if (maxSourceBytes <= 0) {
            throw new IllegalArgumentException("maxSourceBytes must be positive");
        }
        this.maxSourceBytes = maxSourceBytes;
        if (maxStageWallTime == null || maxStageWallTime.isZero()
                || maxStageWallTime.isNegative()) {
            throw new IllegalArgumentException("COPY stage wall time must be positive");
        }
        this.maxStageNanos = maxStageWallTime.toNanos();
    }

    StagedSource stage(ObjectStoreAccessor source, StorageProfile profile, String sourceUrl, String tenantId,
                        CopyPreparation budget) throws IOException {
        long deadlineNanos = System.nanoTime() + maxStageNanos;
        Objects.requireNonNull(profile, "profile must not be null");
        if (!profile.matchesUrl(sourceUrl)) {
            throw new AccessDeniedException("COPY source is outside the bound storage profile");
        }
        if (tenantId == null || tenantId.isBlank()) {
            throw new AccessDeniedException("COPY staging requires an authenticated tenant");
        }
        URI uri = URI.create(sourceUrl);
        var location = new ObjectLocation(profile, "");
        String key = uri.getRawPath().substring(1);
        String scope = HexFormat.of().formatHex(
                Sha256Digests.sha256().digest(("copy\0" + tenantId).getBytes(StandardCharsets.UTF_8)));
        try {
            budget.checkpoint();
            ExactObjectRevision revision = source.headExactVersion(location, key);
            long expectedSize = revision.sizeBytes();
            requireWithinDeadline(deadlineNanos);
            if (expectedSize > maxSourceBytes) {
                throw new IOException("COPY source size is unavailable or exceeds the staging limit");
            }
            budget.requireStageCapacity(expectedSize);
            Files.createDirectories(stagingRoot);
            if (Files.isSymbolicLink(stagingRoot)) {
                throw new AccessDeniedException("COPY staging root must not be a symbolic link");
            }
            Path draft = Files.createTempFile(stagingRoot, "copy-", ".part");
            budget.ownDraft(draft);
            try {
                String checksum = downloadRevision(source, location, revision,
                        draft, deadlineNanos, budget);
                requireWithinDeadline(deadlineNanos);
                budget.checkpoint();
                managedStorage.publish(new BlobObjectId(scope, checksum, expectedSize), draft, budget::reserveWrite);
                requireWithinDeadline(deadlineNanos);
                verifyManagedObject(scope, checksum, expectedSize, deadlineNanos, budget);
                return new StagedSource(profile.name(), sourceUrl, revision.versionId(),
                        managedStorage.objectUri(new BlobObjectId(scope, checksum, expectedSize)),
                        scope, checksum, expectedSize);
            } finally {
                budget.cleanupDraft();
            }
        } catch (PangrovaException failure) {
            throw new IOException("Failed to stage exact COPY source version", failure);
        }
    }

    /** Stage copies share bounded physical I/O, but never COPY's relational staging namespace or claim. */
    StageImportManifest.VerifiedCopy stageManagedFile(Supplier<ObjectStoreAccessor> sourceOwner,
            StorageProfile profile, String sourceUrl,
            StageImportManifest.CopyScope scope,
            StageImportManifest.CopyReceipt prepared, String mimeType,
            ManagedFileCapabilitySigner signer, StageReceiptSink sink, CopyPreparation budget) throws IOException {
        var entry = scope.source();
        requireRetrySource(profile, sourceUrl, scope.tenantId());
        if (!profile.name().equals(scope.profileName())
                || !scope.backendSha256().equals(managedStorage.backendIdentitySha256())
                || entry.sizeBytes() > maxSourceBytes) {
            throw new AccessDeniedException("Managed Stage source differs from its exact manifest");
        }
        long deadline = System.nanoTime() + maxStageNanos;
        budget.requireStageCapacity(entry.sizeBytes());
        budget.requireHeap(StageImportManifest.preparationHeapBytes(entry.sizeBytes(), false));
        if (prepared != null) {
            scope.requireReceipt(prepared);
            if (!prepared.sourceSha256().equals(entry.sha256()) || !prepared.mimeType().equals(mimeType)) {
                throw new AccessDeniedException("Prepared Stage content differs from retry identity");
            }
            // Only explicit provider absence permits source replay. A denied/unknown HEAD holds the receipt.
            if (managedStorage.probePublication(prepared.object()) == ManagedBlobStorage.PublicationPresence.PRESENT) {
                return verifyAndMint(prepared, signer, sink, deadline, budget);
            }
        }
        URI uri = URI.create(sourceUrl);
        String key = uri.getRawPath().substring(1);
        if (!(key.equals(entry.relativePath()) || key.endsWith("/" + entry.relativePath()))) {
            throw new AccessDeniedException("Managed Stage source path differs from sealed relative path");
        }
        Files.createDirectories(stagingRoot);
        if (Files.isSymbolicLink(stagingRoot)) throw new AccessDeniedException("Stage draft root is symbolic");
        Path draft = Files.createTempFile(stagingRoot, "stage-file-", ".part");
        budget.ownDraft(draft);
        try {
            var location = new ObjectLocation(profile, "");
            var revision = location.exactRevision(key, entry.immutableVersion(), entry.sizeBytes());
            var source = sourceOwner.get();
            // A zero-length range may do no I/O; prove historical existence and the sealed ETag
            // via an exact-version HEAD even for empty files, never by consulting the latest key.
            var observed = source.statRevision(location, revision);
            if (!entry.etag().isEmpty() && !entry.etag().equals(observed.etag())) {
                throw new IOException("Stage source ETag differs from the admitted immutable version");
            }
            String checksum = downloadRevision(source, location, revision, draft, deadline, budget);
            var object = new BlobObjectId(Sha256Digests.sha256Hex(scope.tenantId()), checksum, entry.sizeBytes());
            var receipt = new StageImportManifest.CopyReceipt(entry.sha256(), object,
                    scope.backendSha256(), mimeType);
            if (prepared != null && !prepared.equals(receipt)) {
                throw new IOException("Exact Stage source bytes differ from durable prepared content");
            }
            budget.checkpoint();
            sink.prepared(receipt);
            if (object.size() >= MANAGED_RANGE_BYTES) {
                managedStorage.publishMultipart(object, draft, budget::reserveWrite,
                        new ManagedBlobStorage.MultipartObserver() {
                            @Override
                            public void opened(ManagedBlobStorage.MultipartHandle handle) throws IOException {
                                sink.multipartOpened(handle);
                            }

                            @Override
                            public void resolved(ManagedBlobStorage.MultipartResolution resolution) throws IOException {
                                sink.multipartResolved(resolution);
                            }
                        });
            } else {
                managedStorage.publish(object, draft, budget::reserveWrite);
            }
            return verifyAndMint(receipt, signer, sink, deadline, budget);
        } catch (PangrovaException failure) {
            throw new IOException("Failed to stage exact managed FILE source version", failure);
        } finally {
            budget.cleanupDraft();
        }
    }

    interface StageReceiptSink {
        void prepared(StageImportManifest.CopyReceipt receipt) throws IOException;
        void verified(StageImportManifest.VerifiedCopy receipt) throws IOException;
        default void multipartOpened(ManagedBlobStorage.MultipartHandle handle) throws IOException {
            throw new IOException("Managed multipart publication requires a durable owner");
        }
        default void multipartResolved(ManagedBlobStorage.MultipartResolution resolution) throws IOException {
            throw new IOException("Managed multipart publication requires a durable resolution");
        }
    }

    private StageImportManifest.VerifiedCopy verifyAndMint(StageImportManifest.CopyReceipt receipt,
            ManagedFileCapabilitySigner signer, StageReceiptSink sink, long deadline,
            CopyPreparation budget) throws IOException {
        verifyManagedStageObject(receipt.object(), deadline, budget);
        budget.checkpoint();
        var proof = new StageImportManifest.VerifiedCopy(receipt,
                signer.governedUri(receipt.object(), receipt.mimeType()));
        sink.verified(proof);
        return proof;
    }

    /** A durable proof retries from managed storage without reading the original S3 source. */
    StagedSource resume(StorageProfile profile, String sourceUrl, String tenantId,
                        StagedSource staged, CopyPreparation budget) throws IOException {
        long deadlineNanos = System.nanoTime() + maxStageNanos;
        Objects.requireNonNull(staged, "staged source must not be null");
        requireRetrySource(profile, sourceUrl, tenantId);
        String scope = HexFormat.of().formatHex(
                Sha256Digests.sha256().digest(("copy\0" + tenantId).getBytes(StandardCharsets.UTF_8)));
        requireRetryProof(profile, sourceUrl, staged, scope);
        verifyManagedObject(scope, staged.contentSha256(), staged.contentSize(), deadlineNanos, budget);
        return staged;
    }

    /** Materializes only verified managed bytes into a task-private local scan file. */
    VerifiedLocalCopySource materialize(StorageProfile profile, String sourceUrl, String tenantId,
                                        StagedSource staged) throws IOException {
        return materialize(profile, sourceUrl, tenantId, staged, CopyMaterialization.standalone());
    }

    VerifiedLocalCopySource materialize(StorageProfile profile, String sourceUrl, String tenantId,
                                        StagedSource staged, CopyMaterialization ownership) throws IOException {
        long deadlineNanos = System.nanoTime() + maxStageNanos;
        requireRetrySource(profile, sourceUrl, tenantId);
        String scope = HexFormat.of().formatHex(
                Sha256Digests.sha256().digest(("copy\0" + tenantId).getBytes(StandardCharsets.UTF_8)));
        requireRetryProof(profile, sourceUrl, staged, scope);
        Files.createDirectories(stagingRoot);
        if (Files.isSymbolicLink(stagingRoot)) {
            throw new AccessDeniedException("COPY staging root must not be a symbolic link");
        }
        Path privateDirectory = Files.createTempDirectory(stagingRoot, "copy-scan-",
                PosixFilePermissions.asFileAttribute(
                        PosixFilePermissions.fromString("rwx------")));
        Path local = privateDirectory.resolve("source.parquet");
        var proof = new org.pangrova.protocol.rest.copy.CopySourceReadHttp.StagedSource(
                staged.sourceVersionId(), staged.managedObjectUri(), staged.contentSha256(),
                staged.contentSize(), staged.tenantScope());
        var owned = new VerifiedLocalCopySource(local, stagingRoot, proof);
        try {
            ownership.publishOwner().accept(owned);
            MessageDigest digest = Sha256Digests.sha256();
            try (var input = managedStorage.open(
                    new BlobObjectId(scope, staged.contentSha256(), staged.contentSize()),
                    ownership.budget()::reserve)) {
                try (FileChannel channel = FileChannel.open(local, StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.WRITE);
                        OutputStream output = Channels.newOutputStream(channel)) {
                    long bytes = transfer(input, output, digest, staged.contentSize(),
                            deadlineNanos);
                    if (bytes != staged.contentSize()
                            || !staged.contentSha256().equals(HexFormat.of().formatHex(digest.digest()))) {
                        throw new IOException("COPY managed scan bytes failed SHA-256/size verification");
                    }
                    output.flush();
                    channel.force(true);
                } catch (IOException | RuntimeException | Error failure) {
                    abortOnFailure(input, failure);
                    throw failure;
                }
            }
            owned.verified();
            return owned;
        } catch (IOException | RuntimeException | Error failure) {
            try {
                owned.close();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static void requireRetrySource(StorageProfile profile, String sourceUrl, String tenantId) {
        if (profile == null || !profile.matchesUrl(sourceUrl)
                || tenantId == null || tenantId.isBlank()) {
            throw new AccessDeniedException("COPY retry is outside the bound storage profile");
        }
    }

    private void requireRetryProof(StorageProfile profile, String sourceUrl,
                                   StagedSource staged, String scope) {
        if (!profile.name().equals(staged.profileName()) || !sourceUrl.equals(staged.sourceUrl())
                || !scope.equals(staged.tenantScope()) || staged.sourceVersionId() == null
                || staged.sourceVersionId().isBlank() || "null".equals(staged.sourceVersionId())
                || staged.contentSha256() == null || !Sha256Digests.isSha256Hex(staged.contentSha256())
                || staged.contentSize() < 0 || staged.contentSize() > maxSourceBytes
                || !managedStorage.objectUri(new BlobObjectId(scope, staged.contentSha256(), staged.contentSize()))
                        .equals(staged.managedObjectUri())) {
            throw new AccessDeniedException("COPY staged proof does not match the retry scope");
        }
    }

    /** Each provider request and draft write is charged once; no whole-object heap buffer. */
    private static String downloadRevision(ObjectStoreAccessor source, ObjectLocation location,
            ExactObjectRevision revision, Path draft, long deadline, CopyPreparation budget) throws IOException {
        MessageDigest digest = Sha256Digests.sha256();
        try (FileChannel channel = FileChannel.open(draft, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING);
                OutputStream output = Channels.newOutputStream(channel)) {
            long size = revision.sizeBytes();
            for (long offset = 0; offset < size;) {
                budget.checkpoint();
                long length = Math.min(MANAGED_RANGE_BYTES, size - offset);
                budget.reserveRead(length);
                try (InputStream input = source.openRevisionRange(location, revision, offset, length)) {
                    if (transfer(input, output, digest, length, deadline, budget::checkpoint,
                            budget::reserveDraft) != length) throw new IOException("COPY source range truncated");
                }
                offset += length;
            }
            output.flush();
            channel.force(true);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private void verifyManagedStageObject(BlobObjectId object, long deadline, CopyPreparation budget)
            throws IOException {
        if (object.size() <= MANAGED_RANGE_BYTES) {
            verifyManagedObject(object.tenantScope(), object.checksum(), object.size(), deadline, budget);
            return;
        }
        MessageDigest digest = Sha256Digests.sha256();
        for (long offset = 0; offset < object.size();) {
            budget.checkpoint();
            long length = Math.min(MANAGED_RANGE_BYTES, object.size() - offset);
            try (var input = managedStorage.openRange(object, offset, length, budget::reserveRead)) {
                try {
                    if (transfer(input, OutputStream.nullOutputStream(), digest, length, deadline,
                            budget::checkpoint, ignored -> {}) != length) {
                        throw new IOException("Managed Stage verification range truncated");
                    }
                } catch (IOException | RuntimeException | Error failure) {
                    abortOnFailure(input, failure);
                    throw failure;
                }
            }
            offset += length;
        }
        if (!object.checksum().equals(HexFormat.of().formatHex(digest.digest()))) {
            throw new IOException("Managed Stage ranges failed whole-object SHA-256 verification");
        }
    }

    private void verifyManagedObject(String scope, String checksum, long expectedSize,
                                     long deadlineNanos, CopyPreparation budget) throws IOException {
        budget.checkpoint();
        if (expectedSize == 0) {
            managedStorage.verifyEmptyPublication(new BlobObjectId(scope, checksum, 0));
            budget.checkpoint();
            return;
        }
        MessageDigest digest = Sha256Digests.sha256();
        try (var input = managedStorage.open(new BlobObjectId(scope, checksum, expectedSize), budget::reserveRead)) {
            try {
                long size = transfer(input, OutputStream.nullOutputStream(), digest,
                        expectedSize, deadlineNanos, budget::checkpoint, ignored -> {});
                if (size != expectedSize
                        || !checksum.equals(HexFormat.of().formatHex(digest.digest()))) {
                    throw new IOException("COPY managed staging object failed byte integrity verification");
                }
            } catch (IOException | RuntimeException | Error failure) {
                abortOnFailure(input, failure);
                throw failure;
            }
        }
    }

    private static void abortOnFailure(org.pangrova.filesystem.api.blob.BlobInputStream input, Throwable failure) {
        try {
            input.abort();
        } catch (RuntimeException abortFailure) {
            failure.addSuppressed(abortFailure);
        }
    }

    private static long transfer(InputStream input, OutputStream output,
                                 MessageDigest digest, long limit, long deadlineNanos)
            throws IOException {
        return transfer(input, output, digest, limit, deadlineNanos, () -> {}, ignored -> {});
    }

    private static long transfer(InputStream input, OutputStream output, MessageDigest digest,
                                 long limit, long deadlineNanos, Runnable checkpoint,
                                 java.util.function.LongConsumer draftAdmission) throws IOException {
        byte[] buffer = new byte[BUFFER_BYTES];
        long size = 0;
        int read;
        while (true) {
            requireWithinDeadline(deadlineNanos);
            checkpoint.run();
            read = input.read(buffer);
            checkpoint.run();
            requireWithinDeadline(deadlineNanos);
            if (read == -1) break;
            if (read == 0) {
                continue;
            }
            try {
                size = Math.addExact(size, read);
            } catch (ArithmeticException overflow) {
                throw new IOException("COPY content size overflow", overflow);
            }
            if (size > limit) {
                throw new IOException("COPY content exceeds the pinned object size");
            }
            digest.update(buffer, 0, read);
            draftAdmission.accept(read);
            output.write(buffer, 0, read);
        }
        return size;
    }

    private static void requireWithinDeadline(long deadlineNanos) throws IOException {
        if (System.nanoTime() - deadlineNanos >= 0) {
            throw new IOException("COPY staging wall time exceeded");
        }
    }

    /** Exact source and verified managed-object identity; contains no credentials or file bytes. */
    record StagedSource(String profileName, String sourceUrl, String sourceVersionId,
                        String managedObjectUri, String tenantScope,
                        String contentSha256, long contentSize) {}
}
