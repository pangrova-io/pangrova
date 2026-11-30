package org.pangrova.filesystem.s3.blob;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.filesystem.s3.transfer.S3MultipartOperations;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.ContentStreamProvider;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumType;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ListPartsRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Objects;
import java.util.function.LongConsumer;

/** Immutable, sequential, bounded file-backed publication over the shared S3 multipart primitives. */
final class S3ManagedMultipart {
    private static final long MIB = 1024 * 1024;
    private static final long DEFAULT_PART_BYTES = 8 * MIB;
    private static final long MAX_OBJECT_BYTES = 5L * 1024 * 1024 * MIB;
    private static final int MAX_PARTS = 10_000;
    private static final int COPY_BUFFER_BYTES = 64 * 1024;
    private static final String MIME = "application/octet-stream";
    private static final int HTTP_PRECONDITION_FAILED = 412;
    private static final int HTTP_SERVER_ERROR = 500;
    private static final int HTTP_NOT_FOUND = 404;
    private final S3Client client;
    private final S3BlobStorage.Settings settings;

    S3ManagedMultipart(S3Client client, S3BlobStorage.Settings settings) {
        this.client = client;
        this.settings = settings;
    }

    @FunctionalInterface
    interface Probe {
        ManagedBlobStorage.PublicationPresence read() throws IOException;
    }

    void publish(BlobObjectId object, String backend, String key, Path draft, LongConsumer admission,
            ManagedBlobStorage.MultipartObserver observer, Probe probe) throws IOException {
        Objects.requireNonNull(observer);
        if (object.size() <= 0 || object.size() > MAX_OBJECT_BYTES || Files.size(draft) != object.size()) {
            throw new IOException("Managed multipart object is outside the qualified size domain");
        }
        if (probe.read() == ManagedBlobStorage.PublicationPresence.PRESENT) return;
        admission.accept(0);
        // If initiation itself is ambiguous, no part was dispatched; backend incomplete-upload lifecycle owns
        // unacknowledged empty sessions. Acknowledged upload IDs must be retained before entering any part.
        var create = CreateMultipartUploadRequest.builder().bucket(settings.bucket()).key(key)
                .contentType(MIME).metadata(java.util.Map.of("sha256", object.checksum(),
                        "content-length", Long.toString(object.size())))
                .checksumAlgorithm(ChecksumAlgorithm.SHA256).checksumType(ChecksumType.COMPOSITE)
                .serverSideEncryption(settings.encryption().mode())
                .overrideConfiguration(config -> config.addPlugin(S3BlobStorage::withoutHiddenPayloadRetries));
        if (settings.encryption().mode() == ServerSideEncryption.AWS_KMS) {
            create.ssekmsKeyId(settings.encryption().kmsKeyId());
        }
        if (!settings.expectedBucketOwner().isEmpty()) create.expectedBucketOwner(settings.expectedBucketOwner());
        final ManagedBlobStorage.MultipartHandle handle;
        try {
            handle = new ManagedBlobStorage.MultipartHandle(object, backend,
                    S3MultipartOperations.begin(client, create.build()).uploadId());
        } catch (SdkException failure) {
            throw new IOException("Managed multipart initiation outcome unknown", failure);
        }

        boolean completionEntered = false;
        boolean completionKnown = false;
        try {
            observer.opened(handle);
            long partBytes = Math.max(DEFAULT_PART_BYTES, (object.size() + MAX_PARTS - 1) / MAX_PARTS);
            var parts = new ArrayList<CompletedPart>();
            var whole = Sha256Digests.sha256();
            for (long offset = 0; offset < object.size();) {
                int partNumber = parts.size() + 1;
                long length = Math.min(partBytes, object.size() - offset);
                admission.accept(length);
                parts.add(upload(key, handle.uploadId(), draft, partNumber, offset, length, whole, admission));
                offset += length;
            }
            admission.accept(0);
            if (!object.checksum().equals(java.util.HexFormat.of().formatHex(whole.digest()))) {
                throw new IOException("Managed multipart draft differs from its whole-object SHA-256");
            }
            var complete = CompleteMultipartUploadRequest.builder().bucket(settings.bucket()).key(key)
                    .uploadId(handle.uploadId()).ifNoneMatch("*").checksumType(ChecksumType.COMPOSITE)
                    .multipartUpload(CompletedMultipartUpload.builder().parts(parts).build())
                    .overrideConfiguration(config -> config.addPlugin(S3BlobStorage::withoutHiddenPayloadRetries));
            if (!settings.expectedBucketOwner().isEmpty()) complete.expectedBucketOwner(settings.expectedBucketOwner());
            completionEntered = true;
            var response = S3MultipartOperations.complete(client, complete.build());
            completionKnown = true;
            String version = response.versionId();
            observer.resolved(new ManagedBlobStorage.MultipartResolution(handle,
                    ManagedBlobStorage.MultipartDisposition.OWN_COMPLETED,
                    version == null || version.isBlank() || "null".equals(version) ? null : version));
            if (probe.read() != ManagedBlobStorage.PublicationPresence.PRESENT) {
                throw new IOException("Managed multipart completed without exact visible publication");
            }
        } catch (IOException | RuntimeException failure) {
            if (completionKnown) throw failure;
            try {
                abort(key, handle.uploadId());
                boolean conditionalExisting = failure instanceof S3Exception s3
                        && s3.statusCode() == HTTP_PRECONDITION_FAILED;
                boolean ambiguousCompletion = completionEntered
                        && (!(failure instanceof S3Exception s3) || s3.statusCode() >= HTTP_SERVER_ERROR);
                if ((conditionalExisting || ambiguousCompletion)
                        && probe.read() == ManagedBlobStorage.PublicationPresence.PRESENT) {
                    observer.resolved(new ManagedBlobStorage.MultipartResolution(handle,
                            ManagedBlobStorage.MultipartDisposition.EXISTING, null));
                    return;
                }
                observer.resolved(new ManagedBlobStorage.MultipartResolution(handle,
                        ManagedBlobStorage.MultipartDisposition.ABORTED, null));
            } catch (IOException | RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            if (failure instanceof IOException checked) throw checked;
            throw new IOException("Managed multipart publication did not establish a complete object", failure);
        }
    }

    private CompletedPart upload(String key, String uploadId, Path draft, int partNumber,
            long offset, long length, java.security.MessageDigest whole, LongConsumer admission) throws IOException {
        String checksum;
        Runnable checkpoint = () -> admission.accept(0);
        try (var input = new RegionStream(draft, offset, length, checkpoint)) {
            var digest = Sha256Digests.sha256();
            byte[] buffer = new byte[COPY_BUFFER_BYTES];
            int read;
            while ((read = input.read(buffer)) >= 0) {
                if (Thread.currentThread().isInterrupted()) throw new IOException("Managed multipart interrupted");
                if (read != 0) {
                    digest.update(buffer, 0, read);
                    whole.update(buffer, 0, read);
                }
            }
            checksum = Base64.getEncoder().encodeToString(digest.digest());
        }
        var request = UploadPartRequest.builder().bucket(settings.bucket()).key(key).uploadId(uploadId)
                .partNumber(partNumber).contentLength(length).checksumSHA256(checksum)
                .overrideConfiguration(config -> config.addPlugin(S3BlobStorage::withoutHiddenPayloadRetries));
        if (!settings.expectedBucketOwner().isEmpty()) request.expectedBucketOwner(settings.expectedBucketOwner());
        try (var body = new RegionProvider(draft, offset, length, checkpoint)) {
            var result = S3MultipartOperations.part(client, request.build(),
                    RequestBody.fromContentProvider(body, length, MIME));
            if (!checksum.equals(result.checksumSHA256()) || result.eTag() == null || result.eTag().isBlank()
                    || result.eTag().length() > 256 || result.eTag().codePoints().anyMatch(Character::isISOControl)) {
                throw new IOException("Managed multipart part lacks exact acknowledged checksum");
            }
            return CompletedPart.builder().partNumber(partNumber).eTag(result.eTag()).checksumSHA256(checksum).build();
        }
    }

    void abort(String key, String uploadId) throws IOException {
        var abort = AbortMultipartUploadRequest.builder().bucket(settings.bucket()).key(key).uploadId(uploadId)
                .overrideConfiguration(config -> config.addPlugin(S3BlobStorage::withoutHiddenPayloadRetries));
        var list = ListPartsRequest.builder().bucket(settings.bucket()).key(key).uploadId(uploadId).maxParts(1);
        if (!settings.expectedBucketOwner().isEmpty()) {
            abort.expectedBucketOwner(settings.expectedBucketOwner());
            list.expectedBucketOwner(settings.expectedBucketOwner());
        }
        try {
            S3MultipartOperations.abort(client, abort.build());
        } catch (S3Exception failure) {
            if (!noSuchUpload(failure)) throw new IOException("Managed multipart abort unknown", failure);
        } catch (SdkException failure) {
            throw new IOException("Managed multipart abort unknown", failure);
        }
        try {
            client.listParts(list.build());
            throw new IOException("Managed multipart upload remains present after abort");
        } catch (S3Exception failure) {
            if (!noSuchUpload(failure)) throw new IOException("Managed multipart absence unknown", failure);
        } catch (SdkException failure) {
            throw new IOException("Managed multipart absence unknown", failure);
        }
    }

    private static boolean noSuchUpload(S3Exception failure) {
        return failure.statusCode() == HTTP_NOT_FOUND && failure.awsErrorDetails() != null
                && "NoSuchUpload".equals(failure.awsErrorDetails().errorCode());
    }

    /** A seekable bounded local part; no part-sized buffer or whole staged object allocation. */
    private static final class RegionStream extends InputStream {
        private final FileChannel channel;
        private long remaining;
        private final Runnable checkpoint;

        RegionStream(Path path, long offset, long length, Runnable checkpoint) throws IOException {
            this.checkpoint = checkpoint;
            channel = FileChannel.open(path, StandardOpenOption.READ);
            try {
                channel.position(offset);
                remaining = length;
            } catch (IOException failure) {
                channel.close();
                throw failure;
            }
        }
        @Override public int read() throws IOException {
            byte[] one = new byte[1];
            int count;
            do {
                count = read(one, 0, 1);
            } while (count == 0);
            return count < 0 ? -1 : Byte.toUnsignedInt(one[0]);
        }
        @Override public int read(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            if (length == 0) return 0;
            if (remaining == 0) return -1;
            checkpoint.run();
            int read = channel.read(ByteBuffer.wrap(bytes, offset, (int) Math.min(length, remaining)));
            if (read < 0) throw new IOException("Managed multipart draft truncated");
            remaining -= read;
            checkpoint.run();
            return read;
        }
        @Override public void close() throws IOException { channel.close(); }
    }

    private static final class RegionProvider implements ContentStreamProvider, AutoCloseable {
        private final Path path;
        private final long offset;
        private final long length;
        private RegionStream current;
        private final Runnable checkpoint;

        RegionProvider(Path path, long offset, long length, Runnable checkpoint) {
            this.path = path;
            this.offset = offset;
            this.length = length;
            this.checkpoint = checkpoint;
        }
        @Override public synchronized InputStream newStream() {
            try {
                close();
                current = new RegionStream(path, offset, length, checkpoint);
                return current;
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
        @Override public synchronized void close() throws IOException {
            if (current != null) {
                current.close();
                current = null;
            }
        }
    }
}
