package org.pangrova.filesystem.oss.object;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.OperationOptions;
import com.aliyun.sdk.service.oss2.exceptions.ServiceException;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUpload;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUploadResult;
import com.aliyun.sdk.service.oss2.models.DeleteObjectRequest;
import com.aliyun.sdk.service.oss2.models.GetBucketVersioningRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectRetentionRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectResult;
import com.aliyun.sdk.service.oss2.models.HeadObjectRequest;
import com.aliyun.sdk.service.oss2.models.HeadObjectResult;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUploadResult;
import com.aliyun.sdk.service.oss2.models.ListObjectsV2Request;
import com.aliyun.sdk.service.oss2.models.ListObjectsV2Result;
import com.aliyun.sdk.service.oss2.models.Part;
import com.aliyun.sdk.service.oss2.models.PutObjectRequest;
import com.aliyun.sdk.service.oss2.models.UploadPartRequest;
import com.aliyun.sdk.service.oss2.transport.BinaryData;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.ExactObjectReclaimVerifier;
import org.pangrova.filesystem.api.object.ExactUploadStream;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartPartManifest;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.object.enums.ExactDeleteFailure;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.client.OssSdkClients;
import org.pangrova.filesystem.oss.client.OssStorageSettings;
import org.pangrova.filesystem.oss.client.exception.OversizedControlResponse;
import org.pangrova.filesystem.oss.object.exception.InitialRevisionAbsence;
import org.pangrova.filesystem.oss.transfer.OssMultipartAbort;
import org.pangrova.filesystem.oss.transfer.OssMultipartAcknowledgement;
import org.pangrova.filesystem.oss.transfer.OssMutationOutcome;

/** Versioned OSS file-plane adapter. Every data mutation is bound to a real acknowledged generation. */
final class OssObjectStoreAccessor implements ObjectStoreAccessor {
    private static final OperationOptions ONCE = OperationOptions.newBuilder().retryMaxAttempts(1).build();
    private static final long MAX_PUT_BYTES = 5L * 1024 * 1024 * 1024;
    private static final int MAX_OBJECT_KEY_BYTES = 1023;
    private static final int MAX_PART_NUMBER = 10_000;
    private static final int MAX_PAGE_SIZE = 1000;
    private static final int SUCCESS = 200;
    private static final int NO_CONTENT = 204;
    private static final int PARTIAL_CONTENT = 206;
    private static final int NOT_FOUND = 404;
    private static final int PRECONDITION_FAILED = 412;
    private final OSSClient client;
    private final StorageProfile profile;
    private final OssStorageSettings.Encryption encryption;

    OssObjectStoreAccessor(OSSClient client, StorageProfile profile, OssStorageSettings.Encryption encryption) {
        this.client = Objects.requireNonNull(client, "client");
        this.profile = Objects.requireNonNull(profile, "profile");
        this.encryption = Objects.requireNonNull(encryption, "encryption");
    }

    @Override public StorageType storageType() { return StorageType.OSS; }

    @Override
    public FileStat head(ObjectLocation location, String path) {
        return stat(location, path, null);
    }

    private FileStat stat(ObjectLocation location, String path, String expected) {
        return stat(location, path, expected, false);
    }

    private FileStat stat(ObjectLocation location, String path, String expected, boolean verifyEncryption) {
        String key = objectKey(location, path);
        try {
            var request = HeadObjectRequest.newBuilder().bucket(profile.bucket()).key(key);
            if (expected != null) request.versionId(expected);
            HeadObjectResult result = client.headObject(request.build(), ONCE);
            String version = requireVersion(result.versionId());
            if (expected != null && !expected.equals(version)) {
                throw precondition("OSS version acknowledgement differs");
            }
            if (result.contentLength() == null || result.contentLength() < 0 || result.lastModified() == null) {
                throw unavailable("OSS HEAD returned incomplete metadata", null);
            }
            if (verifyEncryption) requireEncryption(result);
            Instant modified = ZonedDateTime.parse(result.lastModified(), DateTimeFormatter.RFC_1123_DATE_TIME)
                    .toInstant();
            return new FileStat(relative(path), result.contentLength(), modified, result.eTag(),
                    result.contentType(), version, null, version);
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS HEAD failed", failure);
        }
    }

    private void requireEncryption(HeadObjectResult result) {
        String keyId = result.serverSideEncryptionKeyId();
        if (!encryption.algorithm().equals(result.serverSideEncryption())
                || !encryption.kmsKeyId().equals(keyId == null ? "" : keyId)) {
            throw unavailable("OSS completion did not prove required encryption", null);
        }
    }

    @Override
    public InputStream openRange(ObjectLocation location, String path, long offset, long length,
                                 String expectedVersion) throws IOException {
        String expected = expectedVersion == null ? null : requireVersion(expectedVersion);
        FileStat pinned = stat(location, path, expected);
        return openPinnedRange(location, pinned.path(), pinned.immutableVersionId(), pinned.size(), offset, length);
    }

    @Override
    public boolean supportsExactVersionReads() { return true; }

    @Override
    public boolean supportsReservedPut(ObjectLocation location) {
        return profile.equals(location.profile());
    }

    @Override
    public FileStat statRevision(ObjectLocation location, ExactObjectRevision receipt) {
        String path = location.requireRevisionPath(storageType(), receipt);
        FileStat observed = stat(location, path, receipt.versionId());
        if (observed.size() != receipt.sizeBytes()) {
            throw precondition("Exact OSS revision size changed");
        }
        return observed;
    }

    @Override
    public Instant requireImmutableRetentionThrough(ObjectLocation location, ExactObjectRevision receipt,
            Instant through) {
        return exactRetention(location, receipt, through);
    }

    @Override
    public Instant requireImmutableRetentionThrough(ObjectLocation location, ExactObjectRevision receipt,
            Instant through, Duration maxIo) {
        Objects.requireNonNull(through, "Original immutable retention horizon");
        return OssSdkClients.withImmutableRetentionDeadline(maxIo, () -> exactRetention(location, receipt, through));
    }

    @Override
    public DefaultComplianceRetention requireDefaultComplianceRetention(ObjectLocation location,
            Instant requiredThrough, Duration maxIo) {
        if (!profile.equals(location.profile())) throw precondition("OSS bucket differs from exact provider profile");
        Objects.requireNonNull(requiredThrough, "Original required retention");
        return OssSdkClients.withBucketRetentionDeadline(maxIo, () -> {
            Instant observed = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
            requireVersionedBucket();
            try {
                var result = client.getBucketObjectWormConfiguration(
                        com.aliyun.sdk.service.oss2.models.GetBucketObjectWormConfigurationRequest.newBuilder()
                                .bucket(profile.bucket()).build(), ONCE);
                var lock = result.objectWormConfiguration();
                var rule = lock == null ? null : lock.rule();
                var retained = rule == null ? null : rule.defaultRetention();
                if (result.statusCode() != SUCCESS || lock == null || !"Enabled".equals(lock.objectWormEnabled())
                        || retained == null || !"COMPLIANCE".equals(retained.mode())) {
                    throw precondition("Original OSS bucket has no fixed COMPLIANCE default");
                }
                return DefaultComplianceRetention.fixed(observed, retained.days(), retained.years(), requiredThrough);
            } catch (PangrovaException failure) {
                throw failure;
            } catch (RuntimeException failure) {
                throw translate("Original OSS default COMPLIANCE retention unavailable", failure);
            }
        });
    }

    @Override
    public Instant extendImmutableRetentionThrough(ObjectLocation location, ExactObjectRevision receipt,
            Instant priorRequiredThrough, Instant requiredThrough, Duration maxIo) {
        Objects.requireNonNull(priorRequiredThrough, "Original fixed retention commitment");
        Objects.requireNonNull(requiredThrough, "New fixed retention commitment");
        if (!requiredThrough.isAfter(priorRequiredThrough)) {
            throw new IllegalArgumentException("Immutable retention extension must advance original horizon");
        }
        return OssSdkClients.withImmutableRetentionExtensionDeadline(maxIo,
                () -> extendExactRetention(location, receipt, priorRequiredThrough, requiredThrough));
    }

    private Instant extendExactRetention(ObjectLocation location, ExactObjectRevision receipt,
            Instant priorRequiredThrough, Instant requiredThrough) {
        statReservedRevision(location, receipt);
        Instant retained = observeRetention(location, receipt, priorRequiredThrough);
        if (!retained.isAfter(Instant.now())) {
            throw precondition("Exact original OSS compliance retention is no longer active");
        }
        if (!retained.isBefore(requiredThrough)) return retained;
        String path = location.requireRevisionPath(storageType(), receipt);
        try {
            var result = client.putObjectRetention(
                    com.aliyun.sdk.service.oss2.models.PutObjectRetentionRequest.newBuilder()
                    .bucket(profile.bucket()).key(objectKey(location, path)).versionId(receipt.versionId())
                    .retention(com.aliyun.sdk.service.oss2.models.Retention.newBuilder()
                            .mode(com.aliyun.sdk.service.oss2.models.ObjectRetentionModeType.COMPLIANCE)
                            .retainUntilDate(requiredThrough.toString()).build()).build(), ONCE);
            if (result.statusCode() != SUCCESS || result.headers() == null
                    || result.headers().entrySet().stream().noneMatch(header ->
                            "x-oss-version-id".equalsIgnoreCase(header.getKey())
                                    && receipt.versionId().equals(header.getValue()))) {
                throw precondition("Exact original OSS retention extension acknowledgement unavailable");
            }
            statReservedRevision(location, receipt);
            Instant readback = observeRetention(location, receipt, requiredThrough);
            if (readback.isBefore(retained)) {
                throw precondition("Exact original OSS retention regressed");
            }
            return readback;
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS exact retention extension outcome unavailable", failure);
        }
    }

    private Instant exactRetention(ObjectLocation location, ExactObjectRevision receipt, Instant through) {
        Objects.requireNonNull(through, "Original immutable retention horizon");
        statRevision(location, receipt);
        return observeRetention(location, receipt, through);
    }

    private Instant observeRetention(ObjectLocation location, ExactObjectRevision receipt, Instant through) {
        String path = location.requireRevisionPath(storageType(), receipt);
        try {
            var result = client.getObjectRetention(GetObjectRetentionRequest.newBuilder()
                    .bucket(profile.bucket()).key(objectKey(location, path)).versionId(receipt.versionId()).build(),
                    ONCE);
            var retention = result.retention();
            if (result.statusCode() != SUCCESS || retention == null || !"COMPLIANCE".equals(retention.mode())
                    || retention.retainUntilDate() == null || retention.retainUntilDate().isBlank()) {
                throw precondition("Exact OSS revision has no fixed compliance retention");
            }
            // The official response body describes the version selected by the signed request.
            // If the provider also acknowledges a version header, it must match that receipt.
            if (result.headers() != null && result.headers().entrySet().stream().anyMatch(header ->
                    "x-oss-version-id".equalsIgnoreCase(header.getKey())
                            && !receipt.versionId().equals(header.getValue()))) {
                throw precondition("OSS retention acknowledgement differs from the exact revision");
            }
            var retained = Instant.parse(retention.retainUntilDate());
            if (retained.isBefore(through)) {
                throw precondition("Exact OSS revision does not cover the original retention horizon");
            }
            return retained;
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS exact retention evidence is unavailable", failure);
        }
    }

    @Override
    public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
            long offset, long length) throws IOException {
        String path = location.requireRevisionPath(storageType(), receipt);
        return openPinnedRange(location, path, receipt.versionId(), receipt.sizeBytes(), offset, length);
    }

    @Override
    public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
            long offset, long length, Duration maxOpenIo) throws IOException {
        String path = location.requireRevisionPath(storageType(), receipt);
        try {
            return OssSdkClients.withExactRangeOpenDeadline(maxOpenIo, () -> {
                try {
                    return openPinnedRange(location, path, receipt.versionId(), receipt.sizeBytes(), offset, length);
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
        } catch (java.io.UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    private InputStream openPinnedRange(ObjectLocation location, String path, String versionId, long size,
            long offset, long length) throws IOException {
        requireVersion(versionId);
        // Bind location before the empty-range shortcut as well.
        String key = objectKey(location, path);
        if (offset < 0 || offset > size || length < -1 || length > size - offset) {
            throw new PangrovaException(PangrovaErrorCode.FILE_PATH_INVALID, "OSS range is outside the object");
        }
        long count = length < 0 ? size - offset : length;
        if (count == 0) return InputStream.nullInputStream();
        long end = offset + count - 1;
        try {
            var result = client.getObject(GetObjectRequest.newBuilder().bucket(profile.bucket())
                    .key(key).versionId(versionId)
                    .range("bytes=" + offset + "-" + end).rangeBehavior("standard").build(), ONCE);
            return verifiedBody(result, versionId, count,
                    "bytes " + offset + "-" + end + "/" + size);
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS GET failed", failure);
        }
    }

    private static InputStream verifiedBody(GetObjectResult result, String version, long size, String contentRange) {
        try {
            int expectedStatus = contentRange == null ? SUCCESS : PARTIAL_CONTENT;
            if (result.statusCode() != expectedStatus || !version.equals(result.versionId())
                    || Boolean.TRUE.equals(result.deleteMarker())
                    || !Objects.equals(result.contentLength(), size)
                    || !Objects.equals(contentRange, result.contentRange())) {
                throw precondition("OSS response did not prove the requested immutable byte window");
            }
            return new ExactObjectReadStream(result.body(), result::abort, size);
        } catch (RuntimeException | Error failure) {
            try {
                result.abort();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    @Override
    public ExactObjectRevision.Target requireReservedPutTarget(ObjectLocation location, String path, long size) {
        requireSize(size);
        // Preserve the provider-specific path and byte-limit checks before the shared receipt checks.
        objectKey(location, path);
        return location.exactTarget(path, size);
    }

    @Override
    public ExactObjectRevision putReservedRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType) throws IOException {
        var target = requireReservedPutTarget(location, path, size);
        var result = putOnce(target.objectKey(), data, target.sizeBytes(), contentType);
        // PutObject acknowledges the encryption algorithm, but not the CMK id.
        // Preserve the original version even if later exact metadata verification is unavailable.
        return target.acknowledged(requireVersion(result.versionId()));
    }

    @Override
    public ExactObjectRevision putReservedRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType, Duration maxIo) throws IOException {
        try {
            return OssSdkClients.withReservedPutDeadline(maxIo, () -> {
                try {
                    return putReservedRevision(location, path, data, size, contentType);
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
        } catch (java.io.UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    @Override
    public ExactObjectRevision putReservedComplianceRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType, Instant retainThrough, Duration maxIo) throws IOException {
        Objects.requireNonNull(retainThrough, "Original fixed retention");
        if (!retainThrough.isAfter(Instant.now())) throw new IllegalArgumentException("Expired retained PUT horizon");
        var target = requireReservedPutTarget(location, path, size);
        try {
            return OssSdkClients.withReservedPutDeadline(maxIo, () -> {
                try {
                    var result = putOnce(target.objectKey(), data, target.sizeBytes(), contentType, retainThrough);
                    return target.acknowledged(requireVersion(result.versionId()));
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
        } catch (java.io.UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    @Override
    public FileStat put(ObjectLocation location, String path, InputStream data, long size, String contentType)
            throws IOException {
        requireSize(size);
        var result = putOnce(objectKey(location, path), data, size, contentType);
        return committed(location, path, result.versionId(), result.eTag(), size);
    }

    private com.aliyun.sdk.service.oss2.models.PutObjectResult putOnce(String key,
            InputStream data, long size, String contentType) throws IOException {
        return putOnce(key, data, size, contentType, null);
    }

    private com.aliyun.sdk.service.oss2.models.PutObjectResult putOnce(String key,
            InputStream data, long size, String contentType, Instant retainThrough) throws IOException {
        var input = new ExactUploadStream(data, size);
        requireVersionedBucket();
        try {
            var request = PutObjectRequest.newBuilder().bucket(profile.bucket()).key(key)
                    .serverSideEncryption(encryption.algorithm()).body(BinaryData.fromStream(input, size));
            if (contentType != null && !contentType.isBlank()) request.contentType(contentType);
            if (!encryption.kmsKeyId().isEmpty()) request.serverSideEncryptionKeyId(encryption.kmsKeyId());
            if (retainThrough != null) {
                if (retainThrough.getNano() != 0) {
                    throw new IllegalArgumentException(
                            "Exact OSS retained PUT requires a whole-second non-rounded-down horizon");
                }
                request.header("x-oss-object-worm-mode", "COMPLIANCE")
                        .header("x-oss-object-worm-retain-until-date",
                                new java.time.format.DateTimeFormatterBuilder().appendInstant(3).toFormatter()
                                        .format(retainThrough));
            }
            var result = client.putObject(request.build(), ONCE);
            input.requireConsumed();
            if (result.statusCode() != SUCCESS
                    || !encryption.algorithm().equals(result.headers().get("x-oss-server-side-encryption"))) {
                throw unavailable("OSS PUT did not acknowledge successful encrypted storage", null);
            }
            return result;
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS PUT unacknowledged", failure);
        }
    }

    @Override
    public boolean supportsReservedMultipart(ObjectLocation location) {
        return profile.equals(location.profile());
    }

    @Override
    public ExactObjectRevision.Target requireReservedMultipartTarget(ObjectLocation location, String path,
            long sizeBytes) {
        ReservedMultipartUpload.requireSize(sizeBytes);
        objectKey(location, path);
        return location.exactTarget(path, sizeBytes);
    }

    @Override
    public ReservedMultipartUpload beginReservedMultipart(ObjectLocation location, String path,
            long sizeBytes, String contentType) {
        var target = requireReservedMultipartTarget(location, path, sizeBytes);
        String key = target.objectKey();
        String uploadId = OssMultipartAcknowledgement.uploadId(
                profile.bucket(), key, initiateMultipart(key, contentType));
        try {
            return new ReservedMultipartUpload(target, uploadId);
        } catch (IllegalArgumentException failure) {
            throw unavailable("OSS reserved multipart initiation has no valid original upload ACK", failure);
        }
    }

    @Override
    public MultipartUpload beginMultipart(ObjectLocation location, String path, String contentType) {
        String key = objectKey(location, path);
        String uploadId = OssMultipartAcknowledgement.uploadId(
                profile.bucket(), key, initiateMultipart(key, contentType));
        return new MultipartUpload(uploadId, location, path);
    }

    private InitiateMultipartUploadResult initiateMultipart(String key, String contentType) {
        requireVersionedBucket();
        try {
            var request = InitiateMultipartUploadRequest.newBuilder().bucket(profile.bucket()).key(key)
                    .serverSideEncryption(encryption.algorithm());
            if (contentType != null && !contentType.isBlank()) request.contentType(contentType);
            if (!encryption.kmsKeyId().isEmpty()) request.serverSideEncryptionKeyId(encryption.kmsKeyId());
            return client.initiateMultipartUpload(request.build(), ONCE);
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS multipart initiation unacknowledged", failure);
        }
    }

    @Override
    public UploadedPart uploadReservedPart(ObjectLocation location, String path, ReservedMultipartUpload upload,
            int partNumber, InputStream data, long size) throws IOException {
        var resolved = upload.resolve(location, path);
        MultipartPartManifest.requireReservedPart(upload, partNumber, size);
        return uploadPart(resolved, partNumber, data, size);
    }

    @Override
    public UploadedPart uploadPart(MultipartUpload upload, int partNumber, InputStream data, long size)
            throws IOException {
        requireSize(size);
        if (partNumber < 1 || partNumber > MAX_PART_NUMBER) throw invalidParts();
        String key = objectKey(upload.location(), upload.path());
        var input = new ExactUploadStream(data, size);
        try {
            var result = client.uploadPart(UploadPartRequest.newBuilder().bucket(profile.bucket()).key(key)
                    .uploadId(upload.uploadId()).partNumber((long) partNumber).contentLength(size)
                    .body(BinaryData.fromStream(input, size)).build(), ONCE);
            input.requireConsumed();
            return new UploadedPart(partNumber, OssMultipartAcknowledgement.partEtag(result), size);
        } catch (RuntimeException failure) {
            throw translate("OSS multipart part unacknowledged", failure);
        }
    }

    @Override
    public ExactObjectRevision completeReservedMultipart(ObjectLocation location, String path,
            ReservedMultipartUpload upload, List<UploadedPart> parts) {
        var resolved = upload.resolve(location, path);
        String key = objectKey(location, path);
        var manifest = MultipartPartManifest.forReservedTarget(upload, parts);
        CompleteMultipartUploadResult result;
        try {
            result = completeMultipartOnce(resolved, key, manifest);
        } catch (PangrovaException failure) {
            // A vanished upload or provider failure is not evidence of the exact authored version.
            throw unavailable("OSS reserved multipart completion ACK unavailable", failure);
        }
        OssMultipartAcknowledgement.completionEtag(
                profile.bucket(), key, encryption.algorithm(), result);
        // Persist this original provider version before a separately authorized stat/readback.
        // Specific KMS key identity is checked by statReservedRevision, not inferred from this ACK.
        try {
            return upload.target().acknowledged(result.versionId());
        } catch (IllegalArgumentException failure) {
            throw unavailable("OSS reserved multipart completion has no valid original version ACK", failure);
        }
    }

    @Override
    public FileStat statReservedRevision(ObjectLocation location, ExactObjectRevision receipt) {
        String path = location.requireRevisionPath(storageType(), receipt);
        var observed = stat(location, path, receipt.versionId(), true);
        if (observed.size() != receipt.sizeBytes()) {
            throw precondition("Reserved OSS revision size changed");
        }
        return observed;
    }

    @Override
    public FileStat statReservedRevision(ObjectLocation location, ExactObjectRevision receipt, Duration maxIo) {
        return OssSdkClients.withReservedStatDeadline(maxIo, () -> statReservedRevision(location, receipt));
    }

    @Override
    public FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts) {
        String key = objectKey(upload.location(), upload.path());
        var manifest = MultipartPartManifest.of(parts);
        var result = completeMultipartOnce(upload, key, manifest);
        String etag = OssMultipartAcknowledgement.completionEtag(
                profile.bucket(), key, encryption.algorithm(), result);
        return committed(upload.location(), upload.path(), result.versionId(), etag, manifest.sizeBytes());
    }

    private CompleteMultipartUploadResult completeMultipartOnce(MultipartUpload upload, String key,
            MultipartPartManifest manifest) {
        var completed = manifest.parts().stream().map(part -> Part.newBuilder()
                .partNumber((long) part.partNumber()).eTag(part.etag()).build()).toList();
        requireVersionedBucket();
        try {
            return client.completeMultipartUpload(CompleteMultipartUploadRequest.newBuilder()
                    .bucket(profile.bucket()).key(key).uploadId(upload.uploadId()).completeMultipartUpload(
                            CompleteMultipartUpload.newBuilder().parts(completed).build()).build(), ONCE);
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS multipart completion unacknowledged", failure);
        }
    }

    @Override
    public void abortMultipart(MultipartUpload upload) {
        String key = objectKey(upload.location(), upload.path());
        try {
            OssMultipartAbort.requireAbsent(client, profile.bucket(), key, upload.uploadId());
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS multipart abort unacknowledged", failure);
        }
    }

    @Override
    public FileListing list(ObjectLocation location, String prefix, String pageToken, int pageSize) {
        if (pageSize < 1 || pageSize > MAX_PAGE_SIZE) throw new IllegalArgumentException("Invalid OSS page size");
        FileListing.requireToken(pageToken);
        String root = key(location, prefix == null ? "" : prefix);
        String scoped = root.isEmpty() ? "" : root + "/";
        // pageSize is a maximum, not a guaranteed count. A valid provider XML page
        // with long names can exceed our fixed control-response byte budget. Retry
        // only that read-only page, keeping its original opaque continuation token.
        int limit = pageSize;
        while (true) {
            try {
                var request = ListObjectsV2Request.newBuilder().bucket(profile.bucket()).prefix(scoped)
                        .maxKeys((long) limit);
                if (pageToken != null) request.continuationToken(pageToken);
                var result = client.listObjectsV2(request.build(), ONCE);
                if (result.contents().size() > limit) {
                    throw unavailable("OSS list exceeded the requested page size", null);
                }
                return listedFiles(location, scoped, pageToken, result);
            } catch (PangrovaException failure) {
                throw failure;
            } catch (RuntimeException failure) {
                if (limit == 1 || !OversizedControlResponse.isCause(failure)) {
                    throw translate("OSS list failed", failure);
                }
                limit = Math.max(1, limit / 2);
            }
        }
    }

    private FileListing listedFiles(ObjectLocation location, String scoped, String previous,
            ListObjectsV2Result result) {
        var files = new ArrayList<FileStat>();
        String base = location.baseKey().isEmpty() ? "" : location.baseKey() + "/";
        for (var object : result.contents()) {
            String objectKey = object.key();
            if (!objectKey.startsWith(scoped) || !objectKey.startsWith(base)) {
                throw unavailable("OSS list returned an object outside the requested scope", null);
            }
            if (objectKey.equals(scoped) || objectKey.endsWith("/")) continue;
            String path = objectKey.substring(base.length());
            if (!key(location, path).equals(objectKey)) throw unavailable("Invalid OSS listing key", null);
            files.add(new FileStat(path, object.size(), object.lastModified(), object.eTag(), null, null, null));
        }
        return FileListing.providerPage(files, previous, result.isTruncated(), result.nextContinuationToken());
    }

    @Override
    public void delete(ObjectLocation location, String path, String expectedVersion) {
        String version = requireVersion(expectedVersion);
        stat(location, path, version);
        deleteExact(location, path, version);
    }

    @Override
    public void reclaimRevision(ObjectLocation location, ExactObjectRevision receipt, String sha256)
            throws IOException {
        reclaimRevisionWithEvidence(location, receipt, sha256);
    }

    @Override
    public ExactObjectReclaimEvidence reclaimRevisionWithEvidence(ObjectLocation location,
            ExactObjectRevision receipt, String sha256) throws IOException {
        return reclaimRevisionWithEvidence(location, receipt, sha256, () -> {});
    }

    @Override
    public ExactObjectReclaimEvidence reclaimRevisionWithEvidence(ObjectLocation location,
            ExactObjectRevision receipt, String sha256, Runnable requireOwner) throws IOException {
        return reclaimExact(location, location.requireRevisionPath(storageType(), receipt), receipt, sha256,
                requireOwner);
    }

    private ExactObjectReclaimEvidence reclaimExact(ObjectLocation location, String path,
            ExactObjectRevision receipt, String sha256, Runnable requireOwner) throws IOException {
        if (!Sha256Digests.isSha256Hex(sha256)) throw precondition("Invalid OSS byte receipt");
        var request = GetObjectRequest.newBuilder().bucket(profile.bucket())
                .key(objectKey(location, path)).versionId(receipt.versionId()).build();
        ExactObjectReclaimVerifier.checkpoint(requireOwner);
        var absent = verifyOrObserveAbsence(request, receipt, sha256, requireOwner);
        ExactObjectReclaimVerifier.checkpoint(requireOwner);
        if (absent.isPresent()) {
            return new ExactObjectReclaimEvidence(receipt, sha256, ExactObjectReclaimObservation.ALREADY_ABSENT,
                absent.orElseThrow());
        }
        var confirmed = ExactObjectReclaimVerifier.deleteAndConfirmAbsence(requireOwner,
                () -> deleteExact(location, path, receipt.versionId()),
                OssObjectStoreAccessor::classifyDeleteFailure, () -> confirmExactAbsence(request));
        return new ExactObjectReclaimEvidence(receipt, sha256, ExactObjectReclaimObservation.AFTER_DELETE_REQUEST,
                confirmed);
    }

    private static ExactDeleteFailure classifyDeleteFailure(RuntimeException failure) {
        if (exactAbsenceReason(failure).isPresent()) return ExactDeleteFailure.EXACT_ABSENCE;
        return OssMutationOutcome.isAmbiguous(failure) ? ExactDeleteFailure.AMBIGUOUS : ExactDeleteFailure.TERMINAL;
    }

    private Optional<ExactObjectAbsenceReason> verifyOrObserveAbsence(GetObjectRequest request, ExactObjectRevision
            receipt,
            String sha256, Runnable requireOwner) throws IOException {
        if (receipt.sizeBytes() > ExactObjectRangeTransfer.MAX_RANGE_BYTES) {
            return verifyLargeRevision(request, receipt, sha256, requireOwner);
        }
        // Only the initial exact GET can provide absence; an error consuming an already
        // returned body or checking the owner is not a provider absence observation.
        GetObjectResult result;
        try {
            result = client.getObject(request, ONCE);
        } catch (RuntimeException failure) {
            var absent = exactAbsenceReason(failure);
            if (absent.isPresent()) return absent;
            if (failure instanceof PangrovaException translated) throw translated;
            throw translate("OSS exact reclaim verification failed", failure);
        }
        try (var input = verifiedBody(result, receipt.versionId(), receipt.sizeBytes(), null)) {
            if (!ExactObjectReclaimVerifier.matches(input, receipt.sizeBytes(), sha256, requireOwner)) {
                throw precondition("OSS reclaim digest differs");
            }
        }
        return Optional.empty();
    }

    private Optional<ExactObjectAbsenceReason> verifyLargeRevision(GetObjectRequest original,
            ExactObjectRevision receipt, String sha256, Runnable requireOwner) throws IOException {
        try {
            if (!ExactObjectReclaimVerifier.matchesRanges(receipt.sizeBytes(), sha256,
                    (offset, length) -> openVerificationRange(original, receipt, offset, length), requireOwner)) {
                throw precondition("OSS reclaim digest differs");
            }
            return Optional.empty();
        } catch (InitialRevisionAbsence absence) {
            return Optional.of(absence.reason());
        }
    }

    private InputStream openVerificationRange(GetObjectRequest original, ExactObjectRevision receipt,
            long offset, long count) throws IOException {
        long end = offset + count - 1;
        var request = GetObjectRequest.newBuilder().bucket(original.bucket()).key(original.key())
                .versionId(original.versionId()).range("bytes=" + offset + "-" + end).rangeBehavior("standard").build();
        GetObjectResult result;
        try {
            result = client.getObject(request, ONCE);
        } catch (RuntimeException failure) {
            // Only the first provider response can observe pre-existing absence. Once a
            // positive window has entered verification, no incomplete digest becomes absence.
            if (offset == 0) {
                var absence = exactAbsenceReason(failure);
                if (absence.isPresent()) throw new InitialRevisionAbsence(absence.orElseThrow());
            }
            if (failure instanceof PangrovaException translated) throw translated;
            throw translate("OSS exact reclaim verification failed", failure);
        }
        return verifiedBody(result, receipt.versionId(), count,
                "bytes " + offset + "-" + end + "/" + receipt.sizeBytes());
    }


    private ExactObjectAbsenceReason confirmExactAbsence(GetObjectRequest request) {
        GetObjectResult unexpected;
        try {
            unexpected = client.getObject(request, ONCE);
        } catch (RuntimeException failure) {
            var absent = exactAbsenceReason(failure);
            if (absent.isPresent()) return absent.orElseThrow();
            if (failure instanceof PangrovaException translated) throw translated;
            throw translate("OSS exact reclaim confirmation failed", failure);
        }
        // The provider returned a data response, not an exact absence observation.
        // A failure disposing of that response must never be classified as absence.
        var present = unavailable("Exact OSS storage generation is still present after reclaim", null);
        try {
            unexpected.abort();
        } catch (RuntimeException cleanup) {
            present.addSuppressed(cleanup);
        }
        throw present;
    }

    private void deleteExact(ObjectLocation location, String path, String version) {
        try {
            var result = client.deleteObject(DeleteObjectRequest.newBuilder().bucket(profile.bucket())
                    .key(objectKey(location, path)).versionId(version).build(), ONCE);
            if (result.statusCode() != NO_CONTENT || !version.equals(result.versionId())
                    || Boolean.TRUE.equals(result.deleteMarker())) {
                throw unavailable("OSS exact delete did not acknowledge the data version", null);
            }
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS exact delete unacknowledged", failure);
        }
    }

    private FileStat committed(ObjectLocation location, String path, String version, String etag, long size) {
        var observed = stat(location, path, requireVersion(version), true);
        if (etag == null || !etag.equals(observed.etag()) || size != observed.size()) {
            throw unavailable("OSS completion receipt differs from exact HEAD", null);
        }
        return observed;
    }

    private void requireVersionedBucket() {
        try {
            var result = client.getBucketVersioning(GetBucketVersioningRequest.newBuilder()
                    .bucket(profile.bucket()).build(), ONCE);
            if (result.versioningConfiguration() == null
                    || !"Enabled".equals(result.versioningConfiguration().status())) {
                throw unavailable("OSS file writes require enabled bucket versioning", null);
            }
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS bucket versioning could not be verified", failure);
        }
    }

    private String key(ObjectLocation location, String path) {
        if (!profile.equals(location.profile())) {
            throw precondition("OSS object location differs from provider profile");
        }
        String key = location.key(path);
        if (key.isEmpty() && !profile.prefix().isEmpty()) {
            throw precondition("OSS location has no scoped base key");
        }
        return key;
    }

    private String objectKey(ObjectLocation location, String path) {
        if (path == null || relative(path).isEmpty()) {
            throw new PangrovaException(PangrovaErrorCode.FILE_PATH_INVALID, "OSS object path is empty");
        }
        String key = key(location, path);
        if (key.getBytes(StandardCharsets.UTF_8).length > MAX_OBJECT_KEY_BYTES) {
            throw new PangrovaException(PangrovaErrorCode.FILE_PATH_INVALID, "OSS object key exceeds its byte limit");
        }
        return key;
    }

    private static String relative(String path) {
        return path.startsWith("/") ? path.substring(1) : path;
    }

    private static String requireVersion(String version) {
        if (version == null || version.isBlank() || "null".equals(version)) {
            throw precondition("OSS requires an immutable provider version id");
        }
        return version;
    }

    private static void requireSize(long size) {
        if (size < 0 || size > MAX_PUT_BYTES) {
            throw new PangrovaException(PangrovaErrorCode.FILE_LIMIT_EXCEEDED, "Invalid OSS upload size");
        }
    }

    private static Optional<ExactObjectAbsenceReason> exactAbsenceReason(Throwable failure) {
        var service = ServiceException.asCause(failure);
        if (service == null || service.statusCode() != NOT_FOUND
                || service.headers() == null || service.headers().entrySet().stream().anyMatch(entry ->
                        "x-oss-delete-marker".equalsIgnoreCase(entry.getKey())
                                && "true".equalsIgnoreCase(entry.getValue()))) {
            return Optional.empty();
        }
        // OSS documents NoSuchKey for an absent requested version as well.
        return ExactObjectAbsenceReason.fromProviderCode(service.errorCode());
    }

    private static PangrovaException translate(String message, RuntimeException failure) {
        var service = ServiceException.asCause(failure);
        if (service != null && service.statusCode() == NOT_FOUND) {
            return new PangrovaException(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND, message, failure);
        }
        if (service != null && service.statusCode() == PRECONDITION_FAILED) {
            return new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED, message, failure);
        }
        return unavailable(message, failure);
    }

    private static PangrovaException unavailable(String message, Throwable cause) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE, message, cause);
    }

    private static PangrovaException precondition(String message) {
        return new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED, message);
    }

    private static PangrovaException invalidParts() {
        return new PangrovaException(PangrovaErrorCode.FILE_UPLOAD_STATE_INVALID, "Invalid OSS multipart manifest");
    }
}
