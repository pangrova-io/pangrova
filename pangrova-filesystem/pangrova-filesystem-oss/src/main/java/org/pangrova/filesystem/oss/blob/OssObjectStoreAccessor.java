package org.pangrova.filesystem.oss.blob;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.OperationOptions;
import com.aliyun.sdk.service.oss2.exceptions.ServiceException;
import com.aliyun.sdk.service.oss2.models.AbortMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUpload;
import com.aliyun.sdk.service.oss2.models.CompleteMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.DeleteObjectRequest;
import com.aliyun.sdk.service.oss2.models.GetBucketVersioningRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectRequest;
import com.aliyun.sdk.service.oss2.models.GetObjectResult;
import com.aliyun.sdk.service.oss2.models.HeadObjectRequest;
import com.aliyun.sdk.service.oss2.models.HeadObjectResult;
import com.aliyun.sdk.service.oss2.models.InitiateMultipartUploadRequest;
import com.aliyun.sdk.service.oss2.models.ListObjectsV2Request;
import com.aliyun.sdk.service.oss2.models.ListObjectsV2Result;
import com.aliyun.sdk.service.oss2.models.Part;
import com.aliyun.sdk.service.oss2.models.PutObjectRequest;
import com.aliyun.sdk.service.oss2.models.UploadPartRequest;
import com.aliyun.sdk.service.oss2.transport.BinaryData;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.blob.BlobInputStream;
import org.pangrova.filesystem.api.object.ExactUploadStream;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;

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
    private static final int BUFFER_SIZE = 8192;
    private final OSSClient client;
    private final StorageProfile profile;
    private final OssBlobStorage.Encryption encryption;

    OssObjectStoreAccessor(OSSClient client, StorageProfile profile, OssBlobStorage.Encryption encryption) {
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
        return openExactVersionRange(location, pinned, offset, length);
    }

    @Override
    public InputStream openExactVersionRange(ObjectLocation location, FileStat pinned,
            long offset, long length) throws IOException {
        return openPinnedRange(location, pinned.path(), pinned.immutableVersionId(), pinned.size(), offset, length);
    }

    @Override
    public boolean supportsExactVersionReads() { return true; }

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
    public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
            long offset, long length) throws IOException {
        String path = location.requireRevisionPath(storageType(), receipt);
        return openPinnedRange(location, path, receipt.versionId(), receipt.sizeBytes(), offset, length);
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
        var body = new BlobInputStream(Objects.requireNonNull(result.body(), "OSS response body"), result::abort);
        try {
            int expectedStatus = contentRange == null ? SUCCESS : PARTIAL_CONTENT;
            if (result.statusCode() != expectedStatus || !version.equals(result.versionId())
                    || Boolean.TRUE.equals(result.deleteMarker())
                    || !Objects.equals(result.contentLength(), size)
                    || !Objects.equals(contentRange, result.contentRange())) {
                throw precondition("OSS response did not prove the requested immutable byte window");
            }
            return new OssExactRangeStream(body, size);
        } catch (RuntimeException | Error failure) {
            try {
                body.abort();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    @Override
    public ExactObjectRevision putReservedRevision(ObjectLocation location, String path, InputStream data,
            long size, String contentType) throws IOException {
        requireSize(size);
        // Preserve the provider-specific path and byte-limit checks before the shared receipt checks.
        objectKey(location, path);
        var target = location.exactTarget(path, size);
        var result = putOnce(target.objectKey(), data, target.sizeBytes(), contentType);
        var receipt = target.acknowledged(requireVersion(result.versionId()));
        // PutObject documents an algorithm acknowledgement, but not the CMK id.
        // Verify the exact authored generation, never latest, when a specific key is required.
        if (!encryption.kmsKeyId().isEmpty()) {
            committed(location, path, receipt.versionId(), result.eTag(), receipt.sizeBytes());
        }
        return receipt;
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
        var input = new ExactUploadStream(data, size);
        requireVersionedBucket();
        try {
            var request = PutObjectRequest.newBuilder().bucket(profile.bucket()).key(key)
                    .serverSideEncryption(encryption.algorithm()).body(BinaryData.fromStream(input, size));
            if (contentType != null && !contentType.isBlank()) request.contentType(contentType);
            if (!encryption.kmsKeyId().isEmpty()) request.serverSideEncryptionKeyId(encryption.kmsKeyId());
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
    public MultipartUpload beginMultipart(ObjectLocation location, String path, String contentType) {
        String key = objectKey(location, path);
        requireVersionedBucket();
        try {
            var request = InitiateMultipartUploadRequest.newBuilder().bucket(profile.bucket()).key(key)
                    .serverSideEncryption(encryption.algorithm());
            if (contentType != null && !contentType.isBlank()) request.contentType(contentType);
            if (!encryption.kmsKeyId().isEmpty()) request.serverSideEncryptionKeyId(encryption.kmsKeyId());
            String id = client.initiateMultipartUpload(request.build(), ONCE).initiateMultipartUpload().uploadId();
            if (id == null || id.isBlank()) throw unavailable("OSS returned no upload id", null);
            return new MultipartUpload(id, location, path);
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS multipart initiation unacknowledged", failure);
        }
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
            if (result.statusCode() != SUCCESS) {
                throw unavailable("OSS multipart part did not acknowledge successful storage", null);
            }
            return new UploadedPart(partNumber, result.eTag(), size);
        } catch (RuntimeException failure) {
            throw translate("OSS multipart part unacknowledged", failure);
        }
    }

    @Override
    public FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts) {
        String key = objectKey(upload.location(), upload.path());
        if (parts.isEmpty() || parts.size() > MAX_PART_NUMBER) throw invalidParts();
        long size = 0;
        var manifest = new ArrayList<Part>(parts.size());
        for (var part : parts.stream().sorted(Comparator.comparingInt(UploadedPart::partNumber)).toList()) {
            if (part.partNumber() != manifest.size() + 1) throw invalidParts();
            size = Math.addExact(size, part.size());
            manifest.add(Part.newBuilder().partNumber((long) part.partNumber()).eTag(part.etag()).build());
        }
        requireVersionedBucket();
        try {
            var result = client.completeMultipartUpload(CompleteMultipartUploadRequest.newBuilder()
                    .bucket(profile.bucket()).key(key).uploadId(upload.uploadId()).completeMultipartUpload(
                            CompleteMultipartUpload.newBuilder().parts(manifest).build()).build(), ONCE);
            return committed(upload.location(), upload.path(), result.versionId(),
                    result.completeMultipartUpload().eTag(), size);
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
            client.abortMultipartUpload(AbortMultipartUploadRequest.newBuilder().bucket(profile.bucket()).key(key)
                    .uploadId(upload.uploadId()).build(), ONCE);
        } catch (RuntimeException failure) {
            throw translate("OSS multipart abort unacknowledged", failure);
        }
    }

    @Override
    public FileListing list(ObjectLocation location, String prefix, String pageToken, int pageSize) {
        if (pageSize < 1 || pageSize > MAX_PAGE_SIZE) throw new IllegalArgumentException("Invalid OSS page size");
        String root = key(location, prefix == null ? "" : prefix);
        String scoped = root.isEmpty() ? "" : root + "/";
        try {
            var request = ListObjectsV2Request.newBuilder().bucket(profile.bucket()).prefix(scoped)
                    .maxKeys((long) pageSize);
            if (pageToken != null && !pageToken.isBlank()) request.continuationToken(pageToken);
            var result = client.listObjectsV2(request.build(), ONCE);
            if (result.contents().size() > pageSize) {
                throw unavailable("OSS list exceeded the requested page size", null);
            }
            return listedFiles(location, scoped, result);
        } catch (PangrovaException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw translate("OSS list failed", failure);
        }
    }

    private FileListing listedFiles(ObjectLocation location, String scoped, ListObjectsV2Result result) {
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
        String next = Boolean.TRUE.equals(result.isTruncated()) ? result.nextContinuationToken() : null;
        if (Boolean.TRUE.equals(result.isTruncated()) && (next == null || next.isBlank())) {
            throw unavailable("OSS list returned no continuation token", null);
        }
        return new FileListing(files, next);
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
        String path = location.requireRevisionPath(storageType(), receipt);
        reclaimExactVersion(location, path, receipt.versionId(), receipt.sizeBytes(), sha256);
    }

    @Override
    public void reclaimExactVersion(ObjectLocation location, String path, String versionId, long sizeBytes,
                                    String sha256) throws IOException {
        var receipt = location.exactRevision(path, versionId, sizeBytes);
        location.requireRevisionPath(storageType(), receipt);
        if (!Sha256Digests.isSha256Hex(sha256)) throw precondition("Invalid OSS byte receipt");
        var request = GetObjectRequest.newBuilder().bucket(profile.bucket())
                .key(objectKey(location, path)).versionId(receipt.versionId()).build();
        if (!verifyExactStorageGeneration(request, receipt, sha256)) return;
        try {
            deleteExact(location, path, receipt.versionId());
        } catch (RuntimeException failure) {
            if (!exactAbsent(failure)) throw failure;
        }
        confirmExactAbsence(request);
    }

    private boolean verifyExactStorageGeneration(GetObjectRequest request, ExactObjectRevision receipt,
            String sha256) throws IOException {
        // HEAD 404 may have an empty body; only the exact GET can supply
        // the provider's explicit absent-object or absent-version error code.
        try {
            var result = client.getObject(request, ONCE);
            var digest = Sha256Digests.sha256();
            try (var input = verifiedBody(result, receipt.versionId(), receipt.sizeBytes(), null)) {
                byte[] buffer = new byte[BUFFER_SIZE];
                int count;
                while ((count = input.read(buffer)) != -1) digest.update(buffer, 0, count);
            }
            if (!Sha256Digests.equalSha256(HexFormat.of().formatHex(digest.digest()), sha256)) {
                throw precondition("OSS reclaim digest differs");
            }
        } catch (RuntimeException failure) {
            if (exactAbsent(failure)) return false;
            if (failure instanceof PangrovaException translated) throw translated;
            throw translate("OSS exact reclaim verification failed", failure);
        }
        return true;
    }

    private void confirmExactAbsence(GetObjectRequest request) {
        try {
            var unexpected = client.getObject(request, ONCE);
            unexpected.abort();
            throw unavailable("Exact OSS storage generation is still present after reclaim", null);
        } catch (RuntimeException failure) {
            if (exactAbsent(failure)) return;
            if (failure instanceof PangrovaException translated) throw translated;
            throw translate("OSS exact reclaim confirmation failed", failure);
        }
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

    private static boolean exactAbsent(Throwable failure) {
        var service = ServiceException.asCause(failure);
        if (service == null || service.statusCode() != NOT_FOUND
                || service.headers() == null || service.headers().entrySet().stream().anyMatch(entry ->
                        "x-oss-delete-marker".equalsIgnoreCase(entry.getKey())
                                && "true".equalsIgnoreCase(entry.getValue()))) {
            return false;
        }
        // OSS documents NoSuchKey for an absent requested version as well.
        return "NoSuchVersion".equals(service.errorCode()) || "NoSuchKey".equals(service.errorCode());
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
