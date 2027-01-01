package org.pangrova.filesystem.s3.object;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.VersionedObjectNamespace;
import org.pangrova.filesystem.api.object.enums.ObjectNamespaceCreateOutcome;
import org.pangrova.filesystem.s3.client.S3ClientRoutes;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.LegacyMd5Plugin;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** S3 version history and checksum evidence, independent of any scheduling or retirement policy. */
public final class S3VersionedObjectNamespace implements VersionedObjectNamespace {
    private static final int MAX_DELETE_OBJECTS = 1000;
    private static final int HTTP_CONFLICT = 409;
    private static final int HTTP_PRECONDITION_FAILED = 412;
    private static final int HTTP_NOT_FOUND = 404;
    private static final int SHA256_BYTES = 32;
    private final S3Client client;
    private final ObjectLocation location;
    private final String bucket;
    private final String prefix;
    private final String scopeSha256;

    /**
     * Takes ownership even if route validation fails. A client with an ambient endpoint override
     * cannot represent a namespace recorded against the default AWS route.
     */
    public static S3VersionedObjectNamespace takeOwnership(S3Client client, ObjectLocation location) {
        java.util.Objects.requireNonNull(client);
        try {
            if (location.baseKey().isEmpty()) throw new IllegalArgumentException("Expected a nonempty namespace");
            S3ClientRoutes.requireRoute(client, location.profile());
            return new S3VersionedObjectNamespace(client, location);
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, client);
            throw failure;
        }
    }

    private S3VersionedObjectNamespace(S3Client client, ObjectLocation location) {
        this.client = client;
        this.location = location;
        this.bucket = location.profile().bucket();
        this.prefix = location.baseKey();
        this.scopeSha256 = location.revisionScopeSha256();
    }

    /** Reads may retry. Writes surface an uncertain outcome to their owner. */
    public static RetryPolicy requestSafeRetries() {
        RetryPolicy defaults = RetryPolicy.defaultRetryPolicy();
        return defaults.toBuilder()
                .additionalRetryConditionsAllowed(false)
                // A timed-out PUT can finish after a replay succeeds. Keep the single
                // submission's uncertain outcome attached to its durable reservation.
                .retryCondition(context -> !(context.originalRequest() instanceof PutObjectRequest)
                        && defaults.retryCondition().shouldRetry(context))
                .build();
    }

    @Override
    public void observeFreshAllocation(FreshAllocation expected, List<org.pangrova.common.file.ExactObjectRevision> originals, Runnable requireCurrent) {
        if ("minio".equals(expected.account())) {
            MinioFreshAllocation.observe(client, location, expected, originals, requireCurrent);
            return;
        }
        S3FreshAllocation.observe(client, location, expected, originals, requireCurrent);
    }

    @Override
    public ObjectNamespaceCreateOutcome create(String key, Supplier<InputStream> data, long sizeBytes,
            byte[] sha256, Map<String, String> tags) {
        if (sizeBytes < 0 || sha256 == null || sha256.length != SHA256_BYTES) {
            throw new IllegalArgumentException("Object creation requires size and SHA-256");
        }
        var request = PutObjectRequest.builder().bucket(bucket)
                .expectedBucketOwner(location.profile().expectedBucketOwner()).key(objectKey(key))
                .checksumSHA256(Base64.getEncoder().encodeToString(sha256))
                .metadata(Map.copyOf(tags)).overrideConfiguration(config -> {
                    config.putHeader("If-None-Match", "*");
                    S3ObjectStoreAccessor.singleAttempt(config);
                }).build();
        try {
            client.putObject(request, RequestBody.fromContentProvider(
                    data::get, sizeBytes, "application/octet-stream"));
        } catch (S3Exception rejection) {
            String code = rejection.awsErrorDetails() == null ? null : rejection.awsErrorDetails().errorCode();
            int status = rejection.statusCode();
            if (status == HTTP_NOT_FOUND && "NoSuchBucket".equals(code)) {
                return ObjectNamespaceCreateOutcome.NAMESPACE_MISSING;
            }
            if ((status == HTTP_PRECONDITION_FAILED && "PreconditionFailed".equals(code))
                    || (status == HTTP_CONFLICT && "ConditionalRequestConflict".equals(code))) {
                return ObjectNamespaceCreateOutcome.CONFLICT;
            }
            throw rejection;
        }
        return ObjectNamespaceCreateOutcome.CREATED;
    }

    @Override
    public Optional<Map<String, String>> metadata(Version version) {
        if (!scopeSha256.equals(version.scopeSha256())) throw new IllegalArgumentException("Foreign namespace");
        String key = objectKey(version.key());
        HeadObjectResponse response;
        try {
            response = client.headObject(HeadObjectRequest.builder().bucket(bucket)
                    .expectedBucketOwner(location.profile().expectedBucketOwner())
                    .key(key).versionId(version.versionId()).build());
        } catch (S3Exception failure) {
            if (failure.statusCode() == HTTP_NOT_FOUND) return Optional.empty();
            throw failure;
        }
        if (version.deleteMarker() || Boolean.TRUE.equals(response.deleteMarker())
                || !matchesVersion(key, version.versionId(), response.versionId())) {
            throw new IllegalStateException("Provider returned metadata of a different object version");
        }
        return Optional.of(Map.copyOf(response.metadata()));
    }

    private boolean matchesVersion(String key, String requested, String observed) {
        if (requested.equals(observed)) return true;
        // A HEAD of the explicit null slot can omit the version header on unversioned S3.
        // Confirm that very slot independently. A missing header never proves an immutable version.
        if (!"null".equals(requested) || observed != null) return false;
        var page = client.listObjectVersions(ListObjectVersionsRequest.builder()
                .bucket(bucket).expectedBucketOwner(location.profile().expectedBucketOwner())
                .prefix(key).maxKeys(1).build());
        if (page.versions().size() != 1 || !page.deleteMarkers().isEmpty()) return false;
        var slot = page.versions().get(0);
        return key.equals(slot.key()) && requested.equals(slot.versionId()) && Boolean.TRUE.equals(slot.isLatest());
    }

    @Override
    public InputStream open(String key, long size) {
        if (size < 0) throw new IllegalArgumentException("Object size must not be negative");
        var response = client.getObject(GetObjectRequest.builder().bucket(bucket)
                .expectedBucketOwner(location.profile().expectedBucketOwner()).key(objectKey(key)).build());
        if (!Long.valueOf(size).equals(response.response().contentLength())) {
            response.abort();
            throw mismatch();
        }
        return new ExactObjectReadStream(response, response::abort, size);
    }

    private static PangrovaException mismatch() {
        return new PangrovaException(PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED,
                "Stored object has an unexpected length");
    }

    @Override
    public boolean matches(String key, long sizeBytes, byte[] sha256) {
        var response = client.headObject(HeadObjectRequest.builder()
                .bucket(bucket).expectedBucketOwner(location.profile().expectedBucketOwner())
                .key(objectKey(key)).checksumMode(ChecksumMode.ENABLED).build());
        String expected = Base64.getEncoder().encodeToString(sha256);
        return Long.valueOf(sizeBytes).equals(response.contentLength()) && expected.equals(response.checksumSHA256());
    }

    @Override
    public void deleteRetiredVersions(String relativeDirectory, List<Version> versions) {
        String root = directory(relativeDirectory);
        if (versions.size() > MAX_DELETE_OBJECTS || versions.stream().anyMatch(version ->
                !scopeSha256.equals(version.scopeSha256()) || !objectKey(version.key()).startsWith(root))) {
            throw new IllegalArgumentException("Version deletion exceeds or escapes its retired directory");
        }
        if (versions.isEmpty()) return;
        var objects = versions.stream().map(version -> ObjectIdentifier.builder()
                .key(objectKey(version.key())).versionId(version.versionId()).build()).toList();
        var response = client.deleteObjects(DeleteObjectsRequest.builder()
                .bucket(bucket).expectedBucketOwner(location.profile().expectedBucketOwner())
                // The SDK computes Content-MD5 over the final XML, including for caller-supplied clients.
                .overrideConfiguration(config -> config.addPlugin(LegacyMd5Plugin.create()))
                .delete(Delete.builder().objects(objects).quiet(true).build()).build());
        if (!response.errors().isEmpty()) {
            var first = response.errors().get(0);
            throw new IllegalStateException("shuffle object cleanup failed for "
                    + response.errors().size() + " version(s): key=" + first.key()
                    + " version=" + first.versionId() + " code=" + first.code());
        }
    }

    @Override
    public Page firstPage(String keyPrefix, int limit) {
        if (limit <= 0 || limit > MAX_DELETE_OBJECTS) {
            throw new IllegalArgumentException("object cleanup page limit is invalid");
        }
        String fullPrefix = directory(keyPrefix);
        var response = client.listObjectVersions(ListObjectVersionsRequest.builder()
                .bucket(bucket).expectedBucketOwner(location.profile().expectedBucketOwner())
                .prefix(fullPrefix).maxKeys(limit).build());
        List<Version> versions = new ArrayList<>();
        response.versions().forEach(version -> versions.add(storedVersion(
                fullPrefix, version.key(), version.versionId(), false)));
        response.deleteMarkers().forEach(marker -> versions.add(storedVersion(
                fullPrefix, marker.key(), marker.versionId(), true)));
        Boolean truncated = response.isTruncated();
        if (truncated == null || (truncated && versions.isEmpty()) || versions.size() > limit
                || new java.util.HashSet<>(versions).size() != versions.size()) {
            throw new IllegalStateException("Object storage returned an invalid shuffle cleanup page");
        }
        return new Page(versions, truncated);
    }

    private Version storedVersion(String fullPrefix, String key, String versionId, boolean deleteMarker) {
        // The literal "null" version is addressable even after bucket versioning is suspended.
        if (key == null || !key.startsWith(fullPrefix) || versionId == null || versionId.isEmpty()) {
            throw new IllegalStateException("Object storage returned an invalid shuffle object version");
        }
        String relative = key.substring(prefix.length() + 1);
        if (!objectKey(relative).equals(key)) throw new IllegalStateException("Invalid listed object key");
        return new Version(scopeSha256, relative, versionId, deleteMarker);
    }

    @Override
    public void close() {
        client.close();
    }

    private String directory(String value) {
        if (value == null || !value.endsWith("/") || value.length() < 2) {
            throw new IllegalArgumentException("Expected a nonempty directory with trailing slash");
        }
        return objectKey(value.substring(0, value.length() - 1)) + "/";
    }

    private String objectKey(String key) {
        if (key == null || key.isEmpty() || key.startsWith("/")) throw new IllegalArgumentException("Invalid key");
        return location.key(key);
    }

}
