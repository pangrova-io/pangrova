package org.pangrova.shuffle.server;

import org.pangrova.shuffle.server.exception.RejectedPutException;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.shuffle.server.enums.FailureKind;
import org.pangrova.shuffle.server.enums.PutResult;
import org.pangrova.shuffle.server.exception.ShuffleServiceException;

import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** S3-compatible immutable batch storage using conditional object creation. */
final class S3ShuffleObjectStorage implements ShuffleObjectStorage {

    private static final int MAX_DELETE_OBJECTS = 1000;
    private static final int HTTP_CONFLICT = 409;
    private static final int HTTP_PRECONDITION_FAILED = 412;
    private static final int HTTP_NOT_FOUND = 404;
    private static final String MANIFEST_RESERVATION = "pangrova-manifest-reservation";

    private final S3Client client;
    private final String bucket;
    private final String prefix;

    private S3ShuffleObjectStorage(
            S3Client client,
            String bucket,
            String prefix) {
        this.client = client;
        this.bucket = bucket;
        this.prefix = prefix;
    }

    static S3ShuffleObjectStorage create(
            ShuffleServiceConfig.ObjectStorage config) {
        S3ClientBuilder builder = S3Client.builder()
                .region(Region.of(config.region()))
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                        .apiCallTimeout(config.apiCallTimeout())
                        .apiCallAttemptTimeout(config.apiCallAttemptTimeout())
                        .retryPolicy(requestSafeRetries())
                        .build())
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(config.pathStyleAccess())
                        .build());
        if (config.endpoint() != null) {
            builder.endpointOverride(config.endpoint());
        }
        return new S3ShuffleObjectStorage(
                builder.build(), config.bucket(), config.prefix());
    }

    static RetryPolicy requestSafeRetries() {
        RetryPolicy defaults = RetryPolicy.defaultRetryPolicy();
        return defaults.toBuilder()
                .additionalRetryConditionsAllowed(false)
                // A timed-out PUT can finish after a replay succeeds. Keep the single
                // submission's uncertain outcome attached to its durable reservation.
                .retryCondition(context -> !(context.originalRequest() instanceof PutObjectRequest)
                        && defaults.retryCondition().shouldRetry(context))
                .build();
    }

    static S3ShuffleObjectStorage testing(
            S3Client client,
            String bucket,
            String prefix) {
        return new S3ShuffleObjectStorage(client, bucket, prefix);
    }

    @Override
    public PutResult putImmutable(
            String key, Supplier<InputStream> data, long sizeBytes, byte[] sha256) {
        return putImmutable(putRequest(key, sha256).build(), key, data, sizeBytes, sha256);
    }

    @Override
    public PutResult putManifestNode(String key, byte[] bytes, byte[] sha256, UUID reservationId) {
        var request = putRequest(key, sha256).metadata(Map.of(MANIFEST_RESERVATION, reservationId.toString())).build();
        return putImmutable(request, key, () -> new ByteArrayInputStream(bytes), bytes.length, sha256);
    }

    private PutObjectRequest.Builder putRequest(String key, byte[] sha256) {
        return PutObjectRequest.builder()
                .bucket(bucket)
                .key(objectKey(key))
                .checksumSHA256(Base64.getEncoder().encodeToString(sha256))
                .overrideConfiguration(AwsRequestOverrideConfiguration.builder()
                        .putHeader("If-None-Match", "*")
                        .build());
    }

    private PutResult putImmutable(PutObjectRequest request, String key, Supplier<InputStream> data,
            long sizeBytes, byte[] sha256) {
        try {
            client.putObject(request, RequestBody.fromContentProvider(
                    data::get, sizeBytes, "application/octet-stream"));
        } catch (S3Exception rejection) {
            if (rejection.statusCode() == HTTP_NOT_FOUND && rejection.awsErrorDetails() != null
                    && "NoSuchBucket".equals(rejection.awsErrorDetails().errorCode())) {
                throw new RejectedPutException("Shuffle object bucket does not exist", rejection);
            }
            if (rejection.statusCode() == HTTP_PRECONDITION_FAILED && rejection.awsErrorDetails() != null
                    && "PreconditionFailed".equals(rejection.awsErrorDetails().errorCode())) {
                return PutResult.PRECONDITION_FAILED;
            }
            if (rejection.statusCode() != HTTP_CONFLICT
                    && rejection.statusCode() != HTTP_PRECONDITION_FAILED) {
                throw rejection;
            }
            verifyReplay(PutResult.PRECONDITION_FAILED, key, sizeBytes, sha256);
        }
        return PutResult.CONFIRMED;
    }

    @Override
    public Optional<ManifestWriteReceipt> manifestWriteReceipt(StoredVersion version) {
        String reservation;
        try {
            var response = client.headObject(HeadObjectRequest.builder().bucket(bucket)
                    .key(objectKey(version.key())).versionId(version.versionId()).build());
            reservation = response.metadata().get(MANIFEST_RESERVATION);
        } catch (S3Exception failure) {
            if (failure.statusCode() == HTTP_NOT_FOUND) return Optional.empty();
            throw failure;
        }
        if (reservation == null) return Optional.empty();
        try {
            UUID id = UUID.fromString(reservation);
            return id.toString().equals(reservation)
                    ? Optional.of(new ManifestWriteReceipt(version.key(), id)) : Optional.empty();
        } catch (IllegalArgumentException invalidReservation) {
            return Optional.empty();
        }
    }

    @Override
    public byte[] get(String key, long sizeBytes) {
        int size = Math.toIntExact(sizeBytes);
        if (size <= 0) {
            throw new IllegalArgumentException("shuffle object size must be positive");
        }
        byte[] data = client.getObject(
                GetObjectRequest.builder().bucket(bucket).key(objectKey(key)).build(),
                (response, input) -> readExact(response, input, size));
        if (data.length != size) {
            throw new ShuffleServiceException(FailureKind.CORRUPT, "stored shuffle object has an unexpected length");
        }
        return data;
    }

    private static byte[] readExact(GetObjectResponse response, AbortableInputStream input, int size)
            throws IOException {
        if (response.contentLength() == null || response.contentLength() != size) {
            input.abort();
            return new byte[0];
        }
        byte[] bytes = new byte[size];
        if (input.readNBytes(bytes, 0, size) != size || input.read() != -1) {
            input.abort();
            return new byte[0];
        }
        return bytes;
    }

    @Override
    public void verifyStored(String key, long sizeBytes, byte[] sha256) {
        var response = client.headObject(HeadObjectRequest.builder()
                .bucket(bucket).key(objectKey(key)).checksumMode(ChecksumMode.ENABLED).build());
        String expected = Base64.getEncoder().encodeToString(sha256);
        if (response.contentLength() != sizeBytes
                || response.checksumSHA256() == null
                || !response.checksumSHA256().equals(expected)) {
            throw new IllegalStateException(
                    "durable shuffle object metadata does not match accepted batch");
        }
    }

    @Override
    public void deleteVersions(List<StoredVersion> versions) {
        if (versions.isEmpty()) return;
        var objects = versions.stream().map(version -> ObjectIdentifier.builder()
                .key(objectKey(version.key())).versionId(version.versionId()).build()).toList();
        var response = client.deleteObjects(DeleteObjectsRequest.builder()
                .bucket(bucket).delete(Delete.builder().objects(objects).quiet(true).build()).build());
        if (!response.errors().isEmpty()) {
            var first = response.errors().get(0);
            throw new IllegalStateException("shuffle object cleanup failed for "
                    + response.errors().size() + " version(s): key=" + first.key()
                    + " version=" + first.versionId() + " code=" + first.code());
        }
    }

    @Override
    public VersionPage listVersions(String keyPrefix, int limit) {
        if (limit <= 0 || limit > MAX_DELETE_OBJECTS) {
            throw new IllegalArgumentException("object cleanup page limit is invalid");
        }
        String fullPrefix = objectKey(keyPrefix);
        var response = client.listObjectVersions(ListObjectVersionsRequest.builder()
                .bucket(bucket).prefix(fullPrefix).maxKeys(limit).build());
        List<StoredVersion> versions = new ArrayList<>();
        response.versions().forEach(version -> versions.add(storedVersion(
                fullPrefix, version.key(), version.versionId(), false)));
        response.deleteMarkers().forEach(marker -> versions.add(storedVersion(
                fullPrefix, marker.key(), marker.versionId(), true)));
        Boolean truncated = response.isTruncated();
        if (truncated == null || (truncated && versions.isEmpty()) || versions.size() > limit) {
            throw new IllegalStateException("Object storage returned an invalid shuffle cleanup page");
        }
        return new VersionPage(versions, truncated);
    }

    private StoredVersion storedVersion(String fullPrefix, String key, String versionId, boolean deleteMarker) {
        // The literal "null" version is addressable even after bucket versioning is suspended.
        if (key == null || !key.startsWith(fullPrefix) || versionId == null || versionId.isEmpty()) {
            throw new IllegalStateException("Object storage returned an invalid shuffle object version");
        }
        return new StoredVersion(key.substring(prefix.length() + 1), versionId, deleteMarker);
    }

    @Override
    public void close() {
        client.close();
    }

    private String objectKey(String key) {
        return prefix + "/" + key;
    }

}
