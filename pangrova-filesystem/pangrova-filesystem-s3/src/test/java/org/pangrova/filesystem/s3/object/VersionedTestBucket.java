package org.pangrova.filesystem.s3.object;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.testing.testkit.MinioContainer;
import org.testcontainers.containers.GenericContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.VersioningConfiguration;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** A fresh bucket and independent raw inventory for exact-version interop checks. */
public final class VersionedTestBucket implements AutoCloseable {
    private final GenericContainer<?> server;
    private final S3Client client;
    private final String bucket;
    private final ObjectLocation location;

    private VersionedTestBucket(GenericContainer<?> server, S3Client client, String bucket, ObjectLocation location) {
        this.server = server;
        this.client = client;
        this.bucket = bucket;
        this.location = location;
    }

    public static VersionedTestBucket start(String purpose) {
        return start(purpose, "private/" + purpose, "version-test", UUID.randomUUID().toString());
    }

    /** Share short-lived fixture credentials with the actual host through its configured secret resolver. */
    public static VersionedTestBucket start(String purpose, String directory, String key, String secret) {
        if (key == null || key.isBlank() || secret == null || secret.isBlank()) {
            throw new IllegalArgumentException("Missing temporary MinIO identity");
        }
        var server = MinioContainer.create().withEnv("MINIO_ROOT_USER", key)
                .withEnv("MINIO_ROOT_PASSWORD", secret).withCommand("server", "/data");
        server.start();
        try {
            String endpoint = "http://" + server.getHost() + ":" + server.getMappedPort(9000);
            var client = S3Client.builder().endpointOverride(URI.create(endpoint)).region(Region.US_EAST_1)
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(key, secret)))
                    .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build()).build();
            try {
                String bucket = purpose + "-" + UUID.randomUUID();
                client.createBucket(request -> request.bucket(bucket));
                client.putBucketVersioning(request -> request.bucket(bucket).versioningConfiguration(
                        VersioningConfiguration.builder().status(BucketVersioningStatus.ENABLED).build()));
                assertEquals(BucketVersioningStatus.ENABLED,
                        client.getBucketVersioning(request -> request.bucket(bucket)).status());
                var location = ObjectLocation.forRoot(purpose, StorageType.S3, "s3://" + bucket + "/" + directory,
                        endpoint, "us-east-1", Map.of("access-key-id", key, "secret-access-key", secret),
                        Map.of("path-style-access", "true"));
                return new VersionedTestBucket(server, client, bucket, location);
            } catch (RuntimeException | Error failure) {
                client.close();
                throw failure;
            }
        } catch (RuntimeException | Error failure) {
            server.stop();
            throw failure;
        }
    }

    public ObjectLocation location() {
        return location;
    }

    public ObjectStoreAccessorProvider newProvider() {
        return S3ObjectStoreAccessorProvider.explicit(location.profile());
    }

    /** Prove that a route requiring no object access never requests credentials. */
    public static ObjectStoreAccessorProvider unusedProvider() {
        return new S3ObjectStoreAccessorProvider(() -> {
            throw new AssertionError("Unexpected credential request on an unused object route");
        });
    }

    public List<ExactObjectRevision> versions() {
        var listed = client.listObjectVersions(request -> request.bucket(bucket));
        assertThat(listed.isTruncated()).isFalse();
        assertThat(listed.deleteMarkers()).isEmpty();
        return listed.versions().stream().map(object -> {
            assertThat(object.key()).startsWith(location.baseKey() + "/");
            assertThat(object.versionId()).isNotBlank().isNotEqualTo("null");
            assertThat(object.size()).isPositive();
            return new ExactObjectRevision(StorageType.S3, location.revisionScopeSha256(), object.key(),
                    object.versionId(), object.size());
        }).toList();
    }

    /** Only the private fixture can remove one of its own verified immutable versions. */
    public void removeExact(ExactObjectRevision revision) {
        assertThat(server.isRunning()).isTrue();
        assertEquals("http://" + server.getHost() + ":" + server.getMappedPort(9000), location.profile().endpoint());
        assertEquals(bucket, location.profile().bucket());
        assertEquals(StorageType.S3, revision.provider());
        assertEquals(location.revisionScopeSha256(), revision.scopeSha256());
        assertThat(revision.objectKey()).startsWith(location.baseKey() + "/");
        assertThat(versions()).containsOnlyOnce(revision);
        var removed = client.deleteObject(request -> request.bucket(bucket).key(revision.objectKey())
                .versionId(revision.versionId()));
        assertEquals(revision.versionId(), removed.versionId());
    }

    public byte[] readExact(ExactObjectRevision revision, Duration timeout) {
        assertEquals(StorageType.S3, revision.provider());
        assertEquals(location.revisionScopeSha256(), revision.scopeSha256());
        assertThat(revision.objectKey()).startsWith(location.baseKey() + "/");
        var request = GetObjectRequest.builder().bucket(bucket).key(revision.objectKey())
                .versionId(revision.versionId()).overrideConfiguration(options -> options.apiCallTimeout(timeout))
                .build();
        var response = client.getObjectAsBytes(request);
        assertEquals(revision.versionId(), response.response().versionId());
        assertEquals(revision.sizeBytes(), response.response().contentLength().longValue());
        return response.asByteArray();
    }

    @Override
    public void close() {
        try {
            client.close();
        } finally {
            server.stop();
        }
    }
}
