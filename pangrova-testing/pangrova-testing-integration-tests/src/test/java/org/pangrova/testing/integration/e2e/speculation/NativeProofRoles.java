// SPDX-License-Identifier: Apache-2.0
package org.pangrova.testing.integration.e2e.speculation;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.net.ssl.TrustManagerFactory;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.s3.object.MinioQualificationGrants;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.RetainedIcebergOriginalRead;
import org.testcontainers.containers.GenericContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;

/** One disposable allocation. Only the parent installs IAM. Every data request uses an enrolled MinIO user. */
final class NativeProofRoles implements AutoCloseable {
    private static final String WRITER = "pvnativeproofwrite";
    private static final String READER = "pvnativeproofread";
    private static final String ADMIN_READER = "pvnativeadminread";
    private static final String DATA_WRITER = "pvnativedatawrite";
    private static final String DATA_READER = "pvnativedataread";
    private static final String OBSERVER = "pvnativeobserve";
    private static final String PAIMON_WRITER = "pvnativepaimon";
    private static final String PAIMON_READER = "pvnativepaimonread";
    private static final String READER_PREFIX = "meta.native-proof-reader.storage.";
    private static final String REGION = "us-east-1";
    static final Duration SDK_TIMEOUT = Duration.ofSeconds(30);

    private final URI endpoint;
    private final TrustManagerFactory trust;
    private final String proofBucket;
    private final String dataBucket;
    private final String paimonBucket;
    private final ObjectLocation proof;
    private final ObjectLocation data;
    private final Map<String, String> users;
    private final Set<String> originalAttempts = new HashSet<>();
    private final Map<String, S3Client> clients = new HashMap<>();
    private boolean closed;

    private NativeProofRoles(URI endpoint, TrustManagerFactory trust, String proofBucket, String dataBucket,
            String paimonBucket, Map<String, String> users) {
        this.endpoint = endpoint;
        this.trust = trust;
        this.proofBucket = proofBucket;
        this.dataBucket = dataBucket;
        this.paimonBucket = paimonBucket;
        this.users = Map.copyOf(users);
        proof = location("native-proof", proofRoot());
        data = location("iceberg-warehouse", dataRoot());
    }

    static NativeProofRoles create(GenericContainer<?> container, URI endpoint, TrustManagerFactory trust,
            S3Client admin, Path ca) throws IOException {
        if (!endpoint.equals(URI.create("https://localhost:" + container.getMappedPort(9000)))) {
            throw new IOException("Native fixture requires its own loopback MinIO");
        }
        var proof = versioned(admin, "proof");
        var data = versioned(admin, "iceberg");
        var paimon = versioned(admin, "paimon");
        var policies = new HashMap<>(MinioQualificationGrants.policies(proof, data));
        if (!policies.keySet().equals(Set.of(WRITER, READER, DATA_WRITER, DATA_READER, ADMIN_READER, OBSERVER))) {
            throw new IOException("Unexpected native IAM roster");
        }
        policies.put(PAIMON_WRITER, NativeMinioUsers.paimon(paimon, true));
        policies.put(PAIMON_READER, NativeMinioUsers.paimon(paimon, false));
        var users = NativeMinioUsers.install(container, ca, policies);
        return new NativeProofRoles(endpoint, trust, proof, data, paimon, users);
    }

    private static String versioned(S3Client admin, String purpose) throws IOException {
        var bucket = "native-" + purpose + "-" + UUID.randomUUID();
        admin.createBucket(r -> r.bucket(bucket));
        admin.putBucketVersioning(r -> r.bucket(bucket)
                .versioningConfiguration(c -> c.status(BucketVersioningStatus.ENABLED)));
        if (admin.getBucketVersioning(r -> r.bucket(bucket)).status() != BucketVersioningStatus.ENABLED) {
            throw new IOException("Missing immutable versions for native " + purpose);
        }
        return bucket;
    }

    private ObjectLocation location(String profile, String uri) {
        return ObjectLocation.forRoot(profile, StorageType.S3, uri, endpoint.toString(), REGION,
                Map.of(), Map.of("path-style-access", "true"));
    }

    String account() { return "minio"; }
    String proofRoot() { return "s3://" + proofBucket + "/native-proof"; }
    String proofScope() { return proof.revisionScopeSha256(); }
    String dataBucket() { return dataBucket; }
    String warehouse() { return dataRoot(); }
    String dataRoot() { return "s3://" + dataBucket + "/warehouse"; }
    String dataScope() { return data.revisionScopeSha256(); }
    String proofWriterId() { return "minio:user:" + WRITER; }
    String dataWriterId() { return "minio:user:" + DATA_WRITER; }
    String observerId() { return "minio:user:" + OBSERVER; }
    String proofGuardSha256() { return MinioQualificationGrants.guard(proofBucket, dataBucket, true); }
    String dataGuardSha256() { return MinioQualificationGrants.guard(proofBucket, dataBucket, false); }
    String paimonBucket() { return paimonBucket; }
    S3Client paimonObjects() { return client(PAIMON_WRITER); }
    S3Client paimonReader() { return client(PAIMON_READER); }

    Map<String, String> dataProperties() {
        return Map.of("native.storage.s3.endpoint", endpoint.toString(), "native.storage.s3.region", REGION,
                "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
                "native.storage.s3.access-key", "${ENV:AWS_ACCESS_KEY_ID}",
                "native.storage.s3.secret-key", "${ENV:AWS_SECRET_ACCESS_KEY}");
    }

    void configureDataWriter(Map<String, String> environment) { environment(environment, DATA_WRITER); }
    void configureDataReader(Map<String, String> environment) { environment(environment, DATA_READER); }

    private void environment(Map<String, String> env, String user) {
        env.keySet().removeIf(name -> name.startsWith("AWS_") || name.startsWith("MINIO_"));
        env.put("AWS_ACCESS_KEY_ID", user);
        env.put("AWS_SECRET_ACCESS_KEY", users.get(user));
        env.put("AWS_REGION", REGION);
        env.put("AWS_EC2_METADATA_DISABLED", "true");
    }

    Map<String, String> writer() { return route("meta.native-proof-writer.storage.", proof, WRITER); }
    Map<String, String> reader() { return route(READER_PREFIX, proof, READER); }
    Map<String, String> administratorReader() { return route(READER_PREFIX, proof, ADMIN_READER); }

    Map<String, String> observer() {
        var result = new HashMap<>(route(READER_PREFIX, proof, OBSERVER));
        result.put("meta.native-slot-peer.data-aliases", "iceberg");
        result.putAll(route("meta.native-fresh-observer.data.iceberg.storage.", data, OBSERVER));
        return Map.copyOf(result);
    }

    private Map<String, String> route(String prefix, ObjectLocation location, String user) {
        return Map.of(prefix + "provider", "S3", prefix + "route-mode", "minio-qualification",
                prefix + "scope-name", location.profile().name(),
                prefix + "root-uri", "s3://" + location.profile().bucket() + "/" + location.baseKey(),
                prefix + "endpoint", endpoint.toString(), prefix + "region", REGION,
                prefix + "path-style-access", "true", prefix + "access-key-id", user,
                prefix + "secret-access-key", users.get(user));
    }

    private synchronized S3Client client(String user) {
        if (closed) throw new IllegalStateException("Native fixture closed");
        return clients.computeIfAbsent(user, role -> S3Client.builder()
                .region(Region.US_EAST_1).endpointOverride(endpoint).forcePathStyle(true)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(role, users.get(role))))
                .overrideConfiguration(c -> c.apiCallTimeout(SDK_TIMEOUT)
                        .retryStrategy(software.amazon.awssdk.retries.StandardRetryStrategy.builder().maxAttempts(1).build()))
                .httpClientBuilder(Apache5HttpClient.builder().tlsTrustManagersProvider(trust::getTrustManagers))
                .build());
    }

    ListObjectVersionsResponse warehouseVersions() {
        return client(DATA_READER).listObjectVersions(r -> r.bucket(dataBucket).prefix(data.baseKey() + "/"));
    }

    /** Read only the already authorized metadata version, through the same IAM role used by read processes. */
    void requireMetadata(RetainedIcebergOriginalRead original, MetaCallDeadline workflow) throws IOException {
        var ref = original.metadata();
        // The allocation binds the warehouse. An SDK receipt binds the exact table under it.
        StorageObjectScope.object("s3", dataRoot(), original.tableRoot());
        var table = location(data.profile().name(), original.tableRoot());
        var path = table.requireRevisionPath(StorageType.S3, ref);
        if (ref.sizeBytes() <= 0 || !ref.matchesLocation(original.metadataUri(), ref.sizeBytes())
                || !path.startsWith("metadata/") || !original.metadataUri().equals(original.tableRoot() + "/" + path)) {
            throw new IOException("Original Iceberg metadata differs from its warehouse");
        }
        workflow.limit(original.expiresAt());
        var digest = Sha256Digests.sha256();
        try (var body = client(DATA_READER).getObject(r -> r.bucket(dataBucket)
                .key(ref.objectKey()).versionId(ref.versionId()).overrideConfiguration(c ->
                        c.apiCallTimeout(Duration.ofNanos(workflow.remainingNanos()))))) {
            if (!ref.versionId().equals(body.response().versionId())
                    || !Long.valueOf(ref.sizeBytes()).equals(body.response().contentLength())) {
                throw new IOException("Iceberg metadata version or length changed");
            }
            long remaining = ref.sizeBytes();
            var buffer = new byte[64 * 1024];
            while (remaining > 0) {
                workflow.requireLive();
                int count = body.read(buffer, 0, (int) Math.min(remaining, buffer.length));
                if (count <= 0) throw new IOException("Truncated Iceberg metadata");
                digest.update(buffer, 0, count);
                remaining -= count;
            }
            if (body.read() != -1 || !HexFormat.of().formatHex(digest.digest()).equals(original.metadataSha256())) {
                throw new IOException("Iceberg metadata does not match the retained digest");
            }
        }
        workflow.requireLive();
    }

    /** The one original conditional request. Never infer success or submit a second PUT after an uncertain result. */
    synchronized ExactObjectRevision putOriginal(String relativeKey, byte[] body) throws IOException {
        if (relativeKey == null || relativeKey.isBlank() || relativeKey.startsWith("/")
                || body.length == 0 || body.length > 128 * 1024 * 1024) {
            throw new IOException("Invalid original object");
        }
        var key = proof.key(relativeKey);
        if (!originalAttempts.add(key)) throw new IOException("Original object was already issued");
        var response = client(WRITER).putObject(r -> r.bucket(proofBucket).key(key)
                .ifNoneMatch("*").contentLength((long) body.length), RequestBody.fromBytes(body));
        return proof.exactRevision(relativeKey, response.versionId(), body.length);
    }

    /** Check only the immutable version accepted for this key, using the read-only administrator account. */
    void requireOriginal(ExactObjectRevision ref, byte[] expected) throws IOException {
        proof.requireRevisionPath(StorageType.S3, ref);
        if (expected.length == 0 || expected.length > 128 * 1024 * 1024 || ref.sizeBytes() != expected.length) {
            throw new IOException("Invalid signed original size");
        }
        try (var body = client(ADMIN_READER).getObject(r -> r.bucket(proofBucket)
                .key(ref.objectKey()).versionId(ref.versionId()))) {
            if (!ref.versionId().equals(body.response().versionId())
                    || !Long.valueOf(ref.sizeBytes()).equals(body.response().contentLength())) {
                throw new IOException("Versioned proof object differs from its signed original");
            }
            var chunk = new byte[Math.min(expected.length, 64 * 1024)];
            for (int start = 0; start < expected.length;) {
                int count = body.read(chunk, 0, Math.min(chunk.length, expected.length - start));
                if (count <= 0 || !java.util.Arrays.equals(expected, start, start + count, chunk, 0, count)) {
                    throw new IOException("Versioned proof object differs from its signed original");
                }
                start += count;
            }
            if (body.read() != -1) throw new IOException("Unexpected bytes after the signed original");
        }
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        var releases = clients.values().stream().<Runnable>map(client -> client::close).toArray(Runnable[]::new);
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, releases);
    }
}
