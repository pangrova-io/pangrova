package org.pangrova.metadata.testinfra;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.testing.testkit.file.S3VersionedMultipartFixture;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Real PUT and independent historical read on the test kit's file-backed S3 endpoint.
 * The payload exercises metadata publication only. It is not a searchable index.
 */
public final class VersionedIndexReportFixture implements AutoCloseable {
    public static final String SCOPE = Sha256Digests.sha256Hex("versioned-index-report-fixture");

    private static final String OWNER = "test-owner";
    private static final String BUCKET = "warehouse";

    private final S3VersionedMultipartFixture store;
    private final SSLContext tls;

    public VersionedIndexReportFixture(Path directory) {
        try {
            tls = SSLContext.getInstance("TLS");
            store = new S3VersionedMultipartFixture(Files.createTempDirectory(
                    Files.createDirectories(directory), "index-"), BUCKET, OWNER);
            try {
                tls.init(null, store.trustManagers(), null);
            } catch (java.security.KeyManagementException failure) {
                store.close();
                throw failure;
            }
        } catch (Exception failure) {
            throw new IllegalStateException("Could not start test index storage", failure);
        }
    }

    public static GenerationPageCompletion completion(Path directory, GenerationJob job, GenerationLease lease,
            List<GenerationOutput> descriptions, Instant now) {
        try (var reports = new VersionedIndexReportFixture(directory)) {
            return reports.publish(job, lease, descriptions, now);
        }
    }

    /** Freeze the real versioned test authority into the job's original stage binding. */
    public static org.pangrova.protocol.v2.ArtifactWriteBinding outputTemplate(GenerationJob job) {
        var checksum = org.pangrova.protocol.v2.Checksum.newBuilder()
                .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(com.google.protobuf.ByteString.copyFrom(new byte[32]));
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName("catalog").setCatalogIncarnationId("instance-a").setCatalogRevision(7)
                .setConnectorProvider("iceberg").setConfigurationFingerprint(checksum);
        var authority = org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder().setCatalog(catalog)
                .setRootUri(job.stagingUri()).setRequireS3Version(true)
                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(SCOPE))).build();
        var original = org.pangrova.protocol.v2.ArtifactWriteBinding.newBuilder()
                .setArtifactId(job.artifactId()).setArtifactType(job.artifactType())
                .setGeneration(job.stagingGeneration()).setSourceId(job.sourceId())
                .setSourceSnapshot(job.sourceSnapshot()).setStagingUri(job.stagingUri())
                .setExecutionKind(org.pangrova.protocol.v2.ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD)
                .build();
        return org.pangrova.protocol.storage.NativeIndexOutputStorageContract.freezeOriginalTemplate(
                job.tenantId(), job.stagingUri(), authority, original);
    }

    /** Canonical original stage binding bytes for metadata tests without protocol ownership. */
    public static byte[] originalBindings(GenerationJob job) {
        return org.pangrova.protocol.v2.OperatorBindingSet.newBuilder()
                .addBindings(org.pangrova.protocol.v2.OperatorBinding.newBuilder()
                        .setOutputArtifact(outputTemplate(job)))
                .build().toByteArray();
    }

    public GenerationPageCompletion publish(GenerationJob job, GenerationLease lease,
            List<GenerationOutput> descriptions, Instant now) {
        URI root = URI.create(job.stagingUri());
        if (!"s3".equals(root.getScheme()) || !BUCKET.equals(root.getHost()) || root.getPath().endsWith("/")
                || !job.jobId().equals(lease.jobId()) || !job.tenantId().equals(lease.tenantId())) {
            throw new IllegalArgumentException("Index test requires the original staging root and lease");
        }
        String prefix = root.getPath().substring(1) + "/attempt-"
                + Sha256Digests.sha256Hex(lease.pageId() + ":" + lease.fencingToken()) + "/";
        var verified = new ArrayList<GenerationOutput>();
        try {
            for (var description : descriptions) {
                String key = prefix + Sha256Digests.sha256Hex(description.objectId());
                verified.add(put(key, description));
            }
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        return GenerationArtifactReportFixture.indexCompletion(job, lease, List.copyOf(verified), now);
    }

    private GenerationOutput put(String key, GenerationOutput description) throws IOException {
        if (description.sizeBytes() <= 0 || description.sizeBytes() > 65536
                || !description.s3VersionId().isEmpty() || description.exactRevision().isPresent()) {
            throw new IllegalArgumentException("Expected a small, unversioned test payload description");
        }
        byte[] payload = new byte[Math.toIntExact(description.sizeBytes())];
        java.util.Arrays.fill(payload, (byte) description.ordinal());
        var connection = open(key);
        String version;
        try {
            connection.setRequestMethod("PUT");
            connection.setDoOutput(true);
            connection.setFixedLengthStreamingMode(payload.length);
            try (var body = connection.getOutputStream()) {
                body.write(payload);
            }
            if (connection.getResponseCode() != 200) throw new IOException("Expected a versioned PUT");
            version = connection.getHeaderField("x-amz-version-id");
        } finally {
            connection.disconnect();
        }
        var revision = new ExactObjectRevision(StorageType.S3, SCOPE, key, version, payload.length);
        var stored = store.historicalObject(key, version).orElseThrow();
        if (stored.bytes() != payload.length || !Sha256Digests.matchesSha256(payload, stored.sha256())) {
            throw new IOException("Index bytes differ from the acknowledged version");
        }
        return new GenerationOutput(description.objectId(), "s3://" + BUCKET + "/" + key, description.objectRole(),
                description.sourceObjectId(), description.ordinal(), description.scope(), stored.bytes(),
                description.rowCount(), stored.sha256(), description.encryptionKeyRef(), version,
                java.util.Optional.of(revision));
    }

    private HttpsURLConnection open(String target) throws IOException {
        var connection = (HttpsURLConnection) URI.create(store.endpoint() + "/" + BUCKET + "/" + target)
                .toURL().openConnection();
        connection.setSSLSocketFactory(tls.getSocketFactory());
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        connection.setInstanceFollowRedirects(false);
        connection.setRequestProperty("x-amz-expected-bucket-owner", OWNER);
        return connection;
    }

    public ExactObjectReclaimEvidence reclaim(ExactObjectRevision revision, String checksum) {
        try {
            var original = store.historicalObject(revision.objectKey(), revision.versionId()).orElseThrow();
            if (!SCOPE.equals(revision.scopeSha256()) || revision.provider() != StorageType.S3
                    || !checksum.equals(original.sha256()) || revision.sizeBytes() != original.bytes()) {
                throw new IllegalArgumentException("Unrecognized original index output");
            }
            String target = revision.objectKey() + "?versionId=" + java.net.URLEncoder.encode(
                    revision.versionId(), java.nio.charset.StandardCharsets.UTF_8);
            var delete = open(target);
            try {
                delete.setRequestMethod("DELETE");
                if (delete.getResponseCode() != 204
                        || !revision.versionId().equals(delete.getHeaderField("x-amz-version-id"))) {
                    throw new IOException("Expected an exact-version delete");
                }
            } finally {
                delete.disconnect();
            }
            var read = open(target);
            try {
                if (read.getResponseCode() != 404) throw new IOException("Deleted version still available");
                try (var error = read.getErrorStream()) {
                    var body = new String(error.readNBytes(1024), java.nio.charset.StandardCharsets.UTF_8);
                    if (!body.contains("<Code>NoSuchVersion</Code>")) {
                        throw new IOException("Unconfirmed version absence");
                    }
                }
            } finally {
                read.disconnect();
            }
            return new ExactObjectReclaimEvidence(revision, checksum, ExactObjectReclaimObservation.AFTER_DELETE_REQUEST,
                    ExactObjectAbsenceReason.NO_SUCH_VERSION);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    @Override
    public void close() {
        try {
            store.close();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
