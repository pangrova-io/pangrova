package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaExternalRegistrationTaskTest {
    private static final String MANIFEST = "manifest";

    @Test
    void retainsOneImmutableOriginalObjectInventory() {
        verifyInventory("s3", StorageType.S3);
    }

    @Test
    void retainsOriginalOssInventoryWithoutTranslatingProvider() {
        verifyInventory("oss", StorageType.OSS);
    }

    @Test
    void independentlyRequiresExactReadsBeforeStatForBothProviders() throws IOException {
        verifyReadback("s3", StorageType.S3);
        verifyReadback("oss", StorageType.OSS);
    }

    @Test
    void evidenceRequiresTheOriginalCatalogTenantAndBytes() {
        var original = inventory("s3", "a".repeat(64));
        var stored = MetaExternalRegistrationTask.encode(original);
        var current = MetaExternalRegistrationTask.decode(scope("tenant", 1), stored);
        assertThat(current.registration().sameRegistration(original.registration())).isTrue();
        assertThat(current.objects()).isEqualTo(original.objects());
        assertThatThrownBy(() -> MetaExternalRegistrationTask.decode(scope("other", 1), stored))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaExternalRegistrationTask.decode(scope("tenant", 2), stored))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void readRoleRequiresTheSignedRegistrationAndWholeOriginalInventory() {
        var original = MetaExternalRegistrationTask.encode(inventory("oss", "a".repeat(64)));
        var selected = scope("tenant", 1);
        var digest = Sha256Digests.sha256Hex(original.evidence().toByteArray());
        var verified = MetaExternalLanceRead.requireEvidence(selected, original, digest);
        assertThat(verified.registration().registrationId()).isEqualTo(original.id().toString());
        var replacement = MetaExternalRegistrationTask.encode(inventory("oss", "a".repeat(64)));
        assertThatThrownBy(() -> MetaExternalLanceRead.requireEvidence(selected, replacement, digest))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaExternalLanceRead.requireEvidence(scope("other", 1), original, digest))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> MetaExternalLanceRead.requireEvidence(scope("tenant", 2), original, digest))
                .isInstanceOf(SecurityException.class);
    }

    private static org.pangrova.metastore.client.ExternalRegistrationClient.Scope scope(String tenant, long revision) {
        return new org.pangrova.metastore.client.ExternalRegistrationClient.Scope("user", 4, tenant,
                "lake", "incarnation", revision, "raw", "events");
    }

    @Test
    void externalRootCannotBeAnAncestorOrDescendantOfManagedData() {
        String root = "s3://lake-bucket/managed";
        MetaExternalRegistrationTask.requireSeparateRoots(root, root + "-external");
        for (String invalid : List.of(root, root + "/", "s3://lake-bucket/", root + "/external")) {
            assertThatThrownBy(() -> MetaExternalRegistrationTask.requireSeparateRoots(root, invalid))
                    .isInstanceOf(SecurityException.class);
        }
    }

    private static void verifyReadback(String scheme, StorageType provider) throws IOException {
        var location = ObjectLocation.forRoot(ExternalLanceObservation.PROFILE, provider,
                scheme + "://lake-bucket/events", "https://" + scheme + ".fixture.example",
                "us-east-1", Map.of(), Map.of());
        var observation = inventory(scheme, location.revisionScopeSha256());
        long budget = observation.objects().get(0).bytes();
        observation.verify(location, new Readback(provider, true, "provider-version"), budget, () -> {});
        var replaced = new Readback(provider, true, "replacement");
        assertThatThrownBy(() -> observation.verify(location, replaced, budget, () -> {}))
                .isInstanceOf(IOException.class).hasMessageContaining("admitted revision");
        var reopened = new Readback(provider, false, "provider-version");
        assertThatThrownBy(() -> observation.verify(location, reopened, budget, () -> {}))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("External observation requires exact provider version reads");
        var tampered = new Readback(provider, true, "provider-version", "tampered");
        assertThatThrownBy(() -> observation.verify(location, tampered, budget, () -> {}))
                .isInstanceOf(IOException.class).hasMessageContaining("admitted digest");
    }

    private static void verifyInventory(String scheme, StorageType provider) {
        var observation = inventory(scheme, "a".repeat(64));
        assertThat(observation.storageType()).isEqualTo(provider);
    }

    private static ExternalLanceObservation inventory(String scheme, String scope) {
        var deployment = new SourceCatalogDeployment("lake", "incarnation", 1);
        var key = new SourceTableKey("tenant", new SchemaTableName("raw", "events"));
        String root = scheme + "://lake-bucket/events";
        byte[] schema = "schema".getBytes(StandardCharsets.UTF_8);
        byte[] manifest = MANIFEST.getBytes(StandardCharsets.UTF_8);
        String digest = Sha256Digests.sha256Hex(manifest);
        String uri = root + "/_versions/1.manifest";
        var receipt = new Receipt(scope, uri, "provider-version", manifest.length, digest);
        var registration = new ExternalSourceRegistration(key, java.util.UUID.randomUUID().toString(), root, 1,
                HexFormat.of().parseHex(Sha256Digests.sha256Hex(schema)), HexFormat.of().parseHex(digest),
                schema, deployment.revision());
        var original = new ArrayList<>(List.of(receipt));
        var observation = new ExternalLanceObservation(deployment, registration, uri, original);
        original.clear();
        assertThat(observation.objects()).containsExactly(receipt);
        assertThatThrownBy(() -> observation.objects().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThat(observation.objects()).containsExactly(receipt);
        return observation;
    }

    private record Readback(StorageType storageType, boolean supportsExactVersionReads, String observedVersion,
                            String content) implements ObjectStoreAccessor {
        Readback(StorageType storageType, boolean supportsExactVersionReads, String observedVersion) {
            this(storageType, supportsExactVersionReads, observedVersion, MANIFEST);
        }
        @Override public FileStat statRevision(ObjectLocation location, ExactObjectRevision revision) {
            if (!supportsExactVersionReads) throw new AssertionError("Unqualified provider received a stat");
            assertThat(revision).isEqualTo(location.exactRevision(
                    "_versions/1.manifest", "provider-version", MANIFEST.getBytes(StandardCharsets.UTF_8).length));
            return new FileStat(location.requireRevisionPath(storageType, revision), revision.sizeBytes(),
                    Instant.EPOCH, null, null, observedVersion, null, observedVersion);
        }

        @Override public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision revision,
                long offset, long length) {
            if (!supportsExactVersionReads) throw new AssertionError("Unqualified provider received a range");
            assertThat(observedVersion).isEqualTo(revision.versionId());
            assertThat(offset).isZero();
            assertThat(length).isEqualTo(revision.sizeBytes());
            return new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8));
        }

        @Override public FileStat head(ObjectLocation l, String p) { throw new AssertionError(); }
        @Override public InputStream openRange(ObjectLocation l, String p, long o, long n, String version) {
            throw new AssertionError();
        }
        @Override public FileStat put(ObjectLocation l, String p, InputStream in, long n, String type) {
            throw new AssertionError();
        }
        @Override public MultipartUpload beginMultipart(ObjectLocation l, String p, String type) {
            throw new AssertionError();
        }
        @Override public UploadedPart uploadPart(MultipartUpload u, int part, InputStream in, long n) {
            throw new AssertionError();
        }
        @Override public FileStat completeMultipart(MultipartUpload u, List<UploadedPart> parts) {
            throw new AssertionError();
        }
        @Override public void abortMultipart(MultipartUpload u) { throw new AssertionError(); }
        @Override public FileListing list(ObjectLocation l, String p, String token, int limit) {
            throw new AssertionError();
        }
        @Override public void delete(ObjectLocation l, String p, String version) { throw new AssertionError(); }
    }
}
