package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.protocol.source.SourceCleanupCodec;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.MinioContainer;
import org.testcontainers.containers.GenericContainer;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** An actual Native Lance write, PostgreSQL publication, and exact-version cleanup on MinIO. */
class VersionedLanceCleanupIntegrationTest extends ContainerTestBase {
    private static final String BUCKET = "lance-versions";
    private static final String WAREHOUSE = "s3://" + BUCKET + "/warehouse";
    private static final String URI_TABLE = WAREHOUSE + "/example.lance";
    @TempDir Path directory;

    @Test
    void cleanupAfterReplacementAndDeleteMarkerRemovesOnlyTheVersionReturnedByTheWriter() throws Exception {
        String user = "lance-test";
        String password = UUID.randomUUID().toString();
        try (var minio = MinioContainer.create().withEnv("MINIO_ROOT_USER", user)
                .withEnv("MINIO_ROOT_PASSWORD", password).withCommand("server", "/data")) {
            minio.start();
            mc(minio, "alias", "set", "store", "http://127.0.0.1:9000", user, password);
            mc(minio, "mb", "--with-lock", "store/" + BUCKET);
            mc(minio, "version", "enable", "store/" + BUCKET);

            String endpoint = new URI("http", null, minio.getHost(), minio.getMappedPort(9000),
                    null, null, null).toString();
            var fixture = new LanceManagedSourceFixture("versioned-" + UUID.randomUUID(), WAREHOUSE,
                    Map.of("native.storage.s3.endpoint", endpoint, "native.storage.s3.region", "us-east-1",
                            "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "false"),
                    (uri, ref) -> readVersion(minio, key(uri, ref.getRelativeObjectKey()), ref.getS3VersionId()));
            var binding = ObjectStoreExecutionBinding.newBuilder().setCatalog(fixture.catalog())
                    .setWarehouseUri(WAREHOUSE).setTenantId(LanceManagedSourceFixture.TENANT)
                    .setS3(S3ExecutionSettings.newBuilder().setEndpoint(endpoint).setRegion("us-east-1")
                            .setAccessKey(user).setSecretKey(password).setPathStyleAccess(true)).build();
            var sdk = new LanceNativeSdkFixture(fixture, directory, binding);
            var input = LancePgSdkTestInputs.stream(directory, "versioned", 7, 11);
            var allocation = sdk.allocate(input, URI_TABLE, "versioned",
                    LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE, 0, 0, LancePgSdkTestInputs.SCHEMA);
            byte[] fragment = sdk.write(input, allocation);
            var sidecar = LanceWriteFragment.parseFrom(fragment).getTransaction();
            String path = key(URI_TABLE, sidecar.getRelativeObjectKey());
            String original = sidecar.getS3VersionId();
            assertThat(versions(minio, path)).containsExactlyEntriesOf(Map.of(original, false));
            byte[] written = readVersion(minio, path, original);
            mc(minio, "cp", "--version-id", original, path, "/tmp/same-sidecar");
            mc(minio, "cp", "/tmp/same-sidecar", path);
            mc(minio, "rm", path);
            var remaining = versions(minio, path);
            assertThat(remaining.remove(original)).isFalse();
            assertThat(remaining).hasSize(2).containsValues(true, false);
            String replacement = remaining.entrySet().stream().filter(entry -> !entry.getValue())
                    .map(Map.Entry::getKey).findFirst().orElseThrow();

            var pages = sdk.prepare(allocation, List.of(fragment));
            var accepted = sdk.accept(allocation, pages);
            var sourceVersions = new HashMap<String, String>();
            for (var page : pages) {
                for (var object : page.getObjectPage().getObjectsList()) {
                    if (object.getPurpose() == org.pangrova.protocol.v2.SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_SOURCE) {
                        var initial = versions(minio, key(URI_TABLE, object.getRelativePath()));
                        assertThat(initial).hasSize(1).containsValue(false);
                        sourceVersions.put(object.getRelativePath(), initial.keySet().iterator().next());
                    }
                }
            }
            var request = fixture.cleanupRequest(allocation.executionId()).orElseThrow();
            assertThat(request.getObjectsList()).singleElement().satisfies(object -> {
                assertThat(object.getRelativePath()).isEqualTo(sidecar.getRelativeObjectKey());
                assertThat(object.getS3VersionId()).isEqualTo(original);
            });
            assertThat(request.hasExactReceiptSha256()).isTrue();
            assertThat(request.getExactRevisionsList()).singleElement().satisfies(receipt -> {
                assertThat(receipt.getRevision().getVersionId()).isEqualTo(original);
                assertThat(receipt.getWinnerSha256()).isEqualTo(sidecar.getSha256());
            });
            assertThatThrownBy(() -> sdk.nativeCleanupPage(request)).hasMessageContaining("shared filesystem");
            assertThat(versions(minio, path)).hasSize(3);
            var wrongVersion = List.of(new SourceObjectPage.ObjectReference(sidecar.getRelativeObjectKey(),
                    sidecar.getSizeBytes(), SourceObjectPurpose.WINNER_SIDECAR, replacement));
            var wrongReceipt = new SourceCleanupBatch(allocation.executionId(), request.getCommitFingerprint(),
                    request.getCleanupId(), URI_TABLE, wrongVersion, SourceObjectPage.digest(wrongVersion));
            assertThatThrownBy(() -> fixture.authority().completeCleanup(
                    fixture.reservation(allocation.executionId()), wrongReceipt))
                    .hasMessageContaining("differs from its original winner receipt");
            mc(minio, "legalhold", "set", "--version-id", original, path);
            assertThatThrownBy(() -> sdk.cleanupPage(request)).hasMessageContaining("reclaim");
            assertThat(versions(minio, path)).hasSize(3).containsEntry(original, false);
            assertThat(fixture.cleanupRequest(allocation.executionId()).orElseThrow().getCleanupId())
                    .isEqualTo(request.getCleanupId());
            mc(minio, "legalhold", "clear", "--version-id", original, path);
            var result = sdk.cleanupPage(request);
            assertThat(result.getSdkJoined()).isTrue();
            assertThat(result.getDeletedCount()).isEqualTo(1);
            var firstAbsence = SourceCleanupCodec.decodeAbsence(SourceCleanupCodec.decodeExact(request), result);
            assertThat(firstAbsence.observations()).singleElement().satisfies(evidence -> {
                assertThat(evidence.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
                assertThat(evidence.revision().versionId()).isEqualTo(original);
            });
            assertThat(versions(minio, path)).containsExactlyInAnyOrderEntriesOf(remaining);
            assertThat(readVersion(minio, path, replacement)).isEqualTo(written);
            // Simulate loss of the first clean-up reply before PostgreSQL acknowledges it.
            var retry = fixture.cleanupRequest(allocation.executionId()).orElseThrow();
            assertThat(retry.getCleanupId()).isEqualTo(request.getCleanupId());
            var retried = sdk.cleanupPage(retry);
            var retryAbsence = SourceCleanupCodec.decodeAbsence(SourceCleanupCodec.decodeExact(retry), retried);
            assertThat(retryAbsence.observations().get(0).observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            fixture.completeCleanup(allocation.executionId(), retried);
            requireDurableAbsence(fixture, retry.getCleanupId(), original, retryAbsence.sha256());
            assertThat(fixture.cleanupRequest(allocation.executionId())).isEmpty();
            assertThat(versions(minio, path)).containsExactlyInAnyOrderEntriesOf(remaining);
            try (var allocator = new RootAllocator()) {
                // Sidecar custody alone does not grant Native access to the published data files.
                assertThatThrownBy(() -> sdk.read(accepted, allocator))
                        .hasMessageContaining("original manifest receipt");
                // Reopen the original source bytes with the official SDK. PostgreSQL publishes its
                // own manifest location, so expose that verified file under the SDK checkout name.
                var checkout = Files.createDirectory(directory.resolve("published.lance"));
                assertThat(sourceVersions).containsKey(accepted.getManifestRelativePath());
                for (var source : sourceVersions.entrySet()) {
                    var object = key(URI_TABLE, source.getKey());
                    assertThat(versions(minio, object)).containsExactlyEntriesOf(Map.of(source.getValue(), false));
                    byte[] bytes = readVersion(minio, object, source.getValue());
                    var destination = checkout.resolve(source.getKey());
                    if (source.getKey().equals(accepted.getManifestRelativePath())) {
                        assertThat(bytes.length).isEqualTo(accepted.getSizeBytes());
                        assertThat(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(bytes))
                                .isEqualTo(accepted.getManifestSha256());
                        destination = checkout.resolve("_versions").resolve(accepted.getVersion() + ".manifest");
                    }
                    Files.createDirectories(destination.getParent());
                    Files.write(destination, bytes);
                }
                var options = new ReadOptions.Builder().setVersion(Math.toIntExact(accepted.getVersion())).build();
                try (var published = Dataset.open(allocator, checkout.toString(), options);
                        var scan = published.newScan(); var reader = scan.scanBatches()) {
                    assertThat(published.version()).isEqualTo(accepted.getVersion());
                    var values = new java.util.ArrayList<Object>();
                    while (reader.loadNextBatch()) {
                        var batch = reader.getVectorSchemaRoot();
                        for (int row = 0; row < batch.getRowCount(); row++) {
                            values.add(batch.getVector(0).getObject(row));
                        }
                    }
                    assertThat(values).containsExactly(7, 11);
                }
            }
        }
    }

    private static void requireDurableAbsence(LanceManagedSourceFixture fixture, String cleanupId,
            String originalVersion, String sha256) throws Exception {
        try (var connection = fixture.dataSource().getConnection(); var statement = connection.prepareStatement("""
                SELECT p.absence_sha256,m.version_id,m.observation FROM managed_source_complete_absence_proofs p
                JOIN managed_source_cleanup_absence_members m USING(cleanup_id) WHERE p.cleanup_id=?
                """)) {
            statement.setString(1, cleanupId);
            try (var result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getString(1)).isEqualTo(sha256);
                assertThat(result.getString(2)).isEqualTo(originalVersion);
                assertThat(result.getString(3)).isEqualTo("ALREADY_ABSENT");
                assertThat(result.next()).isFalse();
            }
        }
    }

    private static String key(String dataset, String relativePath) {
        return "store/" + dataset.substring("s3://".length()) + "/" + relativePath;
    }

    private byte[] readVersion(GenericContainer<?> minio, String path, String version) throws IOException {
        mc(minio, "cp", "--version-id", version, path, "/tmp/observed-version");
        var destination = directory.resolve("observation.pb");
        minio.copyFileFromContainer("/tmp/observed-version", destination.toString());
        return Files.readAllBytes(destination);
    }

    private static Map<String, Boolean> versions(GenericContainer<?> minio, String path) throws IOException {
        var versions = new HashMap<String, Boolean>();
        for (String line : mc(minio, "ls", "--versions", "--json", path).lines().toList()) {
            var row = org.pangrova.common.json.JsonMapperFactory.shared().readTree(line);
            assertThat(row.path("status").asText()).isEqualTo("success");
            String id = row.path("versionId").asText();
            assertThat(id).isNotBlank().isNotEqualTo("null");
            assertThat(versions.put(id, row.path("isDeleteMarker").asBoolean())).isNull();
        }
        return versions;
    }

    private static String mc(GenericContainer<?> minio, String... args) throws IOException {
        String[] command = new String[args.length + 1];
        command[0] = "mc";
        System.arraycopy(args, 0, command, 1, args.length);
        try {
            var result = minio.execInContainer(command);
            if (result.getExitCode() != 0) throw new IOException("MinIO client " + args[0] + " failed: " + result.getStderr());
            return result.getStdout();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("MinIO client interrupted", interrupted);
        }
    }
}
