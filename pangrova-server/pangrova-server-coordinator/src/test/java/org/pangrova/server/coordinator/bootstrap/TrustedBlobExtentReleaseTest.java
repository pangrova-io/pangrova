package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.MemoryPressure;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.coordinator.metadata.LanceBlobExtentQualification;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.v2.CapabilityDescriptor;
import org.pangrova.protocol.v2.CapabilityKind;
import org.pangrova.protocol.v2.CapabilityLimits;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.ExecutionPlacement;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test-only genuine signature/packaged artifacts and registered inventory, never a deployed Native qualification. */
class TrustedBlobExtentReleaseTest {
    @Test
    void signedExtentSelectsOnlyExactSourceAndDistinctReadyWorkerInventory(@TempDir Path root) throws Exception {
        var source = source("tenant-a", "s3://bucket/table");
        var original = TestWorkerInfoBuilder.canonicalInventory();
        var candidate = original.toBuilder().setProtocol(CanonicalProtocolIdentity.current());
        var overlay = BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef();
        if (original.getCapabilitiesList().stream().noneMatch(descriptor ->
                CapabilityIdentities.matches(descriptor.getRef(), overlay))) {
            candidate.addCapabilities(CapabilityDescriptor.newBuilder()
                    .setRef(overlay.toBuilder().setImplementationBuildId("native-test"))
                    .setKind(CapabilityKind.CAPABILITY_KIND_MATERIALIZER)
                    .setPlacement(ExecutionPlacement.EXECUTION_PLACEMENT_NATIVE)
                    .addExecutionModes(ExecutionMode.EXECUTION_MODE_BATCH).setRequiredPrivilege("SELECT")
                    .setLimits(CapabilityLimits.newBuilder().setMaxInputBytes(1024 * 1024)
                            .setMaxOutputBytes(1024 * 1024))
                    .addSupportedArtifactFormats(BuiltInCapabilityCatalog.generatedValuesArtifactFormat().toBuilder()
                            .setWriterBuildId("native-test")));
        }
        var inventory = candidate.setImmutableArtifactCacheCapacityBytes(1024 * 1024).build();
        var deployment = fixture(root, source, inventory);
        var qualification = deployment.current();
        var verifiedWorker = org.pangrova.server.bootstrap.VerifiedRoleDeployment.verifiedBlobExtent(
                deployment.key(), deployment.release(), deployment.coordinator(),
                java.util.Optional.of(root.resolve("worker")));
        assertThat(verifiedWorker.acceptance().cohorts()).containsExactly(
                LanceBlobExtentQualification.cohort(source));
        assertThat(verifiedWorker.observedArtifacts().inventorySha256()).isEqualTo(qualification.inventorySha256());
        var otherWorker = Files.writeString(root.resolve("other-worker"), "fixture worker artifact");
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedRoleDeployment.verifiedBlobExtent(
                deployment.key(), deployment.release(), deployment.coordinator(), java.util.Optional.of(otherWorker)))
                .isInstanceOf(java.security.GeneralSecurityException.class);
        assertThat(qualification.retirementEnabled()).isFalse();
        var option = "--lance-blob-extent-retire-homogeneous-writers";
        var enabled = CoordinatorBlobExtentDeployment.load(new String[]{
                "--lance-blob-extent-trust-key", deployment.key().toString(),
                "--lance-blob-extent-release", deployment.release().toString(), option, "true"},
                deployment.coordinator()).orElseThrow().current();
        assertThat(enabled.retirementEnabled()).isTrue();
        assertThat(enabled.matches(source)).isTrue();
        for (var invalid : List.of(new String[]{option, "true"}, new String[]{option, "false"},
                new String[]{option}, new String[]{option + "=true"},
                new String[]{option, "true", option, "true"})) {
            assertThatThrownBy(() -> CoordinatorBlobExtentDeployment.load(invalid, deployment.coordinator()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(qualification.matches(source)).isTrue();
        assertThat(qualification.matches(source("tenant-b", "s3://bucket/table"))).isFalse();
        assertThat(qualification.matches(source("tenant-a", "oss://bucket/table"))).isFalse();
        var first = worker("producer", 8080, inventory);
        var second = worker("observer", 8081, inventory);
        assertThat(qualification.eligible(List.of(first, second))).containsExactly(first, second);
        assertThatThrownBy(() -> qualification.eligible(List.of(first, first))).isInstanceOf(RuntimeException.class);
        var changed = worker("foreign-inventory", 8082,
                inventory.toBuilder().setImmutableArtifactCacheCapacityBytes(2 * 1024 * 1024).build());
        assertThatThrownBy(() -> qualification.eligible(List.of(first, changed))).isInstanceOf(RuntimeException.class);
        assertThat(CoordinatorBlobExtentDeployment.load(new String[0], deployment.coordinator())).isEmpty();
        assertThatThrownBy(() -> CoordinatorBlobExtentDeployment.load(
                new String[]{"--lance-blob-extent-release", deployment.release().toString()}, deployment.coordinator()))
                .isInstanceOf(IllegalArgumentException.class);
        Files.writeString(root.resolve("report"), "changed original independent evidence");
        assertThatThrownBy(deployment::current).hasMessageContaining("No current independently qualified");
    }

    @Test
    void unrelatedRoleOrLegacyCohortCannotSelectAnExtent() {
        var release = new TrustedReleaseEvidence.Release("e".repeat(40), "fixture", "linux-x86_64", "49", "1");
        var digest = "a".repeat(64);
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest, digest, digest, digest);
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK,
                release, artifacts, "fixture", digest, Set.of("LANCE:S3:RETAINED_BLOB_V1")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK,
                release, artifacts, "fixture", digest, Set.of(
                        LanceBlobExtentQualification.cohort(source("tenant-a", "s3://bucket/table")),
                        LanceBlobExtentQualification.cohort(source("tenant-b", "s3://bucket/table")))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ, release, artifacts, "fixture", digest,
                Set.of(LanceBlobExtentQualification.cohort(source("tenant-a", "s3://bucket/table")))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static CoordinatorBlobExtentDeployment fixture(Path root, AcceptedSourceSnapshot source,
            CapabilityInventory inventory) throws Exception {
        var release = new TrustedReleaseEvidence.Release("e".repeat(40), "fixture", "linux-x86_64", "49", "1");
        Path coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator artifact");
        Path worker = Files.writeString(root.resolve("worker"), "fixture worker artifact");
        Path nativeArtifact = Files.writeString(root.resolve("native"), "fixture ABI49 native artifact");
        Path inventoryFile = Files.write(root.resolve("inventory"), inventory.toByteArray());
        Path report = Files.writeString(root.resolve("report"), "test-only independent exact source acceptance");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeArtifact), digest(inventoryFile));
        var acceptance = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.LANCE_BLOB_EXTENT_PACK,
                release, artifacts, "fixture-extent", digest(report),
                Set.of(LanceBlobExtentQualification.cohort(source)));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        Path key = Files.write(root.resolve("key"), keys.getPublic().getEncoded());
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(acceptance.canonicalPayload());
        Path manifest = root.resolve("release.json");
        JsonMapperFactory.create().writeValue(manifest.toFile(), Map.of("version", 1, "release", release,
                "workerArtifact", worker.toString(), "nativeLibrary", nativeArtifact.toString(),
                "registeredWorkerInventory", inventoryFile.toString(), "proofs", List.of(Map.of(
                        "acceptance", acceptance, "signature", Base64.getEncoder().encodeToString(signer.sign()),
                        "report", report.toString()))));
        return CoordinatorBlobExtentDeployment.load(new String[]{"--lance-blob-extent-trust-key", key.toString(),
                "--lance-blob-extent-release", manifest.toString()}, coordinator).orElseThrow();
    }

    private static String digest(Path path) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }

    private static AcceptedSourceSnapshot source(String tenant, String uri) {
        String id = "a".repeat(64);
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lance", "catalog-incarnation", 1),
                tenant, "table-id", 1, uri, 1, "_pangrova/prepared/" + id + ".manifest", new byte[32],
                new byte[32], 10, "V2", id, 1, "b".repeat(64));
    }

    private static WorkerInfo worker(String id, int port, CapabilityInventory inventory) {
        return new WorkerInfo(id, "worker.example.test", port, port + 100, 0,
                HealthState.ACTIVE, MemoryPressure.NONE, 0.0, 0, 1024L * 1024 * 1024, Instant.now(), 1.0,
                null, 2, null, List.of(), null, inventory, port + 200,
                TestWorkerInfoBuilder.executionIdentity(id),
                new org.pangrova.coordination.api.membership.WorkerShuffleDeployment("NATIVE", null));
    }
}
