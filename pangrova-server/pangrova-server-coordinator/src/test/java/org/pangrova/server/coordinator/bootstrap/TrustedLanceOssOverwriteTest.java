package org.pangrova.server.coordinator.bootstrap;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.LanceOssOverwriteQualification;
import org.pangrova.protocol.catalog.LanceOssStableMutationQualification;
import org.pangrova.protocol.catalog.LanceOssSelectedReadQualification;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import com.google.protobuf.ByteString;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrustedLanceOssOverwriteTest {
    @Test
    void signedOverwriteRoleBindsOriginalWorkerAndStorageRoute(@TempDir Path root) throws Exception {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("catalog-a").setCatalogRevision(2).setConnectorProvider("lance")
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var worker = new WorkerExecutionIdentity("11111111-1111-4111-8111-111111111111",
                "22222222-2222-4222-8222-222222222222");
        var replacement = new WorkerExecutionIdentity(worker.admissionDomainId(),
                "33333333-3333-4333-8333-333333333333");
        var source = snapshot("tenant-a", "oss://lake-store/warehouse/table");
        var inventory = CapabilityInventory.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).build();
        Path coordinator = Files.writeString(root.resolve("coordinator"), "fixture-coordinator");
        Path workerBinary = Files.writeString(root.resolve("worker"), "fixture-worker");
        Path nativeArtifact = Files.writeString(root.resolve("native"), "fixture-native");
        Path observedInventory = Files.write(root.resolve("inventory"), inventory.toByteArray());
        Path report = Files.writeString(root.resolve("observed"), "fixture-only overwrite observation");
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "overwrite-fixture",
                "linux-x86_64", "2", "1");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(workerBinary),
                digest(nativeArtifact), digest(observedInventory));
        var cohort = LanceOssOverwriteQualification.cohort(source, catalog, "writer", worker);
        var acceptance = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.LANCE_OSS_ORDINARY_OVERWRITE,
                release, artifacts, "fixture-overwrite", digest(report), Set.of(cohort));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(acceptance.canonicalPayload());
        var observation = new TrustedReleaseEvidence.Observation(release, coordinator, workerBinary,
                nativeArtifact, observedInventory, report);
        var verified = TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signer.sign(), observation);
        var role = new LanceOssOverwriteQualification(verified.acceptance().cohorts(),
                verified.observedArtifacts().inventorySha256());
        assertThat(role.supports(source, catalog, "writer", worker, inventory)).isTrue();
        assertThat(role.supports(source, catalog, "other-worker", worker, inventory)).isFalse();
        assertThat(role.supports(source, catalog, "writer", replacement, inventory)).isFalse();
        assertThat(role.supports(source, catalog, "writer", worker,
                CapabilityInventory.getDefaultInstance())).isFalse();
        assertThat(role.supports(snapshot("tenant-b", source.datasetUri()), catalog, "writer", worker,
                inventory)).isFalse();
        assertThat(role.supports(snapshot("tenant-a", "oss://lake-store/warehouse/other"), catalog, "writer", worker,
                inventory)).isFalse();
        var read = LanceOssSelectedReadQualification.cohort(source, catalog, worker);
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.LANCE_OSS_ORDINARY_OVERWRITE, release, artifacts,
                "fixture-overwrite", digest(report), Set.of(read)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("overwrite cohorts");

        var update = org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE;
        var merge = org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_MERGE;
        var mutation = LanceOssStableMutationQualification.cohort(source, catalog, update, "writer", worker);
        var receipt = Files.writeString(root.resolve("mutation"), "fixture-only update observation");
        var evidence = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.LANCE_OSS_STABLE_ROW_MUTATION,
                release, artifacts, "fixture-update", digest(receipt), Set.of(mutation));
        signer.initSign(keys.getPrivate());
        signer.update(evidence.canonicalPayload());
        var signed = TrustedReleaseEvidence.verify(keys.getPublic(), evidence, signer.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, workerBinary,
                        nativeArtifact, observedInventory, receipt));
        var writer = new LanceOssStableMutationQualification(signed.acceptance().cohorts(),
                signed.observedArtifacts().inventorySha256());
        assertThat(writer.supports(source, catalog, update, "writer", worker, inventory)).isTrue();
        assertThat(writer.supports(source, catalog, merge, "writer", worker, inventory)).isFalse();
        assertThat(writer.supports(source, catalog, update, "writer", replacement, inventory)).isFalse();
        assertThat(writer.supports(snapshot("tenant-b", source.datasetUri()), catalog, update, "writer", worker,
                inventory)).isFalse();
        assertThat(writer.supportsDeletion(source, catalog, "writer", worker, inventory)).isFalse();
        var delete = LanceOssStableMutationQualification.deleteCohort(source, catalog, "writer", worker);
        var selection = new LanceOssStableMutationQualification(Set.of(delete), writer.nativeInventorySha256());
        assertThat(selection.supportsDeletion(source, catalog, "writer", worker, inventory)).isTrue();
        assertThat(selection.supportsTarget(source, catalog, "writer", worker, inventory)).isFalse();
        assertThat(selection.supportsDeletion(source, catalog, "writer", replacement, inventory)).isFalse();
        assertThat(selection.supportsDeletion(source, catalog, "observer", worker, inventory)).isFalse();
        assertThat(selection.supportsDeletion(snapshot("tenant-b", source.datasetUri()), catalog, "writer", worker,
                inventory)).isFalse();
        assertThat(selection.supportsDeletion(snapshot("tenant-a", "oss://lake-store/warehouse/other"),
                catalog, "writer", worker, inventory)).isFalse();
        for (String other : Set.of(read, cohort)) {
            assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(
                    TrustedReleaseRole.LANCE_OSS_STABLE_ROW_MUTATION, release, artifacts,
                    "fixture-update", digest(receipt), Set.of(other))).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.LANCE_OSS_ORDINARY_OVERWRITE, release, artifacts,
                "fixture-overwrite", digest(report), Set.of(mutation))).isInstanceOf(IllegalArgumentException.class);
    }

    private static AcceptedSourceSnapshot snapshot(String tenant, String uri) {
        String membership = "f".repeat(64);
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "catalog-a", 2), tenant, "table",
                1, uri, 3, "_pangrova/prepared/" + membership + ".manifest", new byte[32], new byte[32],
                4, "V2", membership, 2, "7".repeat(64));
    }

    private static String digest(Path file) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(file));
    }
}
