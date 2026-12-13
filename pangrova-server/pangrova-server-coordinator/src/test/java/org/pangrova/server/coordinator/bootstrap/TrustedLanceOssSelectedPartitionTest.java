package org.pangrova.server.coordinator.bootstrap;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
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

class TrustedLanceOssSelectedPartitionTest {
    @Test
    void signedSelectedPartitionRoleBindsOriginalWorkerAndStorageRoute(@TempDir Path root) throws Exception {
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
        Path report = Files.writeString(root.resolve("observed"), "fixture-only read observation");
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "selected-fixture",
                "linux-x86_64", "2", "1");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(workerBinary),
                digest(nativeArtifact), digest(observedInventory));
        var cohort = LanceOssSelectedReadQualification.cohort(source, catalog, worker);
        var acceptance = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ,
                release, artifacts, "fixture-selected", digest(report), Set.of(cohort));
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(acceptance.canonicalPayload());
        var observation = new TrustedReleaseEvidence.Observation(release, coordinator, workerBinary,
                nativeArtifact, observedInventory, report);
        var verified = TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signer.sign(), observation);
        var datasetRelease = new TrustedDatasetRelease(Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.of(verified));
        var role = datasetRelease.selectedOssPolicy(Stream.empty()).orElseThrow();
        assertThat(datasetRelease.policy(Optional.empty())).isEmpty();
        assertThat(TrustedDatasetRelease.unavailable().selectedOssPolicy(Stream.empty())).isEmpty();
        assertThat(CoordinatorQueryReleasePolicies.unavailable().selectedOssPartition()).isEmpty();
        var trusted = new TrustedCoordinatorRelease(Optional.empty(), datasetRelease, Optional.empty(),
                TrustedRealtimeEventRelease.unavailable());
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(
                PangrovaConfiguration.fromYaml(Map.of()), CoordinatorBootstrapConfig.withDefaults("selected-oss", 0),
                Optional.empty(), Optional.empty(), trusted))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("authenticated durable query owner");
        assertThat(role.supports(source, catalog, worker, inventory)).isTrue();
        assertThat(role.supports(source, catalog, replacement, inventory)).isFalse();
        assertThat(role.supports(source, catalog, worker, CapabilityInventory.getDefaultInstance())).isFalse();
        assertThat(role.supports(snapshot("tenant-b", source.datasetUri()), catalog, worker, inventory)).isFalse();
        var other = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.OSS_RETAINED_BLOB_READ,
                release, artifacts, "fixture-blob", digest(report), Set.of("LANCE:OSS"));
        signer.initSign(keys.getPrivate());
        signer.update(other.canonicalPayload());
        var blob = TrustedReleaseEvidence.verify(keys.getPublic(), other, signer.sign(), observation);
        assertThat(datasetRelease.selectedOssPolicy(Stream.of(blob))).contains(role);
        var incompatibleRole = new TrustedDatasetRelease(Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.of(blob));
        assertThatThrownBy(() -> incompatibleRole.selectedOssPolicy(Stream.empty()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("independent Lance OSS selected");
        var differentRelease = new TrustedReleaseEvidence.Release("b".repeat(40), "old-fixture",
                "linux-x86_64", "2", "1");
        var staleAcceptance = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.OSS_RETAINED_BLOB_READ,
                differentRelease, artifacts, "old-blob", digest(report), Set.of("LANCE:OSS"));
        signer.initSign(keys.getPrivate());
        signer.update(staleAcceptance.canonicalPayload());
        var stale = TrustedReleaseEvidence.verify(keys.getPublic(), staleAcceptance, signer.sign(),
                new TrustedReleaseEvidence.Observation(differentRelease, coordinator, workerBinary,
                        nativeArtifact, observedInventory, report));
        assertThatThrownBy(() -> datasetRelease.selectedOssPolicy(Stream.of(stale)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("one independently observed");
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ, release, artifacts,
                "fixture-selected", digest(report), Set.of("LANCE:OSS")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("selected read cohorts");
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
