package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Positive fixture for the independent proof objects and the actual immutable startup composition. */
class TrustedDatasetReleaseBootstrapTest {

    @Test
    void separatelyVerifiedDatasetRolesReachOriginalQueryOwner(@TempDir Path directory) throws Exception {
        var release = new TrustedReleaseEvidence.Release("b".repeat(40), "candidate-fixture",
                "linux-x86_64", "2", "1");
        var fixture = new EvidenceFixture(directory, release);
        var physical = fixture.verify(TrustedReleaseRole.DATASET_PHYSICAL_VECTOR, Set.of("ICEBERG:PAIMON"));
        var terminal = fixture.verify(TrustedReleaseRole.DATASET_TERMINAL_EXPORT, Set.of("ICEBERG:LANCE"));
        var compute = fixture.verify(TrustedReleaseRole.DATASET_COMPUTE_EXPORT, Set.of("LANCE:PAIMON"));
        var materialized = fixture.verify(TrustedReleaseRole.DATASET_PUBLIC_MATERIALIZED,
                Set.of("ICEBERG:LANCE:PAIMON"));
        var roles = new TrustedDatasetRelease(Optional.of(physical), Optional.of(terminal), Optional.of(compute),
                Optional.of(materialized));
        var policy = roles.policy(Optional.empty()).orElseThrow();
        assertThat(new CoordinatorQueryReleasePolicies(Optional.empty(), Optional.of(policy))
                .datasetPhysicalServing()).containsSame(policy);
        assertThat(TrustedDatasetRelease.unavailable().policy(Optional.empty())).isEmpty();
        var config = CoordinatorBootstrapConfig.withDefaults("trusted-dataset-fixture", 0);
        var configuration = PangrovaConfiguration.fromYaml(Map.of());
        var bootstrap = PangrovaCoordinatorMain.configuredBootstrap(configuration, config, Optional.empty(),
                Optional.empty(), Optional.empty(), roles);
        assertThat(bootstrap.isStarted()).isFalse();
        assertThat(bootstrap.retainedSelectedOssDataset()).isEmpty();
    }

    @Test
    void independentlyVerifiedHistoryRoleCarriesOnlyItsOwnOriginalReadBudget(@TempDir Path location)
            throws Exception {
        var release = new TrustedReleaseEvidence.Release("c".repeat(40), "history-fixture",
                "linux-x86_64", "2", "1");
        var fixture = new EvidenceFixture(location, release);
        var proof = fixture.verify(TrustedReleaseRole.REALTIME_HISTORY_READ, Set.of("S3"));
        var role = PangrovaCoordinatorMain.retainedHistoryPolicy(proof, 128L * 1024 * 1024);
        assertThat(role.acceptanceEvidenceSha256()).isEqualTo(proof.acceptance().acceptanceSha256());
        assertThat(role.nativeInventorySha256()).isEqualTo(proof.observedArtifacts().inventorySha256());
        assertThat(role.sourceReadBytesPerTask()).isEqualTo(128L * 1024 * 1024);
        assertThat(new CoordinatorQueryReleasePolicies(Optional.empty(), Optional.empty(), Optional.of(role))
                .retainedRealtimeHistory()).containsSame(role);
        assertThat(CoordinatorQueryReleasePolicies.unavailable().retainedRealtimeHistory()).isEmpty();
    }

    private static final class EvidenceFixture {
        private final Path directory;
        private final TrustedReleaseEvidence.Release release;
        private final Path coordinator;
        private final Path worker;
        private final Path nativeArtifact;
        private final Path inventory;
        private final KeyPair keys;
        private final TrustedReleaseEvidence.Artifacts identities;

        private EvidenceFixture(Path directory, TrustedReleaseEvidence.Release release) throws Exception {
            this.directory = directory;
            this.release = release;
            coordinator = Files.writeString(directory.resolve("coordinator"), "fixture coordinator role");
            worker = Files.writeString(directory.resolve("worker"), "fixture worker role");
            nativeArtifact = Files.writeString(directory.resolve("native"), "fixture native bytes");
            inventory = Files.writeString(directory.resolve("inventory"), "fixture registered inventory");
            identities = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                    digest(nativeArtifact), digest(inventory));
            keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        }

        private TrustedReleaseEvidence.VerifiedRole verify(TrustedReleaseRole role, Set<String> cohorts)
                throws Exception {
            Path report = Files.writeString(directory.resolve(role.name()), "fixture positive " + role);
            var accepted = new TrustedReleaseEvidence.Acceptance(role, release, identities, "fixture-" + role.name(),
                    digest(report), cohorts);
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(keys.getPrivate());
            signer.update(accepted.canonicalPayload());
            return TrustedReleaseEvidence.verify(keys.getPublic(), accepted, signer.sign(),
                    new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact,
                            inventory, report));
        }
    }

    private static String digest(Path fixture) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(fixture)));
    }
}
