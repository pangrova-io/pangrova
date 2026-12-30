package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.VerifiedRealtimeDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBase;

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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual independent role handoff with fixture evidence; no Worker admission or production event qualification. */
class TrustedRealtimeEventReleaseBootstrapTest {

    @Test
    void independentProviderInitializationAndPublicationReachOriginalOwner(@TempDir Path directory)
            throws Exception {
        var fixture = new EvidenceFixture(directory);
        var s3 = fixture.verify(TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION, StorageType.S3);
        var oss = fixture.verify(TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION, StorageType.OSS);
        var publication = fixture.verify(TrustedReleaseRole.REALTIME_EVENT_PUBLICATION, StorageType.S3);
        var release = new TrustedRealtimeEventRelease(Optional.of(s3), Optional.of(oss), Optional.of(publication));
        var roles = release.resolve(Optional.empty(), TrustedDatasetRelease.unavailable(), Optional.empty());
        assertThat(roles.initializer().orElseThrow().providerAcceptanceSha256()).containsExactlyInAnyOrderEntriesOf(
                Map.of(StorageType.S3, s3.acceptance().acceptanceSha256(),
                        StorageType.OSS, oss.acceptance().acceptanceSha256()));
        assertThat(roles.initializer().orElseThrow().nativeInventorySha256()).isEqualTo(
                s3.observedArtifacts().inventorySha256());
        assertThat(roles.publisher().orElseThrow().acceptanceEvidenceSha256()).isEqualTo(
                publication.acceptance().acceptanceSha256());
        assertThat(TrustedRealtimeEventRelease.unavailable()
                .resolve(Optional.empty(), TrustedDatasetRelease.unavailable(), Optional.empty()).present()).isFalse();

        try (var issuer = new SignedOidcIssuer();
             var authority = new MetaCoordinatorFixture(directory, 1, false)) {
            var config = new CoordinatorBootstrapConfig(
                    new CoordinatorBootstrapConfig.CoreConfig("event-owner", 0, 30_000,
                            CoordinatorDeploymentRole.QUERY, "127.0.0.1"),
                    new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false, false, true, false),
                    CoordinatorBootstrapConfig.QueryConfig.defaults(), CoordinatorBootstrapConfig.TransportConfig.defaults(),
                    CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(),
                    SignedOidcCoordinatorTestBase.oauth(issuer.uri(), "pangrova", java.util.UUID.randomUUID().toString()),
                    null);
            var control = authority.start(config).enrolledDatasetControl();
            roles.install(control);
            assertThatThrownBy(() -> control.installRealtimeEventPublication(
                    roles.observedCoordinatorSha256().orElseThrow(), roles.publisher().orElseThrow()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot be replaced");
            assertThat(roles.observedCoordinatorSha256()).contains(s3.observedArtifacts().coordinatorSha256());
        }
        var trusted = new TrustedCoordinatorRelease(Optional.empty(), TrustedDatasetRelease.unavailable(),
                Optional.empty(), release);
        var config = CoordinatorBootstrapConfig.withDefaults("trusted-event-fixture", 0);
        assertThat(PangrovaCoordinatorMain.configuredBootstrap(PangrovaConfiguration.fromYaml(Map.of()), config,
                Optional.empty(), Optional.empty(), trusted).isStarted()).isFalse();
    }

    @Test
    void packagedRolesRequireTheirOwnEvidenceAndRunningArtifacts(@TempDir Path root) throws Exception {
        var fixture = new EvidenceFixture(root);
        var empty = PangrovaCoordinatorMain.loadRelease(new String[0], fixture.coordinator);
        assertThat(empty.realtimeEvents().initializeS3()).isEmpty();
        assertThat(empty.realtimeEvents().publishS3()).isEmpty();
        assertThat(empty.retainedHistory()).isEmpty();
        assertThat(VerifiedRealtimeDeployment.workerHistory(new String[0], fixture.worker)).isEmpty();

        var args = fixture.deployment(Map.of(TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION, StorageType.S3,
                TrustedReleaseRole.REALTIME_EVENT_PUBLICATION, StorageType.S3,
                TrustedReleaseRole.REALTIME_HISTORY_READ, StorageType.S3));
        var verified = PangrovaCoordinatorMain.loadRelease(args, fixture.coordinator);
        var roles = verified.realtimeEvents().resolve(
                Optional.empty(), verified.datasets(), verified.retainedHistory());
        assertThat(roles.initializer()).isPresent();
        assertThat(roles.publisher()).isPresent();
        assertThat(verified.realtimeEvents().initializeOss()).isEmpty();
        var workerArgs = fixture.workerArgs(args);
        var history = VerifiedRealtimeDeployment.workerHistory(workerArgs, fixture.worker).orElseThrow();
        assertThat(history.acceptance()).isEqualTo(verified.retainedHistory().orElseThrow().acceptance());
        assertThatThrownBy(() -> VerifiedRealtimeDeployment.workerHistory(args, fixture.worker))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PangrovaCoordinatorMain.loadRelease(workerArgs, fixture.coordinator))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PangrovaCoordinatorMain.loadRelease(
                new String[]{args[0], args[1]}, fixture.coordinator))
                .isInstanceOf(IllegalArgumentException.class);
        Files.writeString(fixture.nativeArtifact, "replaced native");
        assertThatThrownBy(() -> PangrovaCoordinatorMain.loadRelease(args, fixture.coordinator))
                .isInstanceOf(java.security.GeneralSecurityException.class);
    }

    @Test
    void initializationDoesNotImplyPublicationOrHistory(@TempDir Path root) throws Exception {
        var fixture = new EvidenceFixture(root);
        var args = fixture.deployment(Map.of(TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION, StorageType.OSS));
        var release = PangrovaCoordinatorMain.loadRelease(args, fixture.coordinator);
        assertThat(release.realtimeEvents().initializeOss()).isPresent();
        assertThat(release.realtimeEvents().initializeS3()).isEmpty();
        assertThat(release.realtimeEvents().publishS3()).isEmpty();
        assertThatThrownBy(() -> VerifiedRealtimeDeployment.workerHistory(fixture.workerArgs(args), fixture.worker))
                .isInstanceOf(IllegalArgumentException.class);
        var wrong = fixture.deployment(Map.of(TrustedReleaseRole.REALTIME_EVENT_PUBLICATION, StorageType.OSS));
        assertThatThrownBy(() -> PangrovaCoordinatorMain.loadRelease(wrong, fixture.coordinator))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static final class EvidenceFixture {
        private final Path root;
        private final Path coordinator;
        private final Path worker;
        private final Path nativeArtifact;
        private final Path inventory;
        private final KeyPair keys;
        private final TrustedReleaseEvidence.Release release;
        private final TrustedReleaseEvidence.Artifacts identities;

        private EvidenceFixture(Path root) throws Exception {
            this.root = root;
            coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator");
            worker = Files.writeString(root.resolve("worker"), "fixture worker");
            nativeArtifact = Files.writeString(root.resolve("native"), "fixture native");
            inventory = Files.writeString(root.resolve("inventory"), "fixture registered inventory");
            identities = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                    digest(nativeArtifact), digest(inventory));
            release = new TrustedReleaseEvidence.Release("d".repeat(40), "candidate-fixture", "linux-x86_64",
                    "4", "1");
            keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        }

        private String[] workerArgs(String[] args) {
            return new String[]{args[0], args[1], args[2], args[3],
                "--realtime-coordinator-artifact", coordinator.toString()};
        }

        private String[] deployment(Map<TrustedReleaseRole, StorageType> roles) throws Exception {
            var proofs = new java.util.ArrayList<Map<String, Object>>();
            for (var entry : roles.entrySet()) {
                var accepted = verify(entry.getKey(), entry.getValue()).acceptance();
                var signer = Signature.getInstance("Ed25519");
                signer.initSign(keys.getPrivate());
                signer.update(accepted.canonicalPayload());
                proofs.add(Map.of("acceptance", accepted,
                        "signature", java.util.Base64.getEncoder().encodeToString(signer.sign()),
                        "report", root.resolve(entry.getKey().name() + "-" + entry.getValue().name()).toString()));
            }
            Path key = Files.write(root.resolve("test-key.der"), keys.getPublic().getEncoded());
            Path manifest = root.resolve("test-release.json");
            org.pangrova.common.json.JsonMapperFactory.shared().writeValue(manifest.toFile(), Map.of(
                    "version", 1, "release", release, "workerArtifact", worker.toString(),
                    "nativeLibrary", nativeArtifact.toString(), "registeredWorkerInventory", inventory.toString(),
                    "proofs", proofs));
            return new String[]{"--realtime-trust-key", key.toString(), "--realtime-release", manifest.toString()};
        }

        private TrustedReleaseEvidence.VerifiedRole verify(TrustedReleaseRole role, StorageType provider)
                throws Exception {
            String scope = role.name() + ":" + provider.name();
            Path report = Files.writeString(root.resolve(role.name() + "-" + provider.name()),
                    "fixture independent positive " + scope);
            var acceptance = new TrustedReleaseEvidence.Acceptance(role, release, identities, "fixture-" + scope,
                    digest(report), Set.of(provider.name()));
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(keys.getPrivate());
            signer.update(acceptance.canonicalPayload());
            return TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signer.sign(),
                    new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact,
                            inventory, report));
        }
    }

    private static String digest(Path fixture) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(fixture)));
    }
}
