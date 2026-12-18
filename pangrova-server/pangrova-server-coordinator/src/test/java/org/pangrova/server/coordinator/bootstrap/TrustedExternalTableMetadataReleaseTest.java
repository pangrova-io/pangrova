package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrustedExternalTableMetadataReleaseTest {
    @TempDir Path directory;

    @Test
    void resolvesIndependentExactPluginRolesAndKeepsOrdinaryMetadataUnavailable() throws Exception {
        var coordinator = file("coordinator");
        var worker = file("worker");
        var nativeArtifact = file("native");
        var inventory = file("inventory");
        var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "v-test", "linux-x86_64", "101", "1");
        var iceberg = acceptance(key, release, coordinator, worker, nativeArtifact, inventory,
                TrustedReleaseRole.ICEBERG_EXTERNAL_METADATA, "ICEBERG_S3");
        var paimon = acceptance(key, release, coordinator, worker, nativeArtifact, inventory,
                TrustedReleaseRole.PAIMON_EXTERNAL_METADATA, "PAIMON_S3");
        var icebergOss = acceptance(key, release, coordinator, worker, nativeArtifact, inventory,
                TrustedReleaseRole.ICEBERG_OSS_EXTERNAL_METADATA, "ICEBERG_OSS");
        var paimonOss = acceptance(key, release, coordinator, worker, nativeArtifact, inventory,
                TrustedReleaseRole.PAIMON_OSS_EXTERNAL_METADATA, "PAIMON_OSS");
        var icebergS3Key = new ExternalTableMetadataControl.Cohort("iceberg", StorageType.S3);
        var paimonS3Key = new ExternalTableMetadataControl.Cohort("paimon", StorageType.S3);
        var icebergOssKey = new ExternalTableMetadataControl.Cohort("iceberg", StorageType.OSS);
        var paimonOssKey = new ExternalTableMetadataControl.Cohort("paimon", StorageType.OSS);
        var s3Only = new TrustedExternalTableMetadataRelease(
                Optional.of(new TrustedExternalTableMetadataRelease.Enrollment(iceberg, 8_192)),
                Optional.of(new TrustedExternalTableMetadataRelease.Enrollment(paimon, 4_096)));
        assertThat(s3Only.resolve(Stream.empty()).formats()).containsOnlyKeys(icebergS3Key, paimonS3Key);
        var roles = new TrustedExternalTableMetadataRelease(
                Optional.of(new TrustedExternalTableMetadataRelease.Enrollment(iceberg, 8_192)),
                Optional.of(new TrustedExternalTableMetadataRelease.Enrollment(paimon, 4_096)),
                Optional.of(new TrustedExternalTableMetadataRelease.Enrollment(icebergOss, 2_048)),
                Optional.of(new TrustedExternalTableMetadataRelease.Enrollment(paimonOss, 1_024)))
                .resolve(Stream.empty());
        assertThat(roles.present()).isTrue();
        assertThat(roles.formats()).containsOnlyKeys(icebergS3Key, paimonS3Key, icebergOssKey, paimonOssKey);
        assertThat(roles.formats().get(icebergS3Key).totalObservationBytes()).isEqualTo(8_192);
        assertThat(roles.formats().get(paimonS3Key).totalObservationBytes()).isEqualTo(4_096);
        assertThat(roles.formats().get(icebergS3Key).serviceArtifactSha256())
                .isEqualTo(Sha256Digests.sha256Hex("ICEBERG_S3-provider"));
        assertThat(roles.formats().get(paimonS3Key).loaderClosureSha256())
                .isEqualTo(Sha256Digests.sha256Hex("PAIMON_S3-closure"));
        assertThat(roles.formats().get(icebergOssKey).serviceArtifactSha256())
                .isEqualTo(Sha256Digests.sha256Hex("ICEBERG_OSS-provider"));
        assertThat(roles.formats().get(paimonOssKey).loaderClosureSha256())
                .isEqualTo(Sha256Digests.sha256Hex("PAIMON_OSS-closure"));
        assertThat(TrustedExternalTableMetadataRelease.unavailable().resolve(Stream.empty()).present()).isFalse();
    }

    @Test
    void packagedLoadUsesTheOriginalSignatureAndOnlyTheExplicitMetadataRoles() throws Exception {
        var coordinator = file("coordinator");
        var worker = file("worker");
        var nativeArtifact = file("native");
        var inventory = file("inventory");
        var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var keyFile = Files.write(directory.resolve("trusted"), key.getPublic().getEncoded());
        var budget = Files.writeString(directory.resolve("budget"), "8192");
        var manifest = directory.resolve("deployment.json");
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "v-test", "linux-x86_64", "101", "1");
        var role = TrustedReleaseRole.ICEBERG_OSS_EXTERNAL_METADATA;
        var verified = acceptance(key, release, coordinator, worker, nativeArtifact, inventory, role, "ICEBERG_OSS");
        var report = directory.resolve("ICEBERG_OSS.manifest");
        String[] args = {"--external-metadata-trust-key", keyFile.toString(), "--external-metadata-release",
                manifest.toString(), "--external-metadata-observation-budget", budget.toString()};
        writeDeployment(manifest, key, verified.acceptance(), worker, nativeArtifact, inventory, report);
        assertThat(TrustedExternalTableMetadataRelease.load(new String[0], coordinator).resolve(Stream.empty())
                .present()).isFalse();
        assertThat(PangrovaCoordinatorMain.loadRelease(args, coordinator).externalMetadata().resolve(Stream.empty())
                .formats()).containsOnlyKeys(new ExternalTableMetadataControl.Cohort("iceberg", StorageType.OSS));
        assertThatThrownBy(() -> TrustedExternalTableMetadataRelease.load(
                new String[] {args[0], args[1]}, coordinator)).isInstanceOf(IllegalArgumentException.class);

        var other = new TrustedReleaseEvidence.Acceptance(TrustedReleaseRole.REALTIME_HISTORY_READ, release,
                verified.observedArtifacts(), "wrong-role", digest(report), Set.of("ICEBERG_OSS"));
        writeDeployment(manifest, key, other, worker, nativeArtifact, inventory, report);
        assertThatThrownBy(() -> TrustedExternalTableMetadataRelease.load(args, coordinator))
                .hasMessage("Unexpected or repeated deployment role");
    }

    private static void writeDeployment(Path manifest, KeyPair key, TrustedReleaseEvidence.Acceptance acceptance,
            Path worker, Path nativeArtifact, Path inventory, Path report) throws Exception {
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(key.getPrivate());
        signer.update(acceptance.canonicalPayload());
        var proof = Map.of("acceptance", acceptance, "signature", Base64.getEncoder().encodeToString(signer.sign()),
                "report", report.toString());
        var deployment = Map.of("version", 1, "release", acceptance.release(), "workerArtifact", worker.toString(),
                "nativeLibrary", nativeArtifact.toString(), "registeredWorkerInventory", inventory.toString(),
                "proofs", List.of(proof));
        JsonMapperFactory.shared().writeValue(manifest.toFile(), deployment);
    }

    private TrustedReleaseEvidence.VerifiedRole acceptance(KeyPair key, TrustedReleaseEvidence.Release release,
            Path coordinator, Path worker, Path nativeArtifact, Path inventory,
            TrustedReleaseRole role, String cohort) throws Exception {
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeArtifact), digest(inventory));
        var report = directory.resolve(cohort + ".manifest");
        Files.writeString(report, """
                pangrova-external-metadata-artifact-acceptance-v1
                cohort=%s
                plugin_artifact_sha256=%s
                plugin_closure_sha256=%s
                qualification_evidence_sha256=%s
                """.formatted(cohort, Sha256Digests.sha256Hex(cohort + "-provider"),
                Sha256Digests.sha256Hex(cohort + "-closure"), Sha256Digests.sha256Hex(cohort + "-real-suite")));
        var accepted = new TrustedReleaseEvidence.Acceptance(role, release, artifacts,
                "normal-external-metadata-fixture", digest(report), Set.of(cohort));
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(key.getPrivate());
        signer.update(accepted.canonicalPayload());
        return TrustedReleaseEvidence.verify(key.getPublic(), accepted, signer.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact, inventory, report));
    }

    private Path file(String name) throws Exception {
        return Files.writeString(directory.resolve(name), "normal-fixture-" + name);
    }

    private static String digest(Path path) throws Exception {
        return Sha256Digests.sha256Hex(Files.readAllBytes(path));
    }
}
