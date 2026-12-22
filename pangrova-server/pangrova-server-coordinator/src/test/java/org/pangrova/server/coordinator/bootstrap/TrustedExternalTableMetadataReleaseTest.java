package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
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
import java.util.UUID;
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

    @Test
    void selectsOnlyProtectedImmutableInventoryNamedByAnActualSignature() throws Exception {
        var coordinator = file("inventory-coordinator");
        var worker = file("inventory-worker");
        var nativeArtifact = file("inventory-native");
        var inventory = file("inventory-cohort");
        var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "v-test", "linux-x86_64", "101", "1");
        var role = TrustedReleaseRole.ICEBERG_OSS_EXTERNAL_METADATA;
        String cohort = "ICEBERG_OSS";
        var metadata = acceptance(key, release, coordinator, worker, nativeArtifact, inventory, role, cohort);
        assertThat(ExternalIcebergInventoryFiles.read(directory.resolve("absent"), metadata)).isEmpty();

        byte[] document = "observed-original-immutable-inventory".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        String documentSha = Sha256Digests.sha256Hex(document);
        var report = directory.resolve("verified-inventory.manifest");
        Files.writeString(report, """
                pangrova-external-iceberg-read-closure-acceptance-v1
                cohort=%s
                plugin_artifact_sha256=%s
                plugin_closure_sha256=%s
                qualification_evidence_sha256=%s
                immutable_inventory_sha256=%s
                """.formatted(cohort, "a".repeat(64), "b".repeat(64), "c".repeat(64), documentSha));
        var accepted = new TrustedReleaseEvidence.Acceptance(role, release, metadata.observedArtifacts(),
                "independent-inventory", digest(report), Set.of(cohort));
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(key.getPrivate());
        signer.update(accepted.canonicalPayload());
        var verified = TrustedReleaseEvidence.verify(key.getPublic(), accepted, signer.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact, inventory, report));
        var root = Files.createDirectory(directory.resolve("inventory-directory"));
        var selected = Files.write(root.resolve(documentSha + ".json"), document);
        assertThat(ExternalIcebergInventoryFiles.read(root, verified).orElseThrow()).containsExactly(document);
        var keyFile = Files.write(directory.resolve("inventory-key"), key.getPublic().getEncoded());
        var manifest = directory.resolve("inventory-release.json");
        var budget = Files.writeString(directory.resolve("inventory-budget"), "8192");
        writeDeployment(manifest, key, accepted, worker, nativeArtifact, inventory, report);
        String[] incomplete = {"--external-metadata-trust-key", keyFile.toString(), "--external-metadata-release",
                manifest.toString(), "--external-metadata-observation-budget", budget.toString()};
        assertThatThrownBy(() -> PangrovaCoordinatorMain.loadRelease(incomplete, coordinator))
                .hasMessage("External Iceberg read inventory requires its signed protected deployment directory");
        String[] installed = java.util.Arrays.copyOf(incomplete, incomplete.length + 2);
        installed[incomplete.length] = "--external-iceberg-inventory-directory";
        installed[incomplete.length + 1] = root.toString();
        var qualification = PangrovaCoordinatorMain.loadRelease(installed, coordinator).externalMetadata()
                .resolve(Stream.empty()).formats().get(new ExternalTableMetadataControl.Cohort("iceberg",
                        StorageType.OSS));
        assertThat(qualification.inventory().orElseThrow().sha256()).isEqualTo(documentSha);
        assertThat(qualification.inventory().orElseThrow().bytes()).containsExactly(document);
        var original = planningSnapshot("d".repeat(64), "e".repeat(64));
        String artifact = planningArtifact(qualification.serviceArtifactSha256(), qualification.loaderClosureSha256());
        var planningReport = file("independent-planning-report");
        var planningManifest = directory.resolve("planning-release.json");
        var signedBudget = new TrustedExternalIcebergReadPlanning.Budget(1024, 3072, 2048);
        long readBudget = signedBudget.planningBytes();
        var planningAcceptance = new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.ICEBERG_V161_OSS_READ_PLANNING, release, metadata.observedArtifacts(),
                "v161-planning-fixture", digest(planningReport),
                Set.of(TrustedExternalIcebergReadPlanning.cohort(original, artifact, signedBudget)));
        writeDeployment(planningManifest, key, planningAcceptance, worker, nativeArtifact, inventory, planningReport);
        String[] withPlanning = java.util.Arrays.copyOf(installed, installed.length + 2);
        withPlanning[installed.length] = "--external-iceberg-planning-release";
        withPlanning[installed.length + 1] = planningManifest.toString();
        var planning = PangrovaCoordinatorMain.loadRelease(withPlanning, coordinator).externalMetadata()
                .resolve(Stream.empty()).readPlanning().orElseThrow();
        assertThat(planning.resolve(original, artifact)).isEqualTo(signedBudget);
        planning.require(original, artifact, readBudget);
        assertThatThrownBy(() -> new TrustedExternalIcebergReadPlanning.Budget(1, Long.MAX_VALUE, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrustedExternalIcebergReadPlanning.Budget(1, 2, 3))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.ICEBERG_V161_OSS_READ_PLANNING, release, metadata.observedArtifacts(),
                "old-planning-fixture", digest(planningReport),
                Set.of("ICEBERG112:V161_OSS_PLAN_V1:" + "0".repeat(64))))
                .isInstanceOf(IllegalArgumentException.class);
        var extraBudget = new TrustedExternalIcebergReadPlanning.Budget(1025, 3071, 2048);
        var ambiguous = new TrustedReleaseEvidence.Acceptance(
                TrustedReleaseRole.ICEBERG_V161_OSS_READ_PLANNING, release, metadata.observedArtifacts(),
                "v161-ambiguous-fixture", digest(planningReport), Set.of(
                        TrustedExternalIcebergReadPlanning.cohort(original, artifact, signedBudget),
                        TrustedExternalIcebergReadPlanning.cohort(original, artifact, extraBudget)));
        writeDeployment(planningManifest, key, ambiguous, worker, nativeArtifact, inventory, planningReport);
        var ambiguousPlanning = PangrovaCoordinatorMain.loadRelease(withPlanning, coordinator).externalMetadata()
                .resolve(Stream.empty()).readPlanning().orElseThrow();
        assertThatThrownBy(() -> ambiguousPlanning.resolve(original, artifact))
                .hasMessageContaining("ambiguous signed V161 budgets");
        assertThatThrownBy(() -> planning.require(
                planningSnapshot("f".repeat(64), original.storageScopeSha256()), artifact, readBudget))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> planning.require(
                planningSnapshot(original.registrationSha256(), "f".repeat(64)), artifact, readBudget))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> planning.require(original,
                planningArtifact("f".repeat(64), qualification.loaderClosureSha256()), readBudget))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> planning.require(original,
                planningArtifact(qualification.serviceArtifactSha256(), "f".repeat(64)), readBudget))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> planning.require(original, artifact, readBudget + 1))
                .isInstanceOf(SecurityException.class);
        withPlanning[installed.length + 1] = manifest.toString();
        assertThatThrownBy(() -> PangrovaCoordinatorMain.loadRelease(withPlanning, coordinator))
                .hasMessage("Unexpected or repeated deployment role");

        Files.writeString(selected, "another immutable inventory");
        assertThatThrownBy(() -> ExternalIcebergInventoryFiles.read(root, verified))
                .hasMessage("External Iceberg inventory bytes differ from the signed deployment");
        Files.delete(selected);
        var other = Files.write(directory.resolve("other-inventory"), document);
        Files.createSymbolicLink(selected, other);
        assertThatThrownBy(() -> ExternalIcebergInventoryFiles.read(root, verified))
                .hasMessage("Unprotected external Iceberg inventory deployment path");
    }

    private static ExternalIcebergReadSnapshot planningSnapshot(String registration, String scope) {
        String root = "oss://bucket/external/table";
        String uri = root + "/metadata/v1.json";
        var revision = new ExactObjectRevision(StorageType.OSS, scope, "external/table/metadata/v1.json", "v1", 2);
        var deployment = new SourceCatalogDeployment("lake", "original", 1);
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "table"));
        return new ExternalIcebergReadSnapshot(deployment, key, "registration",
                UUID.fromString("a823be24-a16f-4f9a-b06c-e7b0252d8761"), root, uri, 11, 2, scope, registration,
                List.of(new MetadataReceipt(uri, revision, "a".repeat(64))));
    }

    private static String planningArtifact(String artifact, String closure) {
        return Sha256Digests.sha256Hex(artifact + ":" + closure);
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
