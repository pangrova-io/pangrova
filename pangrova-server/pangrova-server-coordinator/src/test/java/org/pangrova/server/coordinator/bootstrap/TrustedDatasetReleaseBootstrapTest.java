package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.coordinator.query.statement.LanceCompactionPeerIdentity;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = TrustedReleaseRole.class,
            names = {"DATASET_PHYSICAL_SINGLETON", "DATASET_SINGLETON_TERMINAL_EXPORT"})
    void signedSingletonRoleDoesNotBorrowVectorOrMaterializedApproval(TrustedReleaseRole role,
            @TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "singleton-fixture",
                "linux-x86_64", "9", "1");
        var fixture = new EvidenceFixture(root, release);
        var proof = fixture.verify(role, Set.of("ICEBERG"));
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(fixture.keys.getPrivate());
        signer.update(proof.acceptance().canonicalPayload());
        var key = Files.write(root.resolve("key.der"), fixture.keys.getPublic().getEncoded());
        var signed = Map.of("acceptance", proof.acceptance(),
                "signature", java.util.Base64.getEncoder().encodeToString(signer.sign()),
                "report", root.resolve(role.name()).toString());
        var manifest = Files.write(root.resolve("singleton-release.json"),
                org.pangrova.common.json.JsonMapperFactory.create().writeValueAsBytes(Map.of(
                        "version", 1, "release", release, "workerArtifact", fixture.worker.toString(),
                        "nativeLibrary", fixture.nativeArtifact.toString(),
                        "registeredWorkerInventory", fixture.inventory.toString(),
                        "proofs", java.util.List.of(signed))));
        var datasets = DatasetReleaseDeployment.verify(key, manifest, fixture.coordinator);
        assertThat(datasets.physicalSingleton().isPresent())
                .isEqualTo(role == TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON);
        assertThat(datasets.singletonTerminalExport().isPresent())
                .isEqualTo(role == TrustedReleaseRole.DATASET_SINGLETON_TERMINAL_EXPORT);
        assertThat(datasets.terminalExport()).isEmpty();
        assertThat(datasets.physicalVector()).isEmpty();
        assertThat(datasets.publicMaterialized()).isEmpty();
        assertThat(datasets.policy(Optional.empty())).isPresent();
        assertThatThrownBy(() -> fixture.verify(role, Set.of("ICEBERG:PAIMON")))
                .hasMessageContaining("canonical S3 singleton");
    }

    @Test
    void publicS3BlobRoleUsesSeparateSignedEvidenceFromSingletonPages(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "blob-fixture",
                "linux-x86_64", "9", "1");
        var fixture = new EvidenceFixture(root, release);
        var pageRole = TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON;
        var blobRole = TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ;
        var key = Files.write(root.resolve("key.der"), fixture.keys.getPublic().getEncoded());
        var proofs = new java.util.ArrayList<Map<String, Object>>();
        for (var role : List.of(pageRole, blobRole)) {
            var proof = fixture.verify(role, Set.of("LANCE"));
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(fixture.keys.getPrivate());
            signer.update(proof.acceptance().canonicalPayload());
            proofs.add(Map.of("acceptance", proof.acceptance(),
                    "signature", java.util.Base64.getEncoder().encodeToString(signer.sign()),
                    "report", root.resolve(role.name()).toString()));
        }
        var manifest = Files.write(root.resolve("blob-release.json"),
                org.pangrova.common.json.JsonMapperFactory.create().writeValueAsBytes(Map.of(
                        "version", 1, "release", release, "workerArtifact", fixture.worker.toString(),
                        "nativeLibrary", fixture.nativeArtifact.toString(),
                        "registeredWorkerInventory", fixture.inventory.toString(), "proofs", proofs)));
        var accepted = DatasetReleaseDeployment.verify(key, manifest, fixture.coordinator);
        assertThat(accepted.physicalSingleton().orElseThrow().acceptance().role()).isEqualTo(pageRole);
        assertThat(accepted.publicS3BlobRead().orElseThrow().acceptance().role()).isEqualTo(blobRole);
        assertThat(accepted.policy(Optional.empty())).isPresent();
        assertThat(accepted.retainedOssBlob()).isEmpty();
        assertThatThrownBy(() -> fixture.verify(blobRole, Set.of("ICEBERG")))
                .hasMessageContaining("exact Lance cohort");
    }

    @Test
    void retainedBlobFlightNeedsItsOwnSignedRoleAndExplicitWorker(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("b".repeat(40), "blob-flight-fixture",
                "linux-x86_64", "2", "1");
        var fixture = new EvidenceFixture(root, release);
        var singleton = TrustedReleaseRole.DATASET_PHYSICAL_SINGLETON;
        var rest = TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_READ;
        var flight = TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT;
        var reads = Map.of(singleton, fixture.verify(singleton, Set.of("LANCE")),
                rest, fixture.verify(rest, Set.of("LANCE")));
        var verified = fixture.verify(flight, Set.of("LANCE:S3:RETAINED_BLOB_FLIGHT_V1:worker-blob"));
        assertThat(org.pangrova.server.bootstrap.VerifiedDatasetDeployment.blobFlight(reads)).isEmpty();
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .blobFlight(Map.of(flight, verified))).hasMessageContaining("within the exact Dataset release");
        assertThatThrownBy(() -> fixture.verify(flight, Set.of("LANCE")))
                .hasMessageContaining("independently verified Worker");
        var grants = new java.util.HashMap<>(reads);
        grants.put(flight, verified);
        var accepted = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.blobFlight(grants).orElseThrow();
        assertThat(org.pangrova.server.bootstrap.VerifiedDatasetDeployment.blobFlightWorkerId(accepted))
                .isEqualTo("worker-blob");
    }

    @Test
    void publicOssBlobFlightCannotBorrowS3OrAnotherWorker(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "oss-blob-flight-fixture",
                "linux-x86_64", "3", "1");
        var fixture = new EvidenceFixture(root, release);
        var held = TrustedReleaseRole.OSS_RETAINED_BLOB_READ;
        var rest = TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_READ;
        var flight = TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT;
        var s3 = TrustedReleaseRole.DATASET_PUBLIC_LANCE_S3_BLOB_FLIGHT;
        var retained = fixture.verify(held, Set.of("LANCE:OSS:RETAINED_BLOB_V1:worker-oss"));
        var rested = fixture.verify(rest, Set.of("LANCE:OSS:RETAINED_BLOB_REST_V1:worker-oss"));
        var streamed = fixture.verify(flight, Set.of("LANCE:OSS:RETAINED_BLOB_FLIGHT_V1:worker-oss"));
        var s3Stream = fixture.verify(s3, Set.of("LANCE:S3:RETAINED_BLOB_FLIGHT_V1:worker-oss"));
        assertThat(org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .ossPublicBlob(Map.of(held, retained, s3, s3Stream), true)).isEmpty();
        assertThat(org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .ossPublicBlob(Map.of(held, retained, rest, rested), false)).containsSame(rested);
        assertThat(org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .ossPublicBlob(Map.of(held, retained, rest, rested), true)).isEmpty();
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .ossPublicBlob(Map.of(held, retained, flight, streamed), true))
                .hasMessageContaining("independent evidence");
        assertThat(org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .ossPublicBlob(Map.of(held, retained, rest, rested, flight, streamed), true)).containsSame(streamed);
        var nonIndependentRest = fixture.verify(rest, Set.of("LANCE:OSS:RETAINED_BLOB_REST_V1:worker-oss"),
                "fixture positive " + held);
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .ossPublicBlob(Map.of(held, retained, rest, nonIndependentRest, flight, streamed), true))
                .hasMessageContaining("independent evidence");
        var wrongWorker = fixture.verify(flight, Set.of("LANCE:OSS:RETAINED_BLOB_FLIGHT_V1:other-worker"));
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .ossPublicBlob(Map.of(held, retained, rest, rested, flight, wrongWorker), true))
                .hasMessageContaining("retained Worker");
        assertThatThrownBy(() -> fixture.verify(flight, Set.of("LANCE:S3:RETAINED_BLOB_FLIGHT_V1:worker-oss")))
                .hasMessageContaining("independently verified Worker");
    }

    @Test
    void configuredProcessValidatesIndependentOssBlobRolesBeforeInstalling(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("e".repeat(40), "public-oss-blob-deployment",
                "linux-x86_64", "1", "1");
        var fixture = new EvidenceFixture(root, release);
        var held = fixture.verify(TrustedReleaseRole.OSS_RETAINED_BLOB_READ,
                Set.of("LANCE:OSS:RETAINED_BLOB_V1:worker-oss"));
        var rest = fixture.verify(TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_READ,
                Set.of("LANCE:OSS:RETAINED_BLOB_REST_V1:worker-oss"));
        var flight = fixture.verify(TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT,
                Set.of("LANCE:OSS:RETAINED_BLOB_FLIGHT_V1:worker-oss"));
        var key = Files.write(root.resolve("key.der"), fixture.keys.getPublic().getEncoded());
        var complete = fixture.writeManifest("complete.json", java.util.List.of(held, rest, flight));
        var withoutRest = fixture.writeManifest("without-rest.json", java.util.List.of(held, flight));
        var configured = DatasetReleaseDeployment.verify(key, complete, fixture.coordinator);
        assertThat(configured.retainedOssBlob()).isPresent();
        assertThat(configured.publicOssBlobRead().orElseThrow().acceptance()).isEqualTo(rest.acceptance());
        assertThat(configured.publicOssBlobFlight().orElseThrow().acceptance()).isEqualTo(flight.acceptance());
        assertThat(configured.policy(Optional.empty())).isEmpty();
        assertThatThrownBy(() -> DatasetReleaseDeployment.verify(key, withoutRest, fixture.coordinator))
                .hasMessageContaining("independent evidence");
        assertThat(org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .verify(key, complete, fixture.coordinator, Optional.of(fixture.worker)))
                .containsKey(TrustedReleaseRole.DATASET_PUBLIC_LANCE_OSS_BLOB_FLIGHT);
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment
                .verify(key, withoutRest, fixture.coordinator, Optional.of(fixture.worker)))
                .hasMessageContaining("independent evidence");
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

    @Test
    void cliRequiresAnIndependentTrustAnchorAndExactInstalledArtifacts(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("d".repeat(40), "dataset-fixture",
                "osx-aarch64", "7", "1");
        var fixture = new EvidenceFixture(root, release);
        var verified = fixture.verify(TrustedReleaseRole.DATASET_PHYSICAL_VECTOR, Set.of("ICEBERG:LANCE"));
        var accepted = verified.acceptance();
        var key = Files.write(root.resolve("key.der"), fixture.keys.getPublic().getEncoded());
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(fixture.keys.getPrivate());
        signer.update(accepted.canonicalPayload());
        var proof = Map.of("acceptance", accepted, "signature", java.util.Base64.getEncoder().encodeToString(
                signer.sign()), "report", root.resolve(accepted.role().name()).toString());
        var mapper = org.pangrova.common.json.JsonMapperFactory.create();
        var deployment = mapper.createObjectNode().put("version", 1)
                .put("workerArtifact", fixture.worker.toString()).put("nativeLibrary", fixture.nativeArtifact.toString())
                .put("registeredWorkerInventory", fixture.inventory.toString());
        deployment.set("release", mapper.valueToTree(release));
        var proofs = deployment.putArray("proofs");
        proofs.add(mapper.<com.fasterxml.jackson.databind.JsonNode>valueToTree(proof));
        var manifest = Files.write(root.resolve("release.json"), mapper.writeValueAsBytes(deployment));
        assertThat(DatasetReleaseDeployment.load(new String[0]).physicalVector()).isEmpty();
        assertThatThrownBy(() -> DatasetReleaseDeployment.load(new String[]{"--dataset-release", manifest.toString()}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DatasetReleaseDeployment.load(new String[]{"--dataset-trust-key", key.toString(),
                "--dataset-trust-key", key.toString(), "--dataset-release", manifest.toString()}))
                .isInstanceOf(IllegalArgumentException.class);
        var roles = DatasetReleaseDeployment.verify(key, manifest, fixture.coordinator);
        assertThat(roles.physicalVector().orElseThrow().acceptance()).isEqualTo(accepted);
        assertThat(roles.publicMaterialized()).isEmpty();
        assertThat(roles.policy(Optional.empty())).isPresent();
        assertThatThrownBy(() -> DatasetReleaseDeployment.verify(key, manifest, fixture.worker))
                .isInstanceOf(java.security.GeneralSecurityException.class);
        var other = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var wrongKey = Files.write(root.resolve("wrong.der"), other.getPublic().getEncoded());
        assertThatThrownBy(() -> DatasetReleaseDeployment.verify(wrongKey, manifest, fixture.coordinator))
                .isInstanceOf(java.security.GeneralSecurityException.class);
        proofs.add(mapper.<com.fasterxml.jackson.databind.JsonNode>valueToTree(proof));
        Files.write(manifest, mapper.writeValueAsBytes(deployment));
        assertThatThrownBy(() -> DatasetReleaseDeployment.verify(key, manifest, fixture.coordinator))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cliRoutesIndependentlySignedSelectedOssProofOnlyToItsPrivateRole(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("e".repeat(40), "oss-fixture",
                "linux-x86_64", "8", "1");
        var fixture = new EvidenceFixture(root, release);
        var cohort = "LANCE:OSS:SELECTED_PARTITION_V1:" + "5".repeat(64);
        var verified = fixture.verify(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ, Set.of(cohort));
        var accepted = verified.acceptance();
        var key = Files.write(root.resolve("key.der"), fixture.keys.getPublic().getEncoded());
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(fixture.keys.getPrivate());
        signer.update(accepted.canonicalPayload());
        var proof = Map.of("acceptance", accepted,
                "signature", java.util.Base64.getEncoder().encodeToString(signer.sign()),
                "report", root.resolve(accepted.role().name()).toString());
        var deployment = Map.of("version", 1, "release", release, "workerArtifact", fixture.worker.toString(),
                "nativeLibrary", fixture.nativeArtifact.toString(),
                "registeredWorkerInventory", fixture.inventory.toString(), "proofs", java.util.List.of(proof));
        var mapper = org.pangrova.common.json.JsonMapperFactory.create();
        var manifest = Files.write(root.resolve("release.json"), mapper.writeValueAsBytes(deployment));

        var roles = DatasetReleaseDeployment.verify(key, manifest, fixture.coordinator);
        assertThat(roles.selectedOssPartition().orElseThrow().acceptance()).isEqualTo(accepted);
        assertThat(roles.selectedOssPolicy(java.util.stream.Stream.empty())).isPresent();
        assertThat(roles.policy(Optional.empty())).isEmpty();
        assertThatThrownBy(() -> DatasetReleaseDeployment.verify(key, manifest, fixture.worker))
                .isInstanceOf(java.security.GeneralSecurityException.class);
    }

    @Test
    void cliKeepsQualifiedPaimonOssLogicalReadsSeparateFromPublicRoles(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "paimon-fixture",
                "linux-x86_64", "9", "1");
        var fixture = new EvidenceFixture(root, release);
        var role = TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ;
        var proof = fixture.verify(role, Set.of("PAIMON211:OSS:FIXED_PK_LOGICAL_V1:" + "d".repeat(64)));
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(fixture.keys.getPrivate());
        signer.update(proof.acceptance().canonicalPayload());
        var key = Files.write(root.resolve("key.der"), fixture.keys.getPublic().getEncoded());
        var signed = Map.of("acceptance", proof.acceptance(),
                "signature", java.util.Base64.getEncoder().encodeToString(signer.sign()),
                "report", root.resolve(role.name()).toString());
        var manifest = Files.write(root.resolve("release.json"),
                org.pangrova.common.json.JsonMapperFactory.create().writeValueAsBytes(Map.of(
                        "version", 1, "release", release, "workerArtifact", fixture.worker.toString(),
                        "nativeLibrary", fixture.nativeArtifact.toString(),
                        "registeredWorkerInventory", fixture.inventory.toString(),
                        "proofs", java.util.List.of(signed))));
        var roles = DatasetReleaseDeployment.verify(key, manifest, fixture.coordinator);
        var qualified = roles.paimonOssPolicy(java.util.stream.Stream.empty()).orElseThrow();
        assertThat(qualified.acceptanceSha256()).isEqualTo(proof.acceptance().acceptanceSha256());
        assertThat(roles.selectedOssPartition()).isEmpty();
        assertThat(roles.policy(Optional.empty())).isEmpty();
    }

    @Test
    void oldCustodyRegistrationCannotAuthorizeTheRestartedHistoryWorker() {
        var worker = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active("history", "host", 8080, 9090);
        var actor = worker.workerExecutionIdentity();
        var enrolled = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                worker.workerId(), actor.admissionDomainId(), actor.incarnationId());
        var retired = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(
                worker.workerId(), actor.admissionDomainId(), java.util.UUID.randomUUID().toString());
        assertThat(NativeDatasetControlBootstrap.matchesRegisteredPeer(enrolled, worker)).isTrue();
        assertThat(NativeDatasetControlBootstrap.matchesRegisteredPeer(retired, worker)).isFalse();
    }

    @Test
    void signedHistoryRoleDoesNotOpenWithoutAuthenticatedQueryControl(@TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "paimon-history-fixture",
                "linux-x86_64", "9", "1");
        var fixture = new EvidenceFixture(root, release);
        var role = TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY;
        var proof = fixture.verify(role, Set.of("PAIMON211:S3:ACCEPTED_HISTORY_V2:" + "d".repeat(64)));
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(fixture.keys.getPrivate());
        signer.update(proof.acceptance().canonicalPayload());
        var key = Files.write(root.resolve("key.der"), fixture.keys.getPublic().getEncoded());
        var signed = Map.of("acceptance", proof.acceptance(),
                "signature", java.util.Base64.getEncoder().encodeToString(signer.sign()),
                "report", root.resolve(role.name()).toString());
        var manifest = Files.write(root.resolve("history-release.json"),
                org.pangrova.common.json.JsonMapperFactory.create().writeValueAsBytes(Map.of(
                        "version", 1, "release", release, "workerArtifact", fixture.worker.toString(),
                        "nativeLibrary", fixture.nativeArtifact.toString(),
                        "registeredWorkerInventory", fixture.inventory.toString(),
                        "proofs", java.util.List.of(signed))));
        var datasets = DatasetReleaseDeployment.verify(key, manifest, fixture.coordinator);
        assertThat(datasets.paimonSnapshotHistoryPolicy(java.util.stream.Stream.empty())).isPresent();
        assertThat(datasets.paimonOssLogicalRead()).isEmpty();
        var trusted = new TrustedCoordinatorRelease(Optional.empty(), datasets, Optional.empty(),
                TrustedRealtimeEventRelease.unavailable());
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(
                org.pangrova.config.PangrovaConfiguration.fromYaml(Map.of()),
                CoordinatorBootstrapConfig.withDefaults("history", 0), Optional.empty(), Optional.empty(), trusted))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("authenticated durable query");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lanceCoordinatorPreflightRequiresAllSeparateProofsBeforeBindingLiveRoles(
            boolean indexed, @TempDir Path root) throws Exception {
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "lance-fixture",
                "linux-x86_64", "9", "1");
        var fixture = new EvidenceFixture(root, release, packageCoordinator(root));
        var key = Files.write(root.resolve("key.der"), fixture.keys.getPublic().getEncoded());
        var proofs = new ArrayList<Map<String, Object>>();
        var peers = new ArrayList<LanceCoordinatorRoleEvidence.Peer>();
        for (var role : List.of(TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER,
                TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER, TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER)) {
            var cohort = role == TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER
                    ? LanceRecordedPlanningQualification.COHORT
                    : (indexed ? LanceFinalizationQualification.BTREE_S3_COHORT : LanceFinalizationQualification.COHORT);
            var verified = fixture.verify(role, Set.of(cohort));
            var signer = Signature.getInstance("Ed25519");
            signer.initSign(fixture.keys.getPrivate());
            signer.update(verified.acceptance().canonicalPayload());
            proofs.add(Map.of("acceptance", verified.acceptance(),
                    "signature", java.util.Base64.getEncoder().encodeToString(signer.sign()),
                    "report", root.resolve(role.name()).toString()));
            String worker = "fixture-worker-" + peers.size();
            peers.add(new LanceCoordinatorRoleEvidence.Peer(role, new LanceCompactionPeerIdentity(worker,
                    new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString()),
                    worker + ".example", 8080, 8443, fixture.identities.inventorySha256()),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(worker)));
        }
        var mapper = org.pangrova.common.json.JsonMapperFactory.create();
        var manifest = root.resolve("lance-release.json");
        var values = Map.of("version", 1, "release", release, "workerArtifact", fixture.worker.toString(),
                "nativeLibrary", fixture.nativeArtifact.toString(),
                "registeredWorkerInventory", fixture.inventory.toString(), "proofs", proofs);
        Files.write(manifest, mapper.writeValueAsBytes(values));
        var preflight = LanceCoordinatorRoleEvidence.load(key, manifest, fixture.coordinator, peers);
        assertThat(preflight.planning().workers()).hasSize(1);
        assertThat(preflight.finalization().workers()).hasSize(2);
        assertThat(preflight.finalization().workers()).allSatisfy(worker ->
                assertThat(TrustedLanceFinalizationCoordinatorRelease.project(worker.verified()).indexed())
                        .isEqualTo(indexed));
        assertThat(LanceCoordinatorRoleEvidence.provider(preflight.planning(), preflight.finalization()))
                .isEqualTo(org.pangrova.common.enums.StorageType.S3);
        var enrollment = root.resolve("lance-enrollment.json");
        Files.write(enrollment, mapper.writeValueAsBytes(Map.of("version", 1, "peers", peers)));
        assertThat(runLancePackage(root, fixture.coordinator, key, manifest, enrollment, 0))
                .contains("VERIFIED_LANCE_DEPLOYMENT");
        verifyHostedSpillPreflight(root, fixture.coordinator, key, manifest, enrollment, peers, indexed);
        assertThatThrownBy(() -> LanceCoordinatorRoleEvidence.load(key, manifest, fixture.worker, peers))
                .isInstanceOf(java.security.GeneralSecurityException.class);
        requireMixedFinalizersRejected(root, fixture, key, manifest, peers, proofs, values, indexed);
        proofs.remove(2);
        Files.write(manifest, mapper.writeValueAsBytes(values));
        assertThatThrownBy(() -> LanceCoordinatorRoleEvidence.load(key, manifest, fixture.coordinator, peers))
                .hasMessageContaining("Missing independent Lance planning, producer or observer evidence");
        assertThat(runLancePackage(root, fixture.coordinator, key, manifest, enrollment, 1))
                .contains("Missing independent Lance planning, producer or observer evidence")
                .doesNotContain("VERIFIED_LANCE_DEPLOYMENT");
    }

    private static void requireMixedFinalizersRejected(Path root, EvidenceFixture fixture, Path key,
            Path manifest, List<LanceCoordinatorRoleEvidence.Peer> peers, ArrayList<Map<String, Object>> proofs,
            Map<String, Object> values, boolean indexed) throws Exception {
        var observer = TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER;
        var mismatched = fixture.verify(observer, Set.of(indexed ? LanceFinalizationQualification.COHORT
                : LanceFinalizationQualification.BTREE_S3_COHORT));
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(fixture.keys.getPrivate());
        signer.update(mismatched.acceptance().canonicalPayload());
        proofs.set(2, Map.of("acceptance", mismatched.acceptance(),
                "signature", java.util.Base64.getEncoder().encodeToString(signer.sign()),
                "report", root.resolve(observer.name()).toString()));
        Files.write(manifest, org.pangrova.common.json.JsonMapperFactory.create().writeValueAsBytes(values));
        assertThatThrownBy(() -> LanceCoordinatorRoleEvidence.load(key, manifest, fixture.coordinator, peers))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("same finalization cohort");
    }

    private static Path packageCoordinator(Path root) throws Exception {
        var jar = root.resolve("coordinator.jar");
        var main = PangrovaCoordinatorMain.class;
        String entry = main.getName().replace('.', '/') + ".class";
        try (var output = new java.util.jar.JarOutputStream(Files.newOutputStream(jar));
                var source = main.getClassLoader().getResourceAsStream(entry)) {
            if (source == null) throw new java.io.IOException("Missing Coordinator entrypoint");
            output.putNextEntry(new java.util.jar.JarEntry(entry));
            source.transferTo(output);
            output.closeEntry();
            String spi = "META-INF/services/" + CoordinatorCompactionDeploymentFactory.class.getName();
            output.putNextEntry(new java.util.jar.JarEntry(spi));
            output.write((PackagedLanceProvider.class.getName() + "\n")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
            output.closeEntry();
        }
        return jar;
    }

    private static String runLancePackage(Path root, Path jar, Path key, Path release, Path enrollment,
            int expectedExit, Path... staticManifest) throws Exception {
        var log = root.resolve("lance-packaged-start.log");
        var command = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        var arguments = new ArrayList<>(List.of(command, "-cp",
                jar + java.io.File.pathSeparator + System.getProperty("java.class.path"),
                PackagedLanceProbe.class.getName(), key.toString(), release.toString(), enrollment.toString()));
        if (staticManifest.length != 0) arguments.add(staticManifest[0].toString());
        var process = new ProcessBuilder(arguments).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertThat(process.waitFor(30, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            var output = Files.readString(log);
            assertThat(process.exitValue()).as(output).isEqualTo(expectedExit);
            return output;
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    private static void verifyHostedSpillPreflight(Path root, Path coordinator, Path key, Path release,
            Path enrollment, List<LanceCoordinatorRoleEvidence.Peer> peers, boolean indexed) throws Exception {
        var standard = packagedStaticManifest(root, key, release, enrollment, peers, indexed ? 1024 : 0);
        assertThat(runLancePackage(root, coordinator, key, release, enrollment, 0, standard))
                .contains("BUILTIN_LANCE_PREPARED");
        if (indexed) {
            var mapper = org.pangrova.common.json.JsonMapperFactory.create();
            var configuration = mapper.readTree(standard.toFile());
            var grants = (com.fasterxml.jackson.databind.node.ObjectNode) configuration.get("finalization");
            for (long spill : List.of(0L, 4097L)) {
                grants.put("indexedProducerSpillBytes", spill);
                Files.write(standard, mapper.writeValueAsBytes(configuration));
                assertThat(runLancePackage(root, coordinator, key, release, enrollment, 1, standard))
                        .contains("explicit indexed producer spill grant").doesNotContain("BUILTIN_LANCE_PREPARED");
            }
            grants.put("indexedProducerSpillBytes", 4096).put("memoryBytes", 32L << 20);
            Files.write(standard, mapper.writeValueAsBytes(configuration));
            assertThat(runLancePackage(root, coordinator, key, release, enrollment, 1, standard))
                    .contains("configured group working set").doesNotContain("BUILTIN_LANCE_PREPARED");
        }
    }

    private static Path packagedStaticManifest(Path root, Path key, Path release, Path enrollment,
            List<LanceCoordinatorRoleEvidence.Peer> enrolled, long indexedSpillBytes) throws Exception {
        var coordinatorCredential = Files.writeString(root.resolve("coordinator-token"), "q".repeat(48));
        var workers = new ArrayList<LanceCompactionDeploymentFactory.Worker>();
        for (var peer : enrolled) {
            var binding = peer.worker();
            var token = Files.writeString(root.resolve(binding.workerId() + ".token"),
                    UUID.randomUUID().toString() + "fixture");
            workers.add(new LanceCompactionDeploymentFactory.Worker(new StaticCompactionAdmission.PeerResources(
                    binding.workerId(), binding.identity().admissionDomainId(), binding.identity().incarnationId(),
                    token.toString(), Set.of("fixture"), 1, 16L << 20, 8192, 8192, 8192),
                    peer.tlsLeafSha256()));
        }
        var profile = new org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup.Profile(64, 4096, 4096, 16, 4,
                4096, 0, 4, 1024, 1024, 4, 64, 4096, 0);
        var scope = new StaticCompactionAdmission.CatalogScope(
                "lance", UUID.randomUUID().toString(), 1, "a".repeat(64), "fixture");
        var budget = new org.pangrova.connector.api.compaction.CompactionPlan.Budget(
                4, 65536, 8, 4096, profile.nativeBytes(), 4, 4096);
        var run = new StaticCompactionTransport.Run(1, 15000, budget, 10000, 1, 1, 5000, 50);
        var t = root.resolve("test-tls");
        try (var ca = new org.pangrova.testing.testkit.security.TestTlsAuthority(Files.createDirectory(t))) {
            var coordinator = ca.issue("coordinator", "localhost", true);
            var listener = new StaticCompactionTransport.Listener("127.0.0.1", 8445,
                    Files.copy(coordinator.certificateChain(), root.resolve("listener.pem")).toString(),
                    Files.copy(coordinator.privateKey(), root.resolve("listener-key.pem")).toString(),
                    Files.copy(ca.root(), root.resolve("listener-ca.pem")).toString(), 8, 2, 8, 1000);
            var bundle = new LanceCompactionDeploymentFactory.Manifest(1, key.toString(), release.toString(),
                    enrollment.toString(), coordinatorCredential.toString(), listener, run, 1000,
                    List.of(new LanceCompactionDeploymentFactory.Catalog(scope, profile)), workers,
                    new LanceCompactionFinalizationBudget(4096, 4096, 4096, 5000, indexedSpillBytes));
            return Files.write(root.resolve("lance-built-in.json"),
                    org.pangrova.common.json.JsonMapperFactory.create().writeValueAsBytes(bundle));
        }
    }

    /** Child JVM verifies the actual standard configured launcher without opening runtime resources. */
    public static final class PackagedLanceProbe {
        private PackagedLanceProbe() {}

        /** Uses the test provider declared in the packaged Coordinator service descriptor. */
        public static void main(String[] args) {
            if (args.length == 4) {
                var configured = PangrovaConfiguration.fromYaml(Map.of(
                        "coordinator.compaction.deployment-provider", "lance-static",
                        "coordinator.compaction.deployment.properties.manifest-file", args[3]));
                var config = PangrovaCoordinatorMain.buildBootstrapConfig(configured);
                PangrovaCoordinatorMain.configuredBootstrap(configured, config);
                System.out.println("BUILTIN_LANCE_PREPARED");
                return;
            }
            var configuration = PangrovaConfiguration.fromYaml(Map.of(
                    "coordinator.compaction.deployment-provider", "lance-test-packaged",
                    "coordinator.compaction.deployment.properties.key", args[0],
                    "coordinator.compaction.deployment.properties.release", args[1],
                    "coordinator.compaction.deployment.properties.peers", args[2]));
            var config = PangrovaCoordinatorMain.buildBootstrapConfig(configuration);
            PangrovaCoordinatorMain.configuredBootstrap(configuration, config);
        }
    }

    /** Test-only launcher: verify artifacts and obtain typed Launch; never start a transport or a Worker. */
    public static final class PackagedLanceProvider implements CoordinatorCompactionDeploymentFactory {
        @Override public String providerId() { return "lance-test-packaged"; }
        @Override public int apiVersion() { return API_VERSION; }

        @Override public CoordinatorCompactionDeployment prepare(Map<String, String> properties,
                IndependentPeerCredentialPolicy credentials) {
            throw new AssertionError("Packaged launch lost its late Startup");
        }

        @Override public Launch prepareLaunch(Map<String, String> properties,
                IndependentPeerCredentialPolicy credentials) {
            try {
                var startup = verifiedFixtureStartup(properties);
                var base = new CoordinatorCompactionDeployment(target -> Optional.empty(),
                        (worker, security, work) -> Optional.empty(), 1, java.time.Duration.ofSeconds(15),
                        roles -> { throw new AssertionError("Preflight opened a transport"); });
                System.out.println("VERIFIED_LANCE_DEPLOYMENT");
                return new Launch(base, Optional.of(startup));
            } catch (Exception failure) {
                throw new IllegalStateException("Cannot verify packaged Lance provider", failure);
            }
        }

        private static LanceRecordedCompactionDeployment.Startup verifiedFixtureStartup(Map<String, String> props)
                throws Exception {
            var declaration = new org.pangrova.connector.api.metadata.SourceCatalogDeclaration(
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lance", "fixture", 1),
                    "lance", Map.of("warehouse", "s3://fixture"), Set.of("fixture"));
            var binding = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("lance")
                    .setCatalogIncarnationId("fixture").setCatalogRevision(1).setConnectorProvider("lance")
                    .setConfigurationFingerprint(
                            org.pangrova.protocol.catalog.CatalogDeploymentFingerprint.checksum(declaration)).build();
            var authority = org.pangrova.connector.api.metadata.ManagedSourceCatalog.class;
            var owner = authority.cast(java.lang.reflect.Proxy.newProxyInstance(authority.getClassLoader(),
                    new Class<?>[]{authority}, (proxy, method, args) -> { throw new AssertionError(method); }));
            var profile = new org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup.Profile(64, 4096, 4096, 16, 4,
                    4096, 0, 4, 1024, 1024, 4, 64, 4096, 0);
            var catalog = new LanceRecordedCompactionDeployment.Catalog(binding, "fixture", declaration, owner,
                    Map.of("warehouse", "s3://fixture"), profile);
            var budget = new org.pangrova.connector.api.compaction.CompactionPlan.Budget(
                    4, 65536, 8, 4096, 4096, 4, 4096);
            var limits = new org.pangrova.coordinator.query.statement.WorkerCompactionRunHost.Limits(budget,
                    java.time.Duration.ofSeconds(10), 1, 1, java.time.Duration.ofSeconds(5),
                    java.time.Duration.ofMillis(50));
            var stage = new LanceRecordedCompactionDeployment.StageAdmission(limits,
                    (worker, security, work) -> Optional.empty());
            var transport = new LanceRecordedCompactionDeployment.PrivateTransport(
                    null, null, java.time.Clock.systemUTC(), java.time.Duration.ofSeconds(2), null, null, null);
            var inventory = new org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess() {
                @Override public <T> Optional<org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease<T>>
                        acquireService(String provider, Class<T> service) {
                    throw new AssertionError("Preflight borrowed a connector");
                }
            };
            return LanceRecordedCompactionDeployment.verifiedStartupFromFiles(Path.of(props.get("key")),
                    Path.of(props.get("release")), Path.of(props.get("peers")), List.of(catalog), inventory,
                    request -> { throw new AssertionError("Preflight requested a grant"); }, transport, stage);
        }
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
            this(directory, release, Files.writeString(directory.resolve("coordinator"), "fixture coordinator role"));
        }

        private EvidenceFixture(Path directory, TrustedReleaseEvidence.Release release, Path coordinatorArtifact)
                throws Exception {
            this.directory = directory;
            this.release = release;
            coordinator = coordinatorArtifact;
            worker = Files.writeString(directory.resolve("worker"), "fixture worker role");
            nativeArtifact = Files.writeString(directory.resolve("native"), "fixture native bytes");
            inventory = Files.writeString(directory.resolve("inventory"), "fixture registered inventory");
            identities = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                    digest(nativeArtifact), digest(inventory));
            keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        }

        private Path writeManifest(String filename, java.util.List<TrustedReleaseEvidence.VerifiedRole> roles)
                throws Exception {
            var proofs = new java.util.ArrayList<Map<String, Object>>();
            for (var role : roles) {
                var accepted = role.acceptance();
                var signer = Signature.getInstance("Ed25519");
                signer.initSign(keys.getPrivate());
                signer.update(accepted.canonicalPayload());
                proofs.add(Map.of("acceptance", accepted,
                        "signature", java.util.Base64.getEncoder().encodeToString(signer.sign()),
                        "report", directory.resolve(accepted.role().name()).toString()));
            }
            var manifest = Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                    "nativeLibrary", nativeArtifact.toString(), "registeredWorkerInventory", inventory.toString(),
                    "proofs", proofs);
            return Files.write(directory.resolve(filename),
                    org.pangrova.common.json.JsonMapperFactory.create().writeValueAsBytes(manifest));
        }

        private TrustedReleaseEvidence.VerifiedRole verify(TrustedReleaseRole role, Set<String> cohorts)
                throws Exception {
            return verify(role, cohorts, "fixture positive " + role);
        }

        private TrustedReleaseEvidence.VerifiedRole verify(TrustedReleaseRole role, Set<String> cohorts,
                String reportContents) throws Exception {
            Path report = Files.writeString(directory.resolve(role.name()), reportContents);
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
