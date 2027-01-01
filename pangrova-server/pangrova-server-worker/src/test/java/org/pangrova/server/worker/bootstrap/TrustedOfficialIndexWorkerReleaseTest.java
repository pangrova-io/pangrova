package org.pangrova.server.worker.bootstrap;

import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.protocol.catalog.LanceOfficialIndexQualification;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Normal separate signed role composition; no Native runtime or real release signer is claimed. */
class TrustedOfficialIndexWorkerReleaseTest {
    private static final String VECTOR = "LANCE15:S3:STABLE_ID:IVF_FLAT_L2:F32:4:worker";
    private static final String TEXT = "LANCE15:S3:STABLE_ID:UTF8_BM25:SIMPLE_ENGLISH_15:worker";

    @Test
    void exactNativeIndexReadRequiresItsOwnSignedConfiguration(@TempDir Path root) throws Exception {
        String digest = "a".repeat(64);
        var reader = signed(root, TrustedReleaseRole.NATIVE_INDEX_VERSIONED_READ,
                Set.of("NATIVE_INDEX:VERSIONED_READ_V1:" + digest));
        reader.requireNativeIndexRead(digest);
        assertThatThrownBy(() -> reader.requireNativeIndexRead("b".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> reader.requireNativeIndexOutput(digest))
                .isInstanceOf(IllegalArgumentException.class);
        var writer = signed(root, TrustedReleaseRole.NATIVE_INDEX_VERSIONED_OUTPUT,
                Set.of("NATIVE_INDEX:VERSIONED_OUTPUT_V1:" + digest));
        writer.requireNativeIndexOutput(digest);
        assertThatThrownBy(() -> writer.requireNativeIndexRead(digest))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void exactNativeIndexRetirementCannotBorrowReadOrWriteAcceptance(@TempDir Path root) throws Exception {
        String digest = "a".repeat(64);
        var retirement = signed(root, TrustedReleaseRole.NATIVE_INDEX_EXACT_RETIREMENT,
                Set.of("NATIVE_INDEX:EXACT_RETIREMENT_V1:" + digest));
        retirement.requireNativeIndexRetirement(digest);
        assertThat(retirement.nativeIndexRetirementPayload(digest)).isEqualTo(retirement.acceptance().canonicalPayload());
        assertThat(retirement.nativeIndexRetirementSignature(digest)).hasSize(64);
        assertThat(retirement.nativeIndexRetirementSigner(digest)).hasSize(32);
        assertThatThrownBy(retirement::sourceRoleCanonicalPayload).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> retirement.nativeIndexRetirementPayload("b".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> retirement.requireNativeIndexRetirement("b".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> retirement.requireNativeIndexRead(digest))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> retirement.requireNativeIndexOutput(digest))
                .isInstanceOf(IllegalArgumentException.class);
        var read = signed(root, TrustedReleaseRole.NATIVE_INDEX_VERSIONED_READ,
                Set.of("NATIVE_INDEX:VERSIONED_READ_V1:" + digest));
        assertThatThrownBy(() -> read.requireNativeIndexRetirement(digest))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void separatelyAcceptedProfilesFollowOriginalWorkerComposition(@TempDir Path root) throws Exception {
        var build = signed(root, TrustedReleaseRole.OFFICIAL_INDEX_BUILD, Set.of(VECTOR));
        var observe = signed(root, TrustedReleaseRole.OFFICIAL_INDEX_INDEPENDENT_OBSERVE, Set.of(TEXT));
        var read = signed(root, TrustedReleaseRole.OFFICIAL_INDEX_SELECTED_READ, Set.of(VECTOR, TEXT));
        var roles = new TrustedOfficialIndexWorkerRelease(Optional.of(build), Optional.of(observe), Optional.of(read));
        assertThat(roles.qualifications()).extracting(LanceOfficialIndexQualification::role).containsExactly(
                LanceIndexQualificationRole.BUILD,
                LanceIndexQualificationRole.INDEPENDENT_OBSERVE,
                LanceIndexQualificationRole.SELECTED_READ);
        assertThat(roles.qualifications()).extracting(role -> role.profiles().size()).containsExactly(1, 1, 2);
        assertThat(TrustedOfficialIndexWorkerRelease.unavailable().qualifications()).isEmpty();
        Path plugins = Files.createDirectory(root.resolve("plugins"));
        try (var ca = new TestTlsAuthority(root)) {
            var identity = ca.issue("worker", "worker.example.test", false);
            var config = PangrovaConfiguration.fromYaml(Map.of(
                    "worker.id", "worker",
                    "worker.coordinator-url", "https://coordinator.example.test",
                    "worker.internal-auth-secret", "fixture-internal-secret-for-catalog-control",
                    "connector.plugin-directory", plugins.toString(),
                    "worker.transport.tls.enabled", "true",
                    "worker.transport.tls.certificate-chain-path", identity.certificateChain().toString(),
                    "worker.transport.tls.private-key-path", identity.privateKey().toString(),
                    "worker.transport.tls.root-ca-path", ca.root().toString(),
                    "worker.transport.tls.identity", "worker.example.test",
                    "worker.task.file-custody.coordinator-tls-port", "18443"));
            var bootstrap = new WorkerBootstrap(PangrovaWorkerMain.buildBootstrapConfig(config),
                    new LoggingAuditEventWriter());
            try {
                PangrovaWorkerMain.installConfiguredRoles(config, bootstrap, Optional.empty(), Optional.empty(),
                        Optional.empty(), Optional.empty(), roles);
                assertThat(bootstrap.catalogResourceResolver()).isInstanceOf(WorkerCatalogRuntime.class);
            } finally {
                bootstrap.shutdown();
            }
            assertThat(bootstrap.catalogResourceResolver()).isNull();
        }
    }

    @Test
    void scalarReadProofCannotBeReplacedByPublicationOrRankedProof(@TempDir Path root) throws Exception {
        var selected = signed(root, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ,
                Set.of(org.pangrova.protocol.catalog.LanceScalarIndexReadQualification.COHORT + ":reader"));
        var read = new TrustedOfficialIndexWorkerRelease(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(selected));
        assertThat(read.scalarReadQualification()).isPresent();
        assertThat(read.scalarQualification()).isEmpty();
        assertThat(read.qualifications()).isEmpty();
        assertThat(read.proofs()).containsExactly(selected);
        var deployment = new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(selected), Optional.empty(), Optional.empty());
        assertThat(deployment.indexRoles("reader").scalarRead()).contains(selected);
        assertThat(deployment.indexRoles("observer").proofs()).isEmpty();
        var unnamed = signed(root, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ,
                Set.of(org.pangrova.protocol.catalog.LanceScalarIndexReadQualification.COHORT));
        assertThatThrownBy(() -> new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(unnamed), Optional.empty(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(TrustedOfficialIndexWorkerRelease.unavailable().scalarReadQualification()).isEmpty();
        var producer = signed(root, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD,
                Set.of("LANCE15:S3:STABLE_ID:BTREE:worker-1"));
        var wrongRole = new TrustedOfficialIndexWorkerRelease(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(producer));
        assertThatThrownBy(wrongRole::scalarReadQualification).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void signedOssReaderIsBoundToOneWorkerAndProvider(@TempDir Path root) throws Exception {
        var selected = signed(root, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ,
                Set.of("LANCE15:OSS:STABLE_ID:BTREE:EQUALITY:oss-reader"));
        var deployment = new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(selected), Optional.empty(), Optional.empty());
        var roles = deployment.indexRoles("oss-reader");
        var profile = roles.scalarReadQualification().orElseThrow().profile();
        assertThat(profile).isEqualTo(org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.OSS_SINGLE);
        assertThat(profile.accepts("oss://bucket/table")).isTrue();
        assertThat(profile.accepts("s3://bucket/table")).isFalse();
        assertThat(roles.scalarQualification()).isEmpty();
        assertThat(deployment.indexRoles("other").scalarReadQualification()).isEmpty();
    }

    @Test
    void signedExactTwoCohortBindsOnlyItsNamedScalarWorker(@TempDir Path root) throws Exception {
        var selected = signed(root, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ,
                Set.of(org.pangrova.protocol.catalog.LanceScalarIndexReadQualification.TWO_CONTRIBUTOR_COHORT
                        + ":two-reader"));
        var deployment = new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(selected), Optional.empty(), Optional.empty());
        var qualification = deployment.indexRoles("two-reader").scalarReadQualification().orElseThrow();
        assertThat(qualification.profile())
                .isEqualTo(org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.EXACT_TWO);
        assertThat(deployment.indexRoles("single-reader").scalarReadQualification()).isEmpty();
    }

    @Test
    void signedExactThreeCohortBindsOnlyItsNamedScalarWorker(@TempDir Path root) throws Exception {
        var selected = signed(root, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ,
                Set.of(org.pangrova.protocol.catalog.LanceScalarIndexReadQualification.THREE_CONTRIBUTOR_COHORT
                        + ":three-reader"));
        var deployment = new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(selected), Optional.empty(), Optional.empty());
        var qualification = deployment.indexRoles("three-reader").scalarReadQualification().orElseThrow();
        assertThat(qualification.profile())
                .isEqualTo(org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.EXACT_THREE);
        assertThat(deployment.indexRoles("single-reader").scalarReadQualification()).isEmpty();
    }

    @Test
    void signedResidualCohortDoesNotEnrollAnExactTwoWorker(@TempDir Path root) throws Exception {
        var selected = signed(root, TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ,
                Set.of(org.pangrova.protocol.catalog.LanceScalarIndexReadQualification.EXACT_RESIDUAL_COHORT
                        + ":residual-reader"));
        var deployment = new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(selected), Optional.empty(), Optional.empty());
        var qualification = deployment.indexRoles("residual-reader").scalarReadQualification().orElseThrow();
        assertThat(qualification.profile()).isEqualTo(NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL);
        assertThat(deployment.indexRoles("two-reader").scalarReadQualification()).isEmpty();
    }

    @Test
    void scalarDeploymentRequiresBothDistinctNamedProcesses(@TempDir Path root) throws Exception {
        var build = TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_BUILD;
        var observe = TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_INDEPENDENT_OBSERVE;
        String prefix = "LANCE15:S3:STABLE_ID:BTREE:";
        var producer = signed(root, build, Set.of(prefix + "one"));
        var observer = signed(root, observe, Set.of(prefix + "two"));
        var pair = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarPublication(
                java.util.Map.of(build, producer, observe, observer)).orElseThrow();
        assertThat(pair.forWorker("one")).isSameAs(producer);
        assertThat(pair.forWorker("two")).isSameAs(observer);
        assertThatThrownBy(() -> pair.forWorker("other")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarPublication(
                java.util.Map.of(build, producer))).isInstanceOf(IllegalArgumentException.class);
        var ossObserver = signed(root, observe, Set.of("LANCE15:OSS:STABLE_ID:BTREE:two"));
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarPublication(
                Map.of(build, producer, observe, ossObserver))).isInstanceOf(IllegalArgumentException.class);
        var ossProducer = signed(root, build, Set.of("LANCE15:OSS:STABLE_ID:BTREE:one"));
        var ossPair = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarPublication(
                Map.of(build, ossProducer, observe, ossObserver));
        var ossDeployment = new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), ossPair, Optional.empty(), Optional.empty(), Optional.empty());
        assertThat(ossDeployment.indexRoles("one").scalarQualification().orElseThrow().provider())
                .isEqualTo(org.pangrova.common.enums.StorageType.OSS);
        var dualObserver = signed(root, observe, Set.of("LANCE15:S3:STABLE_ID:BTREE_TWO:two"));
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarPublication(
                Map.of(build, producer, observe, dualObserver))).isInstanceOf(IllegalArgumentException.class);
        var dualProducer = signed(root, build, Set.of("LANCE15:S3:STABLE_ID:BTREE_TWO:one"));
        var dualPair = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarPublication(
                Map.of(build, dualProducer, observe, dualObserver));
        var deployment = new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), dualPair, Optional.empty(), Optional.empty(), Optional.empty());
        assertThat(deployment.indexRoles("one").scalarQualification().orElseThrow().segments()).isEqualTo(2);
        assertThat(deployment.indexRoles("two").scalarQualification().orElseThrow().segments()).isEqualTo(2);
        assertThatThrownBy(() -> deployment.indexRoles("other")).isInstanceOf(IllegalArgumentException.class);
        var shared = signed(root, observe, Set.of(prefix + "one"));
        assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment.scalarPublication(
                java.util.Map.of(build, producer, observe, shared))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void deploymentRequiresDistinctWorkersAndTheSameExactSearchProfiles(@TempDir Path root) throws Exception {
        var build = TrustedReleaseRole.OFFICIAL_INDEX_BUILD;
        var observe = TrustedReleaseRole.OFFICIAL_INDEX_INDEPENDENT_OBSERVE;
        var producer = signed(root, build, Set.of(VECTOR, TEXT));
        var observer = signed(root, observe, Set.of(VECTOR + "2", TEXT + "2"));
        var pair = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchPublication(
                Map.of(build, producer, observe, observer));
        var deployment = new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), pair, Optional.empty());
        assertThat(deployment.indexRoles("worker").proofs()).containsExactly(producer);
        assertThat(deployment.indexRoles("worker2").proofs()).containsExactly(observer);
        assertThat(deployment.indexRoles("worker").qualifications().get(0).profiles()).hasSize(2);
        assertThat(deployment.indexRoles("unrelated").proofs()).isEmpty();
        for (var invalid : java.util.List.of(Set.of(VECTOR, TEXT), Set.of(VECTOR + "2"),
                Set.of(VECTOR + "2", TEXT + "3"))) {
            var bad = signed(root, observe, invalid);
            assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchPublication(
                    Map.of(build, producer, observe, bad))).isInstanceOf(IllegalArgumentException.class);
        }
    }

    static TrustedReleaseEvidence.VerifiedRole signed(Path root, TrustedReleaseRole role,
            Set<String> cohorts) throws Exception {
        var release = new TrustedReleaseEvidence.Release("a".repeat(40), "index-fixture",
                "linux-x86_64", "7", "1");
        Path coordinator = Files.writeString(root.resolve("coordinator"), "fixture coordinator");
        Path worker = Files.writeString(root.resolve("worker"), "fixture worker");
        Path nativeArtifact = Files.writeString(root.resolve("native"), "fixture native");
        Path inventory = Files.writeString(root.resolve("inventory"), "fixture inventory");
        Path report = Files.writeString(root.resolve(role.name()), "fixture independent " + role);
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeArtifact), digest(inventory));
        var acceptance = new TrustedReleaseEvidence.Acceptance(role, release, artifacts, "fixture-" + role,
                digest(report), cohorts);
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signature = Signature.getInstance("Ed25519");
        signature.initSign(keys.getPrivate());
        signature.update(acceptance.canonicalPayload());
        return TrustedReleaseEvidence.verify(keys.getPublic(), acceptance, signature.sign(),
                new TrustedReleaseEvidence.Observation(release, coordinator, worker, nativeArtifact,
                        inventory, report));
    }

    private static String digest(Path path) throws Exception {
        return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
    }
}
