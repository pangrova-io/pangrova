package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the standalone proof loader using the Worker entrypoint's actual child-JVM code source. */
class SelectedOssPackagedStartupTest {
    @Test
    void partialPlannerFlagsCannotEnableAWorkerAndNoFlagsRemainDisabled(@TempDir Path directory) throws Exception {
        assertThat(LancePlanningReleaseDeployment.load(new String[0])).isEmpty();
        assertThatThrownBy(() -> LancePlanningReleaseDeployment.load(new String[]{
                LancePlanningReleaseDeployment.TRUST, directory.resolve("key.der").toString()}))
                .hasMessageContaining("role proof and original Coordinator leaf");
    }

    @Test
    void stagedReleaseTimesOutAndNeverAcceptsAnAliasedManifest(@TempDir Path temporary) throws Exception {
        // macOS exposes the test root through /var. Supply its canonical parent, as production requires.
        var directory = temporary.toRealPath();
        var trust = Files.write(directory.resolve("trust.der"), new byte[] {1});
        var manifest = directory.resolve("release.json");
        var home = WorkerDatasetReleaseDeployment.requireProtectedInputDirectory(trust, manifest);
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.awaitManifest(manifest, home,
                java.time.Duration.ZERO)).hasMessageContaining("Timed out");
        var staging = Files.writeString(directory.resolve("pending"), "not authorization");
        Files.createSymbolicLink(manifest, staging);
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.awaitManifest(manifest, home,
                java.time.Duration.ZERO)).hasMessageContaining("non-owner-controlled");
        Files.delete(manifest);
        Files.move(staging, manifest, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        // File appearance only unblocks the wait. It has not passed signed-role verification.
        WorkerDatasetReleaseDeployment.awaitManifest(manifest, home, java.time.Duration.ZERO);
    }

    @Test
    void noStagedFlagDoesNotTouchTheAdmissionOwner() throws Exception {
        var roles = WorkerDatasetReleaseDeployment.loadForStartup(new String[0], () -> {
            throw new AssertionError("Ordinary startup must not prepare an early admission identity");
        });
        assertThat(roles.lanceSelected()).isEmpty();
    }

    @Test
    void phasedStartupRequiresTheExplicitIndependentlySignedRole(@TempDir Path root) throws Exception {
        String flag = "--dataset-await-signed-release";
        String mixedFlag = flag + "=ICEBERG_RETAINED_MIXED_READ";
        var lance = TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ;
        var mixed = TrustedReleaseRole.ICEBERG_RETAINED_MIXED_READ;
        assertThat(WorkerDatasetReleaseDeployment.stagedRole(new String[] {flag})).contains(lance);
        assertThat(WorkerDatasetReleaseDeployment.stagedRole(new String[] {mixedFlag})).contains(mixed);
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.stagedRole(new String[] {flag, mixedFlag}))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.stagedRole(
                new String[] {flag + "=ICEBERG_RETAINED_EQUALITY_READ"})).isInstanceOf(IllegalArgumentException.class);
        var signed = TrustedOfficialIndexWorkerReleaseTest.signed(root, mixed,
                Set.of("ICEBERG112:MIXED_READ_V2:" + "a".repeat(64)));
        var verified = new WorkerDatasetReleaseDeployment.Roles(Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(signed), Optional.empty(), Optional.empty());
        WorkerDatasetReleaseDeployment.requireStagedRole(verified, mixed);
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.requireStagedRole(verified, lance))
                .hasMessageContaining("lacks the signed selected OSS role");
        var ordinary = WorkerDatasetReleaseDeployment.loadForStartup(new String[0], () -> {
            throw new AssertionError("Ordinary startup must not prepare an admission identity");
        });
        assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.requireStagedRole(ordinary, mixed))
                .hasMessageContaining("lacks the signed Iceberg mixed READ role");
    }

    @Test
    void partialFinalizerFlagsRemainClosed() throws Exception {
        var config = org.pangrova.config.PangrovaConfiguration.fromYaml(java.util.Map.of());
        assertThat(LanceFinalizationReleaseDeployment.loadConfigured(new String[0], config)).isEmpty();
        assertThatThrownBy(() -> LanceFinalizationReleaseDeployment.loadConfigured(new String[]{
                LanceFinalizationReleaseDeployment.TRUST, "/fixture/key.der"}, config))
                .hasMessageContaining("role proof and original Coordinator leaf");
    }

    @Test
    void independentlySignedBtreeRolesDoNotBorrowOrdinaryStageSpill(@TempDir Path root) throws Exception {
        var ordinarySpill = Files.createDirectory(root.resolve("ordinary"));
        var indexedSpill = Files.createDirectory(root.resolve("indexed"));
        var producer = indexedFinalizer(root, TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER);
        var observer = indexedFinalizer(root, TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER);
        var stageOnly = org.pangrova.config.PangrovaConfiguration.fromYaml(Map.of(
                "worker.compaction.stage.directory", ordinarySpill.toString(),
                "worker.compaction.stage.max-spool-bytes", "4096"));
        assertThatThrownBy(() -> producer.bindInstalledCatalog(2, stageOnly))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("own spill directory");

        var indexed = org.pangrova.config.PangrovaConfiguration.fromYaml(Map.of(
                "worker.compaction.lance-indexed-finalizer.spill-directory", indexedSpill.toString(),
                "worker.compaction.lance-indexed-finalizer.spill-bytes", "2048"));
        var bound = producer.bindInstalledCatalog(2, indexed);
        assertThat(bound.release().qualification().indexed()).isTrue();
        assertThat(bound.maxConcurrent()).isEqualTo(2);
        assertThat(bound.indexedSpill()).hasValueSatisfying(spill -> {
            assertThat(spill.directory()).isEqualTo(indexedSpill);
            assertThat(spill.capacityBytes()).isEqualTo(2048);
        });
        assertThat(observer.bindInstalledCatalog(2, indexed).indexedSpill()).isEmpty();
    }

    private static LanceFinalizationReleaseDeployment.Accepted indexedFinalizer(Path root, TrustedReleaseRole role)
            throws Exception {
        var roleDirectory = Files.createDirectory(root.resolve(role.name()));
        var signed = TrustedOfficialIndexWorkerReleaseTest.signed(roleDirectory, role, Set.of(
                org.pangrova.protocol.catalog.LanceFinalizationQualification.BTREE_S3_COHORT));
        return new LanceFinalizationReleaseDeployment.Accepted(
                new TrustedLanceFinalizationWorkerRelease(signed), "a".repeat(64));
    }

    private static Stream<Arguments> releaseCases() {
        return Stream.concat(Stream.of(TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ,
                        TrustedReleaseRole.PAIMON_OSS_LOGICAL_READ, TrustedReleaseRole.PAIMON_SNAPSHOT_HISTORY,
                        TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER, TrustedReleaseRole.ICEBERG_RETAINED_EQUALITY_READ,
                        TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER, TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER)
                .map(role -> Arguments.of(role, false)), Stream.of(
                        Arguments.of(TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER, true),
                        Arguments.of(TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER, true)));
    }

    @ParameterizedTest
    @MethodSource("releaseCases")
    void childJvmBindsSignedDeploymentToItsPackagedEntrypoint(
            TrustedReleaseRole role, boolean indexed, @TempDir Path directory) throws Exception {
        var worker = packageWorkerEntrypoint(directory);
        var coordinator = Files.writeString(directory.resolve("coordinator.jar"), "fixture coordinator");
        var nativeLibrary = Files.writeString(directory.resolve("native"), "fixture native");
        var inventory = Files.writeString(directory.resolve("inventory"), "fixture inventory");
        var report = Files.writeString(directory.resolve("report"), "fixture independent acceptance");
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "worker-fixture",
                "linux-x86_64", "9", "1");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeLibrary), digest(inventory));
        String cohort = switch (role) {
            case LANCE_OSS_SELECTED_PARTITION_READ -> "LANCE:OSS:SELECTED_PARTITION_V1:" + "a".repeat(64);
            case PAIMON_OSS_LOGICAL_READ -> "PAIMON211:OSS:FIXED_PK_LOGICAL_V1:" + "a".repeat(64);
            case PAIMON_SNAPSHOT_HISTORY -> "PAIMON211:S3:ACCEPTED_HISTORY_V2:" + "a".repeat(64);
            case ICEBERG_RETAINED_EQUALITY_READ -> "ICEBERG112:EQUALITY_READ_V1:" + "a".repeat(64);
            case ICEBERG_RETAINED_MIXED_READ -> "ICEBERG112:MIXED_READ_V2:" + "a".repeat(64);
            case LANCE_COMPACT_RECORDED_PLANNER -> LanceRecordedPlanningQualification.COHORT;
            case LANCE_COMPACT_FINAL_PRODUCER, LANCE_COMPACT_FINAL_OBSERVER ->
                indexed ? org.pangrova.protocol.catalog.LanceFinalizationQualification.BTREE_S3_COHORT
                        : org.pangrova.protocol.catalog.LanceFinalizationQualification.COHORT;
            default -> throw new AssertionError(role);
        };
        var acceptance = new TrustedReleaseEvidence.Acceptance(role, release, artifacts, "worker-fixture",
                digest(report), Set.of(cohort));
        var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var signing = Signature.getInstance("Ed25519");
        signing.initSign(key.getPrivate());
        signing.update(acceptance.canonicalPayload());
        var keyPath = Files.write(directory.resolve("key.der"), key.getPublic().getEncoded());
        var proof = Map.of("acceptance", acceptance, "report", report.toString(),
                "signature", Base64.getEncoder().encodeToString(signing.sign()));
        var bundle = Map.of("version", 1, "release", release, "workerArtifact", worker.toString(),
                "nativeLibrary", nativeLibrary.toString(), "registeredWorkerInventory", inventory.toString(),
                "proofs", List.of(proof));
        var manifest = Files.write(directory.resolve("dataset.json"),
                JsonMapperFactory.create().writeValueAsBytes(bundle));

        if (role != TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER) {
            assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedRoleDeployment.verifiedLancePlanner(
                    keyPath, manifest, coordinator, worker)).hasMessageContaining("Unexpected or repeated");
        }

        var log = directory.resolve("worker-verifier.log");
        var java = Path.of(System.getProperty("java.home"), "bin", "java");
        boolean planner = role == TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER;
        boolean finalizer = role == TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER
                || role == TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER;
        if (!finalizer) {
            assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedRoleDeployment
                    .verifiedLanceFinalizationWorker(keyPath, manifest, coordinator, worker))
                    .hasMessageContaining("Unexpected or repeated");
        }
        try (var ca = planner || finalizer ? new TestTlsAuthority(directory) : null) {
            var command = new ArrayList<>(List.of(java.toString(), "-cp",
                    worker + File.pathSeparator + System.getProperty("java.class.path"), StartupProbe.class.getName()));
            if (planner) {
                var peer = ca.issue("coordinator", "coordinator.example", false);
                command.addAll(List.of(LancePlanningReleaseDeployment.TRUST, keyPath.toString(),
                        LancePlanningReleaseDeployment.MANIFEST, manifest.toString(),
                        LancePlanningReleaseDeployment.COORDINATOR, coordinator.toString(),
                        LancePlanningReleaseDeployment.PEER, peer.certificateChain().toString()));
            } else if (finalizer) {
                var peer = ca.issue("coordinator", "coordinator.example", false);
                command.addAll(List.of(LanceFinalizationReleaseDeployment.TRUST, keyPath.toString(),
                        LanceFinalizationReleaseDeployment.MANIFEST, manifest.toString(),
                        LanceFinalizationReleaseDeployment.COORDINATOR, coordinator.toString(),
                        LanceFinalizationReleaseDeployment.PEER, peer.certificateChain().toString()));
            } else {
                command.addAll(List.of("--dataset-trust-key", keyPath.toString(), "--dataset-release",
                        manifest.toString(), "--dataset-coordinator-artifact", coordinator.toString()));
            }
            var verifiedRole = directory.resolve("verified-role.txt");
            var processBuilder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
            processBuilder.environment().put("PANGROVA_FIXTURE_VERIFIED_ROLE", verifiedRole.toString());
            if (finalizer) configureChildFinalizer(processBuilder, directory, ca.root(), role, indexed);
            var process = processBuilder.start();
            try {
                assertThat(process.waitFor(30, TimeUnit.SECONDS)).as("Worker verifier should exit").isTrue();
                assertThat(process.exitValue()).as(Files.readString(log)).isZero();
                assertThat(Files.readAllLines(verifiedRole)).containsExactly(role.name());
            } finally {
                if (process.isAlive()) process.destroyForcibly();
            }
            if (finalizer) {
                var other = role == TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER
                        ? TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER
                        : TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER;
                var second = new TrustedReleaseEvidence.Acceptance(other, release, artifacts, "other-worker-fixture",
                        digest(report), Set.of(cohort));
                signing.initSign(key.getPrivate());
                signing.update(second.canonicalPayload());
                var mixed = new java.util.HashMap<String, Object>(bundle);
                mixed.put("proofs", List.of(proof, Map.of("acceptance", second, "report", report.toString(),
                        "signature", Base64.getEncoder().encodeToString(signing.sign()))));
                Files.write(manifest, JsonMapperFactory.create().writeValueAsBytes(mixed));
                assertThatThrownBy(() -> org.pangrova.server.bootstrap.VerifiedRoleDeployment
                        .verifiedLanceFinalizationWorker(keyPath, manifest, coordinator, worker))
                        .hasMessageContaining("exactly one producer or independent observer");
            }
        }
    }

    private static void configureChildFinalizer(ProcessBuilder process, Path directory, Path rootCa,
            TrustedReleaseRole role, boolean indexed) throws IOException {
        process.environment().put("PANGROVA_FIXTURE_STAGE_DIRECTORY", directory.toString());
        process.environment().put("PANGROVA_FIXTURE_STAGE_ROOT", rootCa.toString());
        if (!indexed) return;
        process.environment().put("PANGROVA_FIXTURE_INDEXED_FINALIZER", "true");
        if (role == TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER) {
            var spill = Files.createDirectory(directory.resolve("indexed-producer-spill"));
            process.environment().put("PANGROVA_FIXTURE_INDEXED_SPILL", spill.toString());
        }
    }

    private static Path packageWorkerEntrypoint(Path directory) throws IOException {
        var worker = directory.resolve("worker.jar");
        String path = PangrovaWorkerMain.class.getName().replace('.', '/') + ".class";
        try (var output = new JarOutputStream(Files.newOutputStream(worker));
                var source = PangrovaWorkerMain.class.getClassLoader().getResourceAsStream(path)) {
            if (source == null) throw new IOException("Worker entrypoint class is unavailable");
            output.putNextEntry(new JarEntry(path));
            source.transferTo(output);
            output.closeEntry();
        }
        return worker;
    }

    private static String digest(Path file) throws IOException {
        return Sha256Digests.sha256Hex(Files.readAllBytes(file));
    }

    /** Child process entrypoint that verifies the proof without starting services. */
    public static final class StartupProbe {
        private StartupProbe() {}

        /** Runs only the packaged Worker deployment verifier. */
        public static void main(String[] args) throws Exception {
            var verified = new ArrayList<String>();
            var planner = LancePlanningReleaseDeployment.load(args);
            planner.ifPresent(proof -> verified.add(proof.role().verified().acceptance().role().name()));
            var config = org.pangrova.config.PangrovaConfiguration.fromYaml(stageConfiguration());
            var finalizer = LanceFinalizationReleaseDeployment.loadConfigured(args, config);
            finalizer.ifPresent(role -> {
                if (role.maxConcurrent() != 2) throw new IllegalStateException("Expected the original stage limit");
                boolean indexed = "true".equals(System.getenv("PANGROVA_FIXTURE_INDEXED_FINALIZER"));
                if (role.release().qualification().indexed() != indexed) {
                    throw new IllegalStateException("The packaged Worker changed its original signed finalization cohort");
                }
                var spill = System.getenv("PANGROVA_FIXTURE_INDEXED_SPILL");
                if (spill == null ? role.indexedSpill().isPresent()
                        : !role.indexedSpill().map(value -> value.directory().equals(Path.of(spill))
                                && value.capacityBytes() == 2048).orElse(false)) {
                    throw new IllegalStateException("The packaged Worker changed its original producer spill grant");
                }
                verified.add(role.release().verified().acceptance().role().name());
            });
            var roles = WorkerDatasetReleaseDeployment.load(args);
            if (roles.lanceSelected().isPresent()) {
                // A valid signed proof alone is not enough to enable the actual startup path.
                assertThatThrownBy(() -> WorkerDatasetReleaseDeployment.loadForStartup(args, () -> {
                    throw new AssertionError("A pre-existing release must not reserve an incarnation");
                })).isInstanceOf(IOException.class).hasMessageContaining("freshly signed incarnation release");
                verified.add(roles.lanceSelected().orElseThrow().acceptance().role().name());
            }
            roles.paimonLogical().ifPresent(proof -> verified.add(proof.acceptance().role().name()));
            roles.icebergEqualityRead().ifPresent(proof -> {
                PangrovaWorkerMain.icebergEqualityReadQualification(proof);
                verified.add(proof.acceptance().role().name());
            });
            roles.paimonSnapshotHistory().ifPresent(proof -> {
                PangrovaWorkerMain.paimonSnapshotHistoryQualification(proof);
                verified.add(proof.acceptance().role().name());
            });
            Files.write(Path.of(System.getenv("PANGROVA_FIXTURE_VERIFIED_ROLE")), verified);
        }

        private static Map<String, String> stageConfiguration() throws IOException {
            var configured = System.getenv("PANGROVA_FIXTURE_STAGE_DIRECTORY");
            if (configured == null) return Map.of();
            var directory = Path.of(configured);
            var credential = Files.writeString(directory.resolve("startup-probe-credential"), "probe only");
            var settings = new java.util.HashMap<>(Map.of("worker.compaction.stage.enabled", "true",
                    "worker.compaction.stage.control-origin", "https://coordinator.example:8443",
                    "worker.compaction.stage.root-ca", System.getenv("PANGROVA_FIXTURE_STAGE_ROOT"),
                    "worker.compaction.stage.peer-credential-file", credential.toString(),
                    "worker.compaction.stage.directory", directory.toString(),
                    "worker.compaction.stage.max-concurrent", "2"));
            var spill = System.getenv("PANGROVA_FIXTURE_INDEXED_SPILL");
            if (spill != null) {
                settings.put("worker.compaction.lance-indexed-finalizer.spill-directory", spill);
                settings.put("worker.compaction.lance-indexed-finalizer.spill-bytes", "2048");
            }
            return settings;
        }
    }
}
