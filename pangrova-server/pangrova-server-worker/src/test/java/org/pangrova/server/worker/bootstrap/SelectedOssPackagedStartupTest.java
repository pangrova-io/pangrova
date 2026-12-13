package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises the standalone proof loader using the Worker entrypoint's actual child-JVM code source. */
class SelectedOssPackagedStartupTest {
    @ParameterizedTest
    @EnumSource(value = TrustedReleaseRole.class, names = {
            "LANCE_OSS_SELECTED_PARTITION_READ", "PAIMON_OSS_LOGICAL_READ"})
    void childJvmBindsSignedDeploymentToItsPackagedEntrypoint(TrustedReleaseRole role, @TempDir Path directory)
            throws Exception {
        var worker = packageWorkerEntrypoint(directory);
        var coordinator = Files.writeString(directory.resolve("coordinator.jar"), "fixture coordinator");
        var nativeLibrary = Files.writeString(directory.resolve("native"), "fixture native");
        var inventory = Files.writeString(directory.resolve("inventory"), "fixture inventory");
        var report = Files.writeString(directory.resolve("report"), "fixture independent acceptance");
        var release = new TrustedReleaseEvidence.Release("f".repeat(40), "worker-fixture",
                "linux-x86_64", "9", "1");
        var artifacts = new TrustedReleaseEvidence.Artifacts(digest(coordinator), digest(worker),
                digest(nativeLibrary), digest(inventory));
        String prefix = role == TrustedReleaseRole.LANCE_OSS_SELECTED_PARTITION_READ
                ? "LANCE:OSS:SELECTED_PARTITION_V1:" : "PAIMON211:OSS:FIXED_PK_LOGICAL_V1:";
        var acceptance = new TrustedReleaseEvidence.Acceptance(role, release, artifacts, "worker-fixture",
                digest(report), Set.of(prefix + "a".repeat(64)));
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

        var log = directory.resolve("worker-verifier.log");
        var java = Path.of(System.getProperty("java.home"), "bin", "java");
        var process = new ProcessBuilder(java.toString(), "-cp",
                worker + File.pathSeparator + System.getProperty("java.class.path"), StartupProbe.class.getName(),
                "--dataset-trust-key", keyPath.toString(), "--dataset-release", manifest.toString(),
                "--dataset-coordinator-artifact", coordinator.toString()).redirectErrorStream(true)
                .redirectOutput(log.toFile()).start();
        try {
            assertThat(process.waitFor(30, TimeUnit.SECONDS)).as("Worker verifier should exit").isTrue();
            assertThat(process.exitValue()).as(Files.readString(log)).isZero();
            assertThat(Files.readAllLines(log).stream().filter(line -> line.startsWith("VERIFIED_ROLE=")))
                    .containsExactly("VERIFIED_ROLE=" + role.name());
        } finally {
            if (process.isAlive()) process.destroyForcibly();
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
            var roles = OssDatasetReleaseDeployment.load(args);
            roles.lanceSelected().ifPresent(proof -> System.out.println("VERIFIED_ROLE=" + proof.acceptance().role()));
            roles.paimonLogical().ifPresent(proof -> System.out.println("VERIFIED_ROLE=" + proof.acceptance().role()));
        }
    }
}
