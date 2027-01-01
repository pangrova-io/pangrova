package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Run the original packaged Coordinator's read-only qualification program under the observer identity. */
final class NativeQualificationWitness {
    private NativeQualificationWitness() {}

    private record Artifact(String file, String scope, String key, String version, long length, String sha256) {
        static Artifact write(Path file, IndependentNativeQualification.Original original) throws IOException {
            var ref = original.revision();
            Files.write(file, original.body(), java.nio.file.StandardOpenOption.CREATE_NEW);
            return new Artifact(file.toString(), ref.scopeSha256(), ref.objectKey(), ref.versionId(), ref.sizeBytes(),
                    Sha256Digests.sha256Hex(original.body()));
        }
    }

    private record Request(int version, String step, String deadline, String localCertificateSha256,
            String administratorCertificateSha256, long administratorEnrollmentRevision, String policySha256,
            String exclusiveNamespaceSha256, Artifact policy, Artifact origin, long reservedAt, long physicalAt,
            long bytes, List<String> dataAliases) {}

    static long observe(IndependentLocalProcesses processes, String witness, String admin, long revision,
            String policySha, String exclusive, IndependentNativeQualification.Original policy,
            IndependentNativeQualification.Original origin, long reserved) throws Exception {
        Path config = processes.nativeObserverConfig().toRealPath();
        Path directory = Files.createTempDirectory(config.getParent(), "original-native-witness-").toRealPath();
        var signedPolicy = Artifact.write(directory.resolve("policy.bin"), policy);
        var signedOrigin = Artifact.write(directory.resolve("origin.bin"), origin);
        long prior = 0;
        for (String step : List.of("WITNESS_PHYSICAL", "WITNESS_ALLOCATION")) {
            var end = Instant.now().plusSeconds(45).truncatedTo(ChronoUnit.MICROS);
            var request = new Request(1, step, end.toString(), witness, admin, revision, policySha, exclusive,
                    signedPolicy, signedOrigin, reserved, prior, 128L * 1024 * 1024, List.of("iceberg"));
            var file = directory.resolve(step + ".json");
            JsonMapperFactory.shared().writeValue(file.toFile(), request);
            var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-Xmx256m", "--add-opens=java.base/java.nio=ALL-UNNAMED"));
            command.addAll(processes.nativeObserverJvmOptions());
            command.addAll(List.of("-cp", processes.nativeCoordinatorClasspath(),
                    "org.pangrova.server.coordinator.bootstrap.NativeFreshQualificationMain",
                    "--config", config.toString(), "--native-fresh-request", file.toString()));
            var sdk = new ArrayList<>(processes.nativeSdkArguments());
            for (String format : List.of("iceberg", "paimon")) {
                int path = sdk.indexOf("--" + format + "-write-drafts");
                if (path < 0 || path + 1 >= sdk.size()) throw new IOException("Missing original SDK deployment");
                sdk.set(path + 1, Files.createDirectory(directory.resolve(step + "-" + format)).toString());
            }
            command.addAll(sdk);
            var log = directory.resolve(step + ".log");
            var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
            builder.environment().keySet().removeIf(name -> name.startsWith("AWS_") || name.startsWith("MINIO_"));
            var child = builder.start();
            try {
                if (!child.waitFor(50, TimeUnit.SECONDS) || child.exitValue() != 0)
                    throw new IOException("Unconfirmed original witness. Inspect " + log);
            } finally {
                if (child.isAlive()) child.destroyForcibly();
            }
            String marker = step + " revision=";
            try (var lines = Files.lines(log)) {
                var matches = lines.filter(line -> line.startsWith(marker)).limit(2).toList();
                if (matches.size() != 1) throw new IOException("Missing or ambiguous witness receipt in " + log);
                long applied = Long.parseLong(matches.get(0).substring(marker.length()));
                if (applied <= Math.max(reserved, prior)) throw new IOException("Witness receipt did not advance");
                prior = applied;
            }
        }
        return prior;
    }
}
