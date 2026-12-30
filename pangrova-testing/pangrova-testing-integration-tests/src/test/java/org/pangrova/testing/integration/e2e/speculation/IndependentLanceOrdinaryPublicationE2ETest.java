package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.integration.catalog.OrdinaryPublicationNativeQualification;
import org.pangrova.testing.integration.catalog.S3OrdinaryPublicationNativeQualification;
import org.pangrova.testing.testkit.E2ETest;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Same-source OSS-linked classifier only. Tests original private issuance, not publicly enabled SQL or real cloud. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentLanceOrdinaryPublicationE2ETest {
    private static final int MAX_SCALAR_EVIDENCE_LINES = 64;
    @Test void actualOriginalTaskFeedsAnOfficialCandidateFromBothImmutableVersions(@TempDir Path directory)
            throws Exception {
        run(directory, "nonempty");
    }

    @Test void actualEmptyTasksRetainNoDataAndPreserveOriginalAppendHistory(@TempDir Path directory)
            throws Exception {
        run(directory, "empty");
    }

    @Test void actualBoundedNativeRosterPublishesMultipleFilesThroughBothGenerations(@TempDir Path directory)
            throws Exception {
        run(directory, "multi");
    }

    @Test void actualSkewedUtf8NullAndEmptyRowsPreserveBothGenerations(@TempDir Path directory) throws Exception {
        run(directory, "utf8");
    }

    @Test void actualS3OrdinaryNativeCreateAndAppendPreserveExactHistory(@TempDir Path directory) throws Exception {
        run(directory, "s3");
    }

    @Test void actualIndependentNativeWorkersBuildAndObserveOriginalScalarIndex(@TempDir Path directory)
            throws Exception {
        run(directory, "s3-index");
    }

    @Test void actualIndependentNativeWorkersBuildAndObserveThreeSdkAssignedScalarSegments(@TempDir Path directory)
            throws Exception {
        run(directory, "s3-index-sdk-three");
    }

    @Test void actualIndependentNativeWorkersReadPartialScalarCoverageWithoutMissingOriginalRows(
            @TempDir Path directory) throws Exception {
        run(directory, "s3-index-sdk-residual");
    }

    @Test void actualIndependentNativeWorkersBuildAndReadOriginalOfficialVectorIndex(@TempDir Path directory)
            throws Exception {
        run(directory, "s3-official-vector");
    }

    @Test void actualIndependentNativeWorkersBuildAndReadOriginalOfficialFullTextIndex(@TempDir Path directory)
            throws Exception {
        run(directory, "s3-official-text");
    }

    @Test void ordinaryOssScalarIndexUsesIndependentPackagedWorkers(@TempDir Path directory) throws Exception {
        assertThat(System.getProperty("pangrova.e2e.local.isolated-connector-candidate"))
                .as("OSS index requires the isolated OSS-linked Native classifier").isEqualTo("true");
        run(directory, "oss-index");
    }

    @Test void ordinaryOssStableMutationReadsAndWritesOnlyTheSignedTarget(@TempDir Path directory)
            throws Exception {
        assertThat(System.getProperty("pangrova.e2e.local.isolated-connector-candidate"))
                .as("OSS mutation requires the actual isolated OSS-linked Native classifier").isEqualTo("true");
        run(directory, "oss-stable-mutation");
    }

    @Test void ordinaryOssStableDeletionRetainsHistoryAndNeedsItsOwnGrant(@TempDir Path directory)
            throws Exception {
        assertThat(System.getProperty("pangrova.e2e.local.isolated-connector-candidate"))
                .as("OSS deletion requires the isolated OSS-linked Native classifier").isEqualTo("true");
        run(directory, "oss-stable-delete");
    }

    @Test void ordinaryOssCompactionUsesTwoPackagedNativeWorkers(@TempDir Path directory) throws Exception {
        assertThat(System.getProperty("pangrova.e2e.local.isolated-connector-candidate"))
                .as("Ordinary OSS compaction must execute against the isolated linked classifier")
                .isEqualTo("true");
        run(directory, "oss-compaction");
    }

    private static void run(Path directory, String scenario) throws Exception {
        directory = directory.toRealPath();
        var roles = LocalRuntimeArtifacts.fromRequiredProperties();
        String test = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var log = directory.resolve("ordinary-native-worker.log");
        boolean mutation = "oss-stable-mutation".equals(scenario) || "oss-stable-delete".equals(scenario);
        boolean scalar = "oss-index".equals(scenario);
        boolean s3 = "s3".equals(scenario);
        boolean packaged = "oss-compaction".equals(scenario) || mutation || scalar || s3;
        var command = new java.util.ArrayList<>(java.util.List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xms128m", "-Xmx768m", "-XX:MaxDirectMemorySize=256m", "-Dio.netty.maxDirectMemory=0",
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                "-cp", roles.workerClasspath() + File.pathSeparator + test));
        if (mutation || scalar) {
            command.add("-Dpangrova.e2e.lance.python=" + System.getProperty("pangrova.e2e.lance.python", "python3"));
        }
        if (packaged) {
            for (String property : java.util.List.of("pangrova.e2e.local.lib-dir", "pangrova.e2e.local.native-lib",
                    "pangrova.e2e.local.jar-manifest", "pangrova.e2e.local.isolated-connector-candidate",
                    "pangrova.e2e.dataset.test-source")) {
                command.add("-D" + property + "=" + java.util.Objects.requireNonNull(System.getProperty(property)));
            }
        }
        Class<?> launcher = s3 ? PackagedLanceS3Publication.class
                : packaged ? PackagedLanceOssCompactionQualification.class
                : scenario.startsWith("s3") ? S3OrdinaryPublicationNativeQualification.class
                        : OrdinaryPublicationNativeQualification.class;
        command.addAll(java.util.List.of(launcher.getName(), directory.toString(), roles.nativeSha256(),
                scenario, LocalRuntimeArtifacts.nativeEntry()));
        var child = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile());
        if (scenario.startsWith("s3")) {
            // Add this fixture issuer only to the isolated Worker and preserve TLS peer verification.
            child.environment().put("PANGROVA_NATIVE_S3_CA_BUNDLE", directory.resolve("s3-test-ca.pem").toString());
        } else {
            child.environment().put("PANGROVA_NATIVE_OSS_CA_BUNDLE", directory.resolve("oss-test-ca.pem").toString());
        }
        var process = child.start();
        try {
            assertThat(process.waitFor(packaged ? 16 : 8, TimeUnit.MINUTES)).as("linked original Worker completed").isTrue();
            if (scalar) {
                try (var lines = java.nio.file.Files.lines(log, StandardCharsets.UTF_8)) {
                    lines.filter(line -> line.contains(".IndependentLocalProcesses -- event=local_process_spawn ")
                            || line.contains(".OssScalarIndexQualification -- event=oss_scalar_index_"))
                            .limit(MAX_SCALAR_EVIDENCE_LINES).forEach(System.out::println);
                }
            }
            assertThat(process.exitValue()).withFailMessage(() -> {
                try (var input = new RandomAccessFile(log.toFile(), "r")) {
                    int size = (int) Math.min(24 * 1024L, input.length());
                    byte[] tail = new byte[size];
                    input.seek(input.length() - size);
                    input.readFully(tail);
                    return new String(tail, StandardCharsets.UTF_8);
                } catch (java.io.IOException failure) {
                    return "Worker diagnostics unavailable: " + failure;
                }
            }).isZero();
        } finally {
            if (process.isAlive()) {
                process.destroy();
                if (!process.waitFor(30, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    process.waitFor(30, TimeUnit.SECONDS);
                }
            }
        }
    }
}
