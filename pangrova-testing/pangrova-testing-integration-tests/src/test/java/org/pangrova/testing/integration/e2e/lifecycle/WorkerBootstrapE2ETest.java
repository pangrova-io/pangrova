package org.pangrova.testing.integration.e2e.lifecycle;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.TestProjectPaths;

import javax.tools.ToolProvider;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Each trial starts an actual Coordinator before a Native Worker, then follows the same
 * incarnation through Ready and retirement on a separately launched Rust MetaServer.
 * The isolated process owns the JNI runtime, mTLS identities and versioned MinIO bucket.
 */
@Tag("native-required")
@Tag("native-runtime-owner")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@ResourceLock("pangrova-packaged-native-runtime")
class WorkerBootstrapE2ETest extends ContainerTestBase {
    private static final Path ROOT = TestProjectPaths.findProjectRoot();
    private String lifecycleClasspath;

    @BeforeAll
    void assembleLifecycleProbe(@TempDir Path classes) {
        // Reuse the reactor's own test outputs without introducing client-to-server dependencies.
        var runtime = new ArrayList<String>();
        runtime.add(classes.toString());
        runtime.add(System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
        for (String module : List.of("pangrova-metastore/pangrova-metastore-client",
                "pangrova-server/pangrova-server-coordinator", "pangrova-coordination/pangrova-coordination-control",
                "pangrova-filesystem/pangrova-filesystem-s3")) {
            var fixtures = ROOT.resolve(module).resolve("target/test-classes");
            assertThat(fixtures).as("Same-revision reactor fixtures for %s", module).isDirectory();
            runtime.add(fixtures.toString());
        }
        lifecycleClasspath = String.join(File.pathSeparator, runtime);
        var source = ROOT.resolve(".pangrova/metastore-v17/qualification/query-host");
        int result = ToolProvider.getSystemJavaCompiler().run(null, null, null,
                "-proc:none", "--release", "17", "-encoding", "UTF-8", "-cp", lifecycleClasspath,
                "-d", classes.toString(), source.resolve("LiveWorkerProcess.java").toString(),
                source.resolve("WorkerLifecycleQualification.java").toString());
        assertThat(result).as("Worker lifecycle probe compilation").isZero();
    }

    @Test
    void workerRegistersWithRealCoordinator(@TempDir Path work) throws Exception {
        verifyLifecycle("coord-e2e-reg", "worker-e2e-reg", work);
    }

    @Test
    void workerShutdownDeregistersFromCoordinator(@TempDir Path work) throws Exception {
        verifyLifecycle("coord-e2e-dereg", "worker-e2e-dereg", work);
    }

    @Test
    void workerBootstrapFullLifecycleWithRealCoordinator(@TempDir Path work) throws Exception {
        verifyLifecycle("coord-e2e-lc", "worker-e2e-lc", work);
    }

    @Test
    void bootstrapStartsAndStopsCleanlyForDistinctWorkerIds(@TempDir Path work) throws Exception {
        for (int trial = 0; trial < 5; trial++) {
            verifyLifecycle("coord-property-" + trial, "wec-" + UUID.randomUUID(),
                    Files.createDirectory(work.resolve("trial-" + trial)));
        }
    }

    @Test
    void workerBootstrapStartsWithExecutionEngine(@TempDir Path work) throws Exception {
        verifyLifecycle("coord-engine", "wec-engine-test", work);
    }

    private void verifyLifecycle(String coordinator, String worker, Path work) throws Exception {
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "--add-opens=java.base/java.util=ALL-UNNAMED",
                "-Xmx1g", "-Djava.io.tmpdir=" + work));
        var binary = System.getProperty("pangrova.meta.server.bin");
        if (binary != null) command.add("-Dpangrova.meta.server.bin=" + Path.of(binary).toAbsolutePath());
        command.addAll(List.of("-cp", lifecycleClasspath, "org.pangrova.metastore.client.WorkerLifecycleQualification",
                Files.createDirectory(work.resolve("authority")).toString(), coordinator, worker));
        var log = work.resolve("lifecycle.log");
        var builder = new ProcessBuilder(command).directory(ROOT.toFile()).redirectErrorStream(true)
                .redirectOutput(log.toFile());
        builder.environment().put("PANGROVA_REQUIRE_META_INTEROP", "1");
        var process = builder.start();
        try {
            assertThat(process.waitFor(5, TimeUnit.MINUTES)).as("Worker lifecycle deadline for %s", worker).isTrue();
            var output = Files.readString(log);
            assertThat(process.exitValue()).withFailMessage(() -> output).isZero();
            assertThat(output).contains("PASS Worker lifecycle " + coordinator + " " + worker)
                    .doesNotContain("finalizeS3FileSystem() was not called", "SIGSEGV");
        } finally {
            if (process.isAlive()) {
                process.descendants().forEach(ProcessHandle::destroy);
                process.destroyForcibly().waitFor();
            }
        }
    }
}
