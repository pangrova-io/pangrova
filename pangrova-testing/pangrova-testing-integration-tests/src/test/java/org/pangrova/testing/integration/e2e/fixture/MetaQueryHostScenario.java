package org.pangrova.testing.integration.e2e.fixture;

import org.pangrova.testing.testkit.TestProjectPaths;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Run the same signed query host used by the release gates. The host owns its isolated Rust and Worker processes. */
public enum MetaQueryHostScenario {
    CATALOG_ALTER("--catalog-alter"),
    EMBEDDING("--embedding"),
    GENERATED_APPEND("--generated-append"),
    GENERATED_CREATE("--generated-create"),
    ICEBERG_CREATE("--iceberg-create"),
    INDEX("--index"),
    LANCE_QUALITY("--lance-quality"),
    LINEAGE("--lineage"),
    MAINTENANCE("--maintenance"),
    MATERIALIZATION("--materialization"),
    MATERIALIZATION_REFRESH("--materialization-refresh"),
    NATIVE_WORKER("--native-worker"),
    NATIVE_WORKER_LOST_REPLIES("--native-worker-lost-replies"),
    NATIVE_WORKER_UNRESOLVED("--native-worker-unresolved"),
    PAIMON_CREATE("--paimon-create"),
    PAIMON_EVOLVE("--paimon-evolve"),
    PEER_ROUTING("--peer-routing"),
    QUALITY("--quality"),
    QUALITY_WORKER("--quality-worker"),
    QUALITY_WRITE_ERROR("--quality-write-error"),
    QUALITY_WRITE_WARNING("--quality-write-warning"),
    QUERY_RECOVERY("--query-recovery"),
    SCHEDULED_QUALITY("--scheduled-quality"),
    SEMANTIC("--semantic"),
    SQL_SESSIONS("--sql-sessions"),
    STREAM("--stream"),
    STREAM_APPEND("--stream-append");

    private final String mode;

    MetaQueryHostScenario(String mode) {
        this.mode = mode;
    }

    public void verify(Path scratch, String... expected) throws IOException, InterruptedException {
        var command = TestProjectPaths.findProjectRoot()
                .resolve(".pangrova/metastore-v17/qualification/query-host/run.sh").toRealPath();
        var log = Files.createTempFile(scratch, "query-host", ".log");
        var builder = new ProcessBuilder("bash", command.toString(), mode)
                .redirectErrorStream(true).redirectOutput(log.toFile());
        builder.environment().put("JAVA_HOME", System.getProperty("java.home"));
        builder.environment().put("TMPDIR", scratch.toRealPath().toString());
        var binary = System.getProperty("pangrova.meta.server.bin");
        if (binary != null) builder.environment().put("META_SERVER_BIN", Path.of(binary).toRealPath().toString());
        var process = builder.start();
        try {
            assertThat(process.waitFor(12, TimeUnit.MINUTES)).as("Query host timed out. See %s", log).isTrue();
            assertThat(process.exitValue()).as("Query host %s failed. See %s", mode, log).isZero();
            try (var output = Files.lines(log)) {
                List<String> observations = output.filter(line -> line.startsWith("PASS ")).toList();
                assertThat(observations).as("Expected signed host observations in %s", log).contains(expected);
            }
        } finally {
            if (process.isAlive()) {
                var descendants = process.descendants().toList();
                process.destroy();
                for (var child : descendants) child.destroy();
                if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
                for (var child : descendants) if (child.isAlive()) child.destroyForcibly();
            }
        }
    }
}
