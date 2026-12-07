package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerCompactionRuntimeBootstrapTest {
    @Test
    void ordinaryRoleDoesNotEnablePhysicalStageControl() {
        assertThat(WorkerCompactionRuntimeBootstrap.read(PangrovaConfiguration.fromYaml(Map.of()))).isEmpty();
    }

    @Test
    void explicitStageRoleComposesBoundedResources(@TempDir Path root) throws Exception {
        var key = Files.writeString(root.resolve("worker-credential"), "fixture-specific-peer-credential");
        var directory = Files.createDirectory(root.resolve("drafts"));
        var configuration = PangrovaConfiguration.fromYaml(Map.of(
                "worker.coordinator-url", "https://coordinator.example",
                "worker.internal-auth-secret", "fixture-internal-secret-for-catalog-control",
                "worker.compaction.stage.enabled", "true",
                "worker.compaction.stage.control-origin", "https://coordinator.example",
                "worker.compaction.stage.peer-credential-file", key.toString(),
                "worker.compaction.stage.directory", directory.toString(),
                "worker.compaction.stage.max-file-bytes", "4096",
                "worker.compaction.stage.max-spool-bytes", "16384",
                "worker.compaction.stage.max-concurrent", "2",
                "worker.compaction.stage.queue-capacity", "3"));
        var options = WorkerCompactionRuntimeBootstrap.read(configuration).orElseThrow();
        assertThat(options.origin().getHost()).isEqualTo("coordinator.example");
        assertThat(options.credentialFile()).isEqualTo(key);
        assertThat(options.directory()).isEqualTo(directory);
        assertThat(options.fileLimit()).isEqualTo(4096);
        assertThat(options.spoolLimit()).isEqualTo(16384);
        assertThat(options.concurrent()).isEqualTo(2);
        assertThat(options.queue()).isEqualTo(3);
        // Install only the JVM role configuration and real plugin runtime; do not start the
        // Native engine, register with a Coordinator, or issue any provider request.
        var bootstrap = new WorkerBootstrap(PangrovaWorkerMain.buildBootstrapConfig(configuration),
                new LoggingAuditEventWriter());
        try {
            bootstrap.installProductionCatalogRuntime();
            assertThat(bootstrap.catalogResourceResolver()).isInstanceOf(WorkerCatalogRuntime.class);
            WorkerCompactionRuntimeBootstrap.install(configuration, bootstrap);
        } finally {
            bootstrap.shutdown();
        }
        assertThat(bootstrap.catalogResourceResolver()).isNull();
    }
}
