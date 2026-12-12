package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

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
    void explicitWorkerRoleSelectionDoesNotGrantIcebergToExistingPaimonDeployment() {
        var key = org.pangrova.config.constants.WorkerOptions.COMPACTION_STAGE_ROLES;
        var original = PangrovaConfiguration.fromYaml(Map.of()).getString(key);
        assertThat(org.pangrova.worker.catalog.WorkerCompactionStageRole.selected(original))
                .extracting(org.pangrova.worker.catalog.WorkerCompactionStageRole::name).containsExactly("paimon");
        var ordinary = PangrovaConfiguration.fromYaml(Map.of("worker.compaction.stage.roles", "iceberg-ordinary"));
        assertThat(org.pangrova.worker.catalog.WorkerCompactionStageRole.selected(ordinary.getString(key)))
                .extracting(org.pangrova.worker.catalog.WorkerCompactionStageRole::name)
                .containsExactly("iceberg-ordinary");
        assertThat(WorkerCompactionRuntimeBootstrap.read(ordinary)).isEmpty();
    }

    @Test
    void explicitStageRoleRequiresItsOwnTrustRoots(@TempDir Path root) throws Exception {
        var key = Files.writeString(root.resolve("worker-credential"), "fixture-specific-peer-credential");
        var directory = Files.createDirectory(root.resolve("drafts"));
        try (var ca = new TestTlsAuthority(root)) {
            var configuration = configuration(key, directory, ca.root());
            var options = WorkerCompactionRuntimeBootstrap.read(configuration).orElseThrow();
            assertThat(options.origin().getHost()).isEqualTo("coordinator.example");
            assertThat(options.rootCa()).isEqualTo(ca.root());
            assertThat(options.credentialFile()).isEqualTo(key);
            assertThat(options.directory()).isEqualTo(directory);
            assertThat(options.fileLimit()).isEqualTo(4096);
            assertThat(options.spoolLimit()).isEqualTo(16384);
            assertThat(options.concurrent()).isEqualTo(2);
            assertThat(options.queue()).isEqualTo(3);
        }
    }

    @Test
    void settingsAcceptExactRepresentableResourceTotals(@TempDir Path root) throws Exception {
        var key = Files.writeString(root.resolve("worker-credential"), "fixture-specific-peer-credential");
        var directory = Files.createDirectory(root.resolve("drafts"));
        try (var ca = new TestTlsAuthority(root)) {
            var settings = new WorkerCompactionRuntimeBootstrap.Settings(
                    java.net.URI.create("https://coordinator.example"), ca.root(), key, directory,
                    4096, Long.MAX_VALUE / 3, 3, Integer.MAX_VALUE - 3);
            assertThat(Math.addExact(settings.concurrent(), settings.queue())).isEqualTo(Integer.MAX_VALUE);
            assertThat(Math.multiplyExact(settings.spoolLimit(), settings.concurrent()))
                    .isEqualTo(Long.MAX_VALUE - Long.MAX_VALUE % 3);
        }
    }

    @Test
    void explicitStageRoleComposesBoundedResources(@TempDir Path root) throws Exception {
        var key = Files.writeString(root.resolve("worker-credential"), "fixture-specific-peer-credential");
        var directory = Files.createDirectory(root.resolve("drafts"));
        try (var ca = new TestTlsAuthority(root)) {
            var configuration = configuration(key, directory, ca.root());
            // Install real plugin runtime, but do not start the Native engine or issue any provider request.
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

    private static PangrovaConfiguration configuration(Path key, Path directory, Path rootCa) {
        return PangrovaConfiguration.fromYaml(Map.ofEntries(
                Map.entry("worker.coordinator-url", "https://coordinator.example"),
                Map.entry("worker.internal-auth-secret", "fixture-internal-secret-for-catalog-control"),
                Map.entry("worker.compaction.stage.enabled", "true"),
                Map.entry("worker.compaction.stage.control-origin", "https://coordinator.example"),
                Map.entry("worker.compaction.stage.root-ca", rootCa.toString()),
                Map.entry("worker.compaction.stage.peer-credential-file", key.toString()),
                Map.entry("worker.compaction.stage.directory", directory.toString()),
                Map.entry("worker.compaction.stage.max-file-bytes", "4096"),
                Map.entry("worker.compaction.stage.max-spool-bytes", "16384"),
                Map.entry("worker.compaction.stage.max-concurrent", "2"),
                Map.entry("worker.compaction.stage.queue-capacity", "3")));
    }
}
