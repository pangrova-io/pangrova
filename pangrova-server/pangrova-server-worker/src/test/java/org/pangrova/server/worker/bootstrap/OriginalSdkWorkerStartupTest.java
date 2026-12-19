package org.pangrova.server.worker.bootstrap;

import org.pangrova.protocol.catalog.enums.OriginalSdkWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.security.audit.LoggingAuditEventWriter;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class OriginalSdkWorkerStartupTest {
    @Test
    void trustedSdkRolesUseTheSameRegisteredWorkerComposition(@TempDir Path root) throws Exception {
        Path plugins = Files.createDirectory(root.resolve("plugins"));
        Path paimonDrafts = Files.createDirectory(root.resolve("paimon-drafts"));
        Path icebergDrafts = Files.createDirectory(root.resolve("iceberg-drafts"));
        var scope = new org.pangrova.protocol.catalog.OriginalSdkWriteQualification(
                OriginalSdkWriter.PAIMON_211,
                java.util.Set.of("PAIMON211:ISSUED_WRITE_V1:" + "a".repeat(64)), "b".repeat(64));
        var paimon = Optional.of(new WorkerCatalogRuntime.OriginalPaimonRole(paimonDrafts, 4096, scope));
        var icebergScope = new org.pangrova.protocol.catalog.OriginalSdkWriteQualification(
                OriginalSdkWriter.ICEBERG_112,
                java.util.Set.of("ICEBERG112:ISSUED_WRITE_V1:" + "a".repeat(64)), "b".repeat(64));
        var iceberg = Optional.of(new WorkerCatalogRuntime.OriginalIcebergRole(icebergDrafts, 8192, icebergScope));
        try (var ca = new TestTlsAuthority(root)) {
            var identity = ca.issue("worker", "worker.example.test", false);
            var configuration = PangrovaConfiguration.fromYaml(Map.of(
                    "worker.coordinator-url", "https://coordinator.example.test",
                    "worker.internal-auth-secret", "fixture-internal-secret-for-catalog-control",
                    "connector.plugin-directory", plugins.toString(),
                    "worker.transport.tls.enabled", "true",
                    "worker.transport.tls.certificate-chain-path", identity.certificateChain().toString(),
                    "worker.transport.tls.private-key-path", identity.privateKey().toString(),
                    "worker.transport.tls.root-ca-path", ca.root().toString(),
                    "worker.transport.tls.identity", "worker.example.test",
                    "worker.task.file-custody.coordinator-tls-port", "18443"));
            // The role options travel through real startup composition. No task is admitted or
            // qualified by this test; registered transport and the official SDK are separate owners.
            verifyComposition(configuration, paimon, iceberg);
            verifyComposition(configuration, Optional.empty(), iceberg);
            verifyComposition(configuration, paimon, Optional.empty());
            verifyComposition(configuration, Optional.empty(), Optional.empty());
        }
    }

    private static void verifyComposition(PangrovaConfiguration configuration,
            Optional<WorkerCatalogRuntime.OriginalPaimonRole> paimon,
            Optional<WorkerCatalogRuntime.OriginalIcebergRole> iceberg) {
        var bootstrap = new WorkerBootstrap(PangrovaWorkerMain.buildBootstrapConfig(configuration),
                new LoggingAuditEventWriter());
        try {
            PangrovaWorkerMain.installConfiguredRoles(configuration, bootstrap, paimon, iceberg);
            assertThat(bootstrap.catalogResourceResolver()).isInstanceOf(WorkerCatalogRuntime.class);
        } finally {
            bootstrap.shutdown();
        }
        assertThat(bootstrap.catalogResourceResolver()).isNull();
    }
}
