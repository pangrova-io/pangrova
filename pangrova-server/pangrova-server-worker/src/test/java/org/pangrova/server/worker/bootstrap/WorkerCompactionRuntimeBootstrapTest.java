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
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerCompactionRuntimeBootstrapTest {
    @Test
    void ordinaryRoleDoesNotEnablePhysicalStageControl() {
        assertThat(WorkerCompactionRuntimeBootstrap.read(PangrovaConfiguration.fromYaml(Map.of()))).isEmpty();
    }

    @Test
    void signedRecordedPlannerCannotStartWithoutConfiguredStageControl(@TempDir Path root) throws Exception {
        var binding = planner(root);
        var configuration = PangrovaConfiguration.fromYaml(Map.of());
        var bootstrap = new WorkerBootstrap(PangrovaWorkerMain.buildBootstrapConfig(configuration),
                new LoggingAuditEventWriter());
        try {
            assertThatThrownBy(() -> WorkerCompactionRuntimeBootstrap.install(configuration, bootstrap,
                    Optional.of(binding))).isInstanceOf(IllegalStateException.class)
                    .hasMessage("Lance planning requires configured compaction stage control");
        } finally {
            bootstrap.shutdown();
        }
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

    @Test
    void verifiedPlannerUsesTheSameBoundedStageInstallation(@TempDir Path root) throws Exception {
        var key = Files.writeString(root.resolve("worker-credential"), "fixture-specific-peer-credential");
        var directory = Files.createDirectory(root.resolve("drafts"));
        try (var ca = new TestTlsAuthority(root)) {
            var identity = ca.issue("worker", "worker.example", false);
            var settings = new java.util.HashMap<>(stageSettings(key, directory, ca.root()));
            settings.put("worker.copy.task-tls-port", "8443");
            settings.put("worker.transport.tls.enabled", "true");
            settings.put("worker.transport.tls.certificate-chain-path", identity.certificateChain().toString());
            settings.put("worker.transport.tls.private-key-path", identity.privateKey().toString());
            settings.put("worker.transport.tls.root-ca-path", ca.root().toString());
            settings.put("worker.transport.tls.identity", "worker.example");
            var configuration = PangrovaConfiguration.fromYaml(settings);
            var bootstrap = new WorkerBootstrap(PangrovaWorkerMain.buildBootstrapConfig(configuration),
                    new LoggingAuditEventWriter());
            var binding = Optional.of(planner(root));
            try {
                bootstrap.installProductionCatalogRuntime();
                WorkerCompactionRuntimeBootstrap.install(configuration, bootstrap, binding);
                assertThatThrownBy(() -> WorkerCompactionRuntimeBootstrap.install(configuration, bootstrap, binding))
                        .isInstanceOf(IllegalStateException.class).hasMessage("Lance planner already installed");
            } finally {
                bootstrap.shutdown();
            }
        }
    }

    @Test
    void qualifiedFinalizationRequiresTheOriginalPrivateStageChannel(@TempDir Path root) throws Exception {
        var signed = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                org.pangrova.server.bootstrap.enums.TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER,
                Set.of(org.pangrova.protocol.catalog.LanceFinalizationQualification.COHORT));
        var release = new TrustedLanceFinalizationWorkerRelease(signed);
        var deployment = new org.pangrova.worker.bootstrap.ownership.WorkerLanceFinalizationDeployment(
                release.qualification(),
                (catalog, tenant) -> { throw new AssertionError("No authority lookup before startup"); },
                (cert, command) -> { throw new AssertionError("No invocation before startup"); }, 1);
        var roles = new PangrovaWorkerMain.QualifiedLanceCatalogRoles(Optional.empty(), Optional.empty(),
                Optional.of(new LanceFinalizationWorkerRole(release, deployment)));
        var config = PangrovaConfiguration.fromYaml(Map.of(
                "worker.coordinator-url", "https://coordinator.example",
                "worker.internal-auth-secret", "fixture-internal-secret-for-catalog-control"));
        var bootstrap = new WorkerBootstrap(PangrovaWorkerMain.buildBootstrapConfig(config),
                new LoggingAuditEventWriter());
        try {
            assertThatThrownBy(() -> PangrovaWorkerMain.installConfiguredRoles(config, bootstrap,
                    Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                    TrustedOfficialIndexWorkerRelease.unavailable(), Optional.empty(), Optional.empty(), roles))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Lance finalization requires configured compaction stage control");
        } finally {
            bootstrap.shutdown();
        }
    }

    private static LanceRecordedPlanningWorkerRole planner(Path root) throws Exception {
        var verified = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                org.pangrova.server.bootstrap.enums.TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER,
                Set.of(org.pangrova.protocol.catalog.LanceRecordedPlanningQualification.COHORT));
        return new LanceRecordedPlanningWorkerRole(new TrustedLanceRecordedPlanningWorkerRelease(verified),
                (catalog, revision) -> { throw new AssertionError("No authority lookup before startup"); },
                certificate -> { throw new AssertionError("No peer authentication before startup"); },
                () -> { throw new AssertionError("No Worker registration before startup"); });
    }

    private static PangrovaConfiguration configuration(Path key, Path directory, Path rootCa) {
        return PangrovaConfiguration.fromYaml(stageSettings(key, directory, rootCa));
    }

    private static Map<String, String> stageSettings(Path key, Path directory, Path rootCa) {
        return Map.ofEntries(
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
                Map.entry("worker.compaction.stage.queue-capacity", "3"));
    }
}
