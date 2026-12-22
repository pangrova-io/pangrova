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
    void configuredLancePhysicalRewriteCannotStartWithoutItsExistingWorkerCertificate(@TempDir Path root)
            throws Exception {
        var credential = Files.writeString(root.resolve("worker-credential"), "original-stage-credential");
        var directory = Files.createDirectory(root.resolve("drafts"));
        try (var ca = new TestTlsAuthority(root)) {
            var values = new java.util.HashMap<>(stageSettings(credential, directory, ca.root()));
            values.put("worker.compaction.stage.roles", "lance-ordinary");
            var config = PangrovaConfiguration.fromYaml(values);
            var bootstrap = new WorkerBootstrap(PangrovaWorkerMain.buildBootstrapConfig(config),
                    new LoggingAuditEventWriter());
            try {
                bootstrap.installProductionCatalogRuntime();
                assertThatThrownBy(() -> WorkerCompactionRuntimeBootstrap.install(config, bootstrap))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("original Worker TLS identity");
            } finally {
                bootstrap.shutdown();
            }
        }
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

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void explicitStageRoleComposesBoundedResources(boolean mow, @TempDir Path root) throws Exception {
        var key = Files.writeString(root.resolve("worker-credential"), "fixture-specific-peer-credential");
        var directory = Files.createDirectory(root.resolve("drafts"));
        try (var ca = new TestTlsAuthority(root)) {
            var settings = new java.util.HashMap<>(stageSettings(key, directory, ca.root()));
            if (mow) settings.put("worker.compaction.stage.roles", "paimon-fixed-mow");
            var configuration = PangrovaConfiguration.fromYaml(settings);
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
        var deployment = new LanceFinalizationReleaseDeployment.Accepted(release, "a".repeat(64))
                .bindInstalledCatalog(1, PangrovaConfiguration.fromYaml(Map.of()));
        var roles = new PangrovaWorkerMain.QualifiedLanceCatalogRoles(Optional.empty(), Optional.empty(),
                Optional.of(deployment));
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

    @Test
    void qualifiedStageChannelPresentsTheExistingWorkerCertificate(@TempDir Path root) throws Exception {
        try (var ca = new TestTlsAuthority(root)) {
            var coordinator = ca.issue("coordinator", "localhost", false);
            var worker = ca.issue("registered-worker", "worker.example", false);
            var config = PangrovaConfiguration.fromYaml(Map.of(
                    "worker.transport.tls.enabled", "true",
                    "worker.transport.tls.certificate-chain-path", worker.certificateChain().toString(),
                    "worker.transport.tls.private-key-path", worker.privateKey().toString()));
            var tls = org.pangrova.transport.http.tls.PemMutualTls.context(
                    coordinator.certificateChain(), coordinator.privateKey(), ca.root());
            var server = com.sun.net.httpserver.HttpsServer.create(
                    new java.net.InetSocketAddress("127.0.0.1", 0), 1);
            server.setHttpsConfigurator(new com.sun.net.httpserver.HttpsConfigurator(tls) {
                @Override public void configure(com.sun.net.httpserver.HttpsParameters connection) {
                    var parameters = tls.getDefaultSSLParameters();
                    parameters.setNeedClientAuth(true);
                    connection.setSSLParameters(parameters);
                }
            });
            var peer = new java.util.concurrent.atomic.AtomicReference<java.security.cert.Certificate>();
            server.createContext("/stage", request -> {
                try {
                    var sslSession = ((com.sun.net.httpserver.HttpsExchange) request).getSSLSession();
                    peer.set(sslSession.getPeerCertificates()[0]);
                    request.sendResponseHeaders(204, -1);
                } finally {
                    request.close();
                }
            });
            server.start();
            try {
                var original = WorkerCompactionRuntimeBootstrap.stageTls(config, ca.root(), true);
                var client = java.net.http.HttpClient.newBuilder().sslContext(original).build();
                var request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(
                        "https://localhost:" + server.getAddress().getPort() + "/stage"))
                        .timeout(java.time.Duration.ofSeconds(5)).GET().build();
                assertThat(client.send(request, java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode())
                        .isEqualTo(204);
                try (var input = Files.newInputStream(worker.certificateChain())) {
                    assertThat(peer.get()).isEqualTo(java.security.cert.CertificateFactory.getInstance("X.509")
                            .generateCertificate(input));
                }
                assertThatThrownBy(() -> WorkerCompactionRuntimeBootstrap.stageTls(
                        PangrovaConfiguration.fromYaml(Map.of()), ca.root(), true))
                        .hasMessageContaining("original Worker TLS identity");
            } finally {
                server.stop(0);
            }
        }
    }

    private static LanceRecordedPlanningWorkerRole planner(Path root) throws Exception {
        var verified = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                org.pangrova.server.bootstrap.enums.TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER,
                Set.of(org.pangrova.protocol.catalog.LanceRecordedPlanningQualification.COHORT));
        return new LanceRecordedPlanningWorkerRole(new TrustedLanceRecordedPlanningWorkerRelease(verified),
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
