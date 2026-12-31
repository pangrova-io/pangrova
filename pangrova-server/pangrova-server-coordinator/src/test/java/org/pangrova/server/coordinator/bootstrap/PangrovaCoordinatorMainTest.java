package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link PangrovaCoordinatorMain} config loading and CLI arg parsing.
 */
class PangrovaCoordinatorMainTest {
    private static final String READY = "meta.client.coordinator.enrollment-ready-directory";

    @Test
    void qualifiedLanceEmbeddingCannotReplaceANamedDeployment() {
        var configuration = PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.compaction.deployment-provider", "iceberg-static"));
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(configuration);

        assertThatThrownBy(() -> PangrovaCoordinatorMain.qualifiedLanceBootstrap(
                configuration, config, null, null))
                .hasMessageContaining("cannot also configure a provider");
    }

    @Test
    void buildBootstrapConfig_defaultsDisableTenancyWithoutSecurity() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of());
        CoordinatorBootstrapConfig result = PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.query().placementProvider()).isEqualTo("load-balanced");
        assertThat(result.core().metadataCache()).isNotNull();
        assertThat(result.governanceEnabled()).isTrue();
        assertThat(result.resilienceEnabled()).isTrue();
        assertThat(result.streamingEnabled()).isTrue();
        assertThat(result.tenantEnabled()).isFalse();
        assertThat(result.operationsEnabled()).isTrue();
        assertThat(result.observabilityEnabled()).isTrue();
        assertThat(result.securityEnabled()).isFalse();
    }

    @Test
    void embeddingCatalogRequiresAnExplicitOptIn() {
        assertThat(PangrovaCoordinatorMain.buildBootstrapConfig(
                PangrovaConfiguration.fromYaml(Map.of())).embeddingEnabled()).isFalse();
        var enabled = PangrovaCoordinatorMain.buildBootstrapConfig(
                PangrovaConfiguration.fromYaml(Map.of("embedding.enabled", "true")));
        assertThat(enabled.embeddingEnabled()).isTrue();
        assertThat(enabled.indexingEnabled()).isFalse();
        assertThat(enabled.getClass().getRecordComponents()).extracting(java.lang.reflect.RecordComponent::getName)
                .doesNotContain("metadataJdbcConfig");
        assertThat(enabled.core().metadataCache()).isNotNull();
    }

    @Test
    void buildBootstrapConfig_rejectsTenancyWithoutAuthentication() {
        PangrovaConfiguration noSecurity = PangrovaConfiguration.fromYaml(
                Map.of("tenant.enabled", "true"));
        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(noSecurity))
                .hasMessageContaining("requires security.enabled=true");

        PangrovaConfiguration noOpSecurity = PangrovaConfiguration.fromYaml(Map.of(
                "tenant.enabled", "true", "security.enabled", "true",
                "security.auth.type", "NOOP"));
        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(noOpSecurity))
                .hasMessageContaining("cannot use the NOOP authenticator");
    }

    @Test
    void buildBootstrapConfig_allowsTenancyWithAuthenticatedSecurity() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of(
                "tenant.enabled", "true", "security.enabled", "true",
                "security.auth.type", "OAUTH2",
                "security.auth.properties.issuer-uri", "http://127.0.0.1:9"));

        CoordinatorBootstrapConfig result = PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.tenantEnabled()).isTrue();
        assertThat(result.securityEnabled()).isTrue();
    }

    @Test
    void buildBootstrapConfig_usesDefaultCoordinatorIdAndPort() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of());
        CoordinatorBootstrapConfig result = PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.coordinatorId()).isEqualTo("coordinator-1");
        assertThat(result.httpPort()).isEqualTo(8080);
        assertThat(result.httpHost()).isEqualTo("0.0.0.0");
    }

    @Test
    void buildBootstrapConfig_respectsYamlOverrides() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.id", "my-coordinator",
                "coordinator.port", "9090",
                "coordinator.host", "127.0.0.1",
                "security.enabled", "true",
                "security.auth.type", "OAUTH2",
                "security.auth.properties.issuer-uri", "http://127.0.0.1:9"
        ));
        CoordinatorBootstrapConfig result = PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.coordinatorId()).isEqualTo("my-coordinator");
        assertThat(result.httpPort()).isEqualTo(9090);
        assertThat(result.httpHost()).isEqualTo("127.0.0.1");
        assertThat(result.securityEnabled()).isTrue();
        assertThat(result.core().metadataCache()).isNotNull();
    }

    @Test
    void buildBootstrapConfig_queryTimeoutFromDuration() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.query.timeout", "10m",
                "coordinator.query.placement-provider", "test-placement"
        ));
        CoordinatorBootstrapConfig result = PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.queryTimeoutSeconds()).isEqualTo(600);
        assertThat(result.query().placementProvider()).isEqualTo("test-placement");
    }

    @Test
    void buildBootstrapConfigConsumesTransportAddressPortAndBudgetWithoutTls() {
        var configured = PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.transport.port", "19091",
                "coordinator.transport.advertised-host", "coordinator.example.test",
                "coordinator.transport.allocator-limit-bytes", "16777216"));
        var result = PangrovaCoordinatorMain.buildBootstrapConfig(configured);
        assertThat(result.coordinatorTransportPort()).isEqualTo(19091);
        assertThat(result.coordinatorTransportAdvertisedHost()).isEqualTo("coordinator.example.test");
        assertThat(result.coordinatorTransportAllocatorLimitBytes()).isEqualTo(16777216);
        assertThat(result.shuffleTlsConfig()).isNull();
    }

    @Test
    void buildBootstrapConfigRejectsUnroutableAddressOrInvalidTransportBudget() {
        for (String value : java.util.List.of("0.0.0.0", "::", "*", " ")) {
            assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(
                    PangrovaConfiguration.fromYaml(Map.of("coordinator.transport.advertised-host", value))))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(
                Map.of("coordinator.transport.allocator-limit-bytes", "0"))))
                .hasMessageContaining("must be positive");
        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(
                Map.of("coordinator.transport.port", "65536"))))
                .hasMessageContaining("0..65535");
    }

    @Test
    void buildBootstrapConfigLoadsCompleteShuffleTlsMaterial() throws Exception {
        Path certificate = Path.of(getClass()
                .getResource("/tls/localhost-cert.pem").toURI());
        Path privateKey = Path.of(getClass()
                .getResource("/tls/localhost-key.pem").toURI());
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.transport.tls.enabled", "true",
                "coordinator.transport.tls.certificate-chain-path",
                certificate.toString(),
                "coordinator.transport.tls.private-key-path", privateKey.toString(),
                "coordinator.transport.tls.root-ca-path", certificate.toString(),
                "coordinator.shuffle.tls.server-identity", "localhost"));

        CoordinatorBootstrapConfig result =
                PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.shuffleTlsConfig()).isNotNull();
        assertThat(result.shuffleTlsConfig().serverIdentity()).isEqualTo("localhost");
    }

    @Test
    void buildBootstrapConfigRejectsIncompleteShuffleTlsMaterial() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.transport.tls.enabled", "true",
                "coordinator.transport.tls.root-ca-path", "/missing/ca.pem"));

        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(config))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("requires certificate");
    }

    @Test
    void buildBootstrapConfigRejectsTlsMaterialWhenTlsIsDisabled() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.transport.tls.root-ca-path", "/secrets/ca.pem"));

        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(config))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("tls.enabled=true");
    }

    @Test
    void loadPangrovaConfiguration_loadsClasspathDefaultsWhenNoConfigArg(@TempDir Path tempDir)
            throws IOException {
        PangrovaConfiguration config = ServerConfigurationLoader.load(new String[0], "coordinator.yml");

        assertThat(config).isNotNull();
        assertThat(config.toMap()).isNotEmpty();
    }

    @Test
    void loadPangrovaConfiguration_loadsFromCliYaml(@TempDir Path tempDir) throws IOException {
        Path yamlFile = tempDir.resolve("custom.yml");
        Files.writeString(yamlFile, "coordinator:\n  port: 9999\n");

        PangrovaConfiguration config = ServerConfigurationLoader.load(
                new String[]{"--config", yamlFile.toString()}, "coordinator.yml");

        assertThat(config.toMap()).containsEntry("coordinator.port", "9999");
    }

    @Test
    void buildBootstrapConfig_doesNotExposeAnyJdbcBackend() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of());
        CoordinatorBootstrapConfig result = PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.getClass().getRecordComponents()).extracting(java.lang.reflect.RecordComponent::getName)
                .doesNotContain("metadataJdbcConfig");
    }

    @Test
    void coordinatorRequiresAnExplicitMetaServerIdentity() {
        assertThatThrownBy(() -> configured(Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("meta.client.host");
    }

    @Test
    void coordinatorMetaConfigurationRequiresExplicitRootRouteAndCompleteValues(@TempDir Path directory)
            throws Exception {
        var hostOnly = PangrovaConfiguration.fromYaml(Map.of("meta.client.host", "localhost"));
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(hostOnly,
                PangrovaCoordinatorMain.buildBootstrapConfig(hostOnly)))
                .hasMessageContaining("meta.client.port");
        var partial = PangrovaConfiguration.fromYaml(Map.of("meta.client.scope-id", "04"));
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(partial,
                PangrovaCoordinatorMain.buildBootstrapConfig(partial)))
                .hasMessageContaining("Partial meta.client configuration requires meta.client.host");

        try (var tls = new TestTlsAuthority(directory)) {
            var coordinator = tls.issue("coordinator", "coordinator.example.test", false);
            var issuer = tls.issue("issuer", "issuer.example.test", false);
            var journal = tls.issue("journal", "journal.example.test", false);
            var taskWindow = tls.issue("task-window", "coordinator.example.test", false);
            var ready = Files.createDirectory(directory.resolve("ready")).toRealPath();
            var settings = metaConfig(tls.root(), coordinator, issuer, journal, taskWindow, ready);
            var missingIssuer = new HashMap<>(settings);
            missingIssuer.remove("meta.client.authentication-issuer.private-key");
            assertThatThrownBy(() -> configured(missingIssuer))
                    .hasMessageContaining("meta.client.authentication-issuer.private-key");
            var missingTaskWindow = new HashMap<>(settings);
            missingTaskWindow.remove("meta.client.task-window.private-key");
            assertThatThrownBy(() -> configured(missingTaskWindow))
                    .hasMessageContaining("meta.client.task-window.private-key");
            var sharedTaskWindow = new HashMap<>(settings);
            sharedTaskWindow.put("meta.client.task-window.certificate-chain",
                    coordinator.certificateChain().toString());
            assertThatThrownBy(() -> configured(sharedTaskWindow)).hasMessageContaining("public key is shared");
            var missingJournalRoute = new HashMap<>(settings);
            missingJournalRoute.remove("meta.query-journal-provider.storage.provider");
            assertThatThrownBy(() -> configured(missingJournalRoute))
                    .hasMessageContaining("meta.query-journal-provider.storage.provider");
            for (String role : java.util.List.of("catalog-config-provider", "source-frame-provider")) {
                var malformed = new HashMap<>(settings);
                String prefix = "meta." + role + ".storage.";
                malformed.put(prefix + "provider", "S3");
                assertThatThrownBy(() -> configured(malformed)).hasMessageContaining(prefix + "access-key-id");
            }
            var wrongScope = new HashMap<>(settings);
            wrongScope.put("meta.client.scope-id", scope("system/not-root/v1"));
            assertThatThrownBy(() -> configured(wrongScope))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("exact selected initial root route");

            var selected = MetaDeploymentSettings.selectCoordinator(PangrovaConfiguration.fromYaml(settings))
                    .orElseThrow();
            assertThat(selected.enrollmentReadyDirectory()).isEqualTo(ready);
            assertThat(selected.deployment().certificateChain()).isEqualTo(coordinator.certificateChain());
            try (var input = Files.newInputStream(coordinator.certificateChain())) {
                var leaf = CertificateFactory.getInstance("X.509").generateCertificate(input);
                assertThat(selected.leafSha256()).isEqualTo(Sha256Digests.sha256Hex(leaf.getEncoded()));
            }
            var bootstrap = configured(settings);
            try {
                assertThat(bootstrap.isStarted()).isFalse();
                assertThat(bootstrap.metaRuntime()).isNull();
                assertThatThrownBy(() -> bootstrap.configureMetaDeployment(selected))
                        .isInstanceOf(IllegalStateException.class);
            } finally {
                bootstrap.shutdown();
            }
            assertThatThrownBy(bootstrap::start).hasMessageContaining("one-shot");
        }
    }

    @Test
    void coordinatorEnrollmentRejectsMissingOrInvalidDirectoriesEvenWithAWorkerDirectory(@TempDir Path directory)
            throws Exception {
        try (var tls = new TestTlsAuthority(directory)) {
            var coordinator = tls.issue("coordinator", "coordinator.example.test", false);
            var taskWindow = tls.issue("task-window", "coordinator.example.test", false);
            var ready = Files.createDirectory(directory.resolve("worker-ready")).toRealPath();
            var alias = Files.createSymbolicLink(directory.resolve("alias"), ready);
            var values = new HashMap<>(metaConfig(tls.root(), coordinator, coordinator, coordinator,
                    taskWindow, ready));
            values.put("meta.client.worker.enrollment-ready-directory", ready.toString());
            values.remove(READY);
            assertThatThrownBy(() -> configured(values)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(READY);
            for (String invalid : List.of("", "  ", directory.resolve("missing").toString(),
                    coordinator.certificateChain().toString(), alias.toString())) {
                values.put(READY, invalid);
                assertThatThrownBy(() -> configured(values)).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining(READY);
            }
        }
    }

    @Test
    void catalogWriterRequiresADedicatedIdentityAndAnExplicitStorageRoute(@TempDir Path directory) throws Exception {
        String chain = "meta.client.catalog-config-provider.certificate-chain";
        String key = "meta.client.catalog-config-provider.private-key";
        assertThatThrownBy(() -> configured(Map.of(chain, "orphaned")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("meta.client.host");
        try (var tls = new TestTlsAuthority(directory)) {
            var coordinator = tls.issue("coordinator", "localhost", false);
            var issuer = tls.issue("issuer", "localhost", false);
            var journal = tls.issue("journal", "localhost", false);
            var writer = tls.issue("writer", "localhost", false);
            var taskWindow = tls.issue("task-window", "localhost", false);
            var ready = Files.createDirectory(directory.resolve("ready")).toRealPath();
            var settings = catalogWriterConfig(tls.root(), coordinator, issuer, journal, taskWindow,
                    writer, ready);
            var selected = MetaDeploymentSettings.selectCoordinator(PangrovaConfiguration.fromYaml(settings))
                    .orElseThrow().catalogConfigProvider().orElseThrow();
            assertThat(selected.certificateChain()).isEqualTo(writer.certificateChain());
            assertThat(selected.privateKey()).isEqualTo(writer.privateKey());
            assertThat(selected.toString()).doesNotContain(writer.privateKey().toString());
            configured(settings).shutdown();
            var readOnly = new HashMap<>(settings);
            readOnly.remove(chain);
            readOnly.remove(key);
            assertThat(MetaDeploymentSettings.selectCoordinator(PangrovaConfiguration.fromYaml(readOnly))
                    .orElseThrow().catalogConfigProvider()).isEmpty();
            configured(readOnly).shutdown();
            for (var conflict : List.of(Map.of("coordinator.role", "COMBINED"),
                    Map.of("coordinator.role", "MAINTENANCE"))) {
                var invalid = new HashMap<>(settings);
                invalid.putAll(conflict);
                assertThatThrownBy(() -> configured(invalid)).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("CatalogConfigProvider requires a dedicated Meta QUERY");
            }
            var noRoute = new HashMap<>(settings);
            noRoute.keySet().removeIf(name -> name.startsWith("meta.catalog-config-provider.storage."));
            assertThatThrownBy(() -> configured(noRoute)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("meta.catalog-config-provider.storage.");
            for (String absent : List.of(chain, key)) {
                var incomplete = new HashMap<>(settings);
                incomplete.remove(absent);
                assertThatThrownBy(() -> configured(incomplete)).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining(absent);
                incomplete.put(absent, " ");
                assertThatThrownBy(() -> configured(incomplete)).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining(absent);
            }
            for (var other : List.of(coordinator, issuer, journal, taskWindow)) {
                var reused = new HashMap<>(settings);
                Path copied = Files.createTempFile(directory, "copied", ".pem");
                Files.write(copied, Files.readAllBytes(other.certificateChain()));
                reused.put(chain, copied.toString());
                assertThatThrownBy(() -> configured(reused)).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("public key is shared");
                reused.put(chain, writer.certificateChain().toString());
                reused.put(key, other.privateKey().toString());
                assertThatThrownBy(() -> configured(reused)).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("private key is shared");
            }
        }
    }

    @Test
    void semanticProviderRequiresDistinctKeysAndExplicitSourceStorage(@TempDir Path directory) throws Exception {
        requireDistinctProvider(directory, false);
    }

    @Test
    void qualityResultRequiresDistinctKeysAndExplicitSourceStorage(@TempDir Path directory) throws Exception {
        requireDistinctProvider(directory, true);
    }

    private static void requireDistinctProvider(Path directory, boolean quality) throws Exception {
        String prefix = quality ? "meta.client.quality-result-provider." : "meta.client.semantic-definition-provider.";
        String chain = prefix + "certificate-chain";
        String key = prefix + "private-key";
        try (var tls = new TestTlsAuthority(directory)) {
            var coordinator = tls.issue("coordinator", "localhost", false);
            var issuer = tls.issue("issuer", "localhost", false);
            var journal = tls.issue("journal", "localhost", false);
            var catalog = tls.issue("catalog", "localhost", false);
            var writer = tls.issue(quality ? "results" : "semantic", "localhost", false);
            var worker = tls.issue("worker", "localhost", false);
            var taskWindow = tls.issue("task-window", "localhost", false);
            var settings = catalogWriterConfig(tls.root(), coordinator, issuer, journal, taskWindow, catalog,
                    Files.createDirectory(directory.resolve("ready")).toRealPath());
            settings.put(chain, writer.certificateChain().toString());
            settings.put(key, writer.privateKey().toString());
            settings.put("meta.client.worker.certificate-chain", worker.certificateChain().toString());
            settings.put("meta.client.worker.private-key", worker.privateKey().toString());
            assertThatThrownBy(() -> configured(settings)).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("meta.source-frame-provider.storage.");
            Map.copyOf(settings).forEach((name, value) -> {
                if (name.startsWith("meta.query-journal-provider.storage.")) {
                    settings.put(name.replace("query-journal-provider", "source-frame-provider"),
                            value.replace("query-journal", "source-frame"));
                }
            });
            configured(settings).shutdown();
            var selected = MetaDeploymentSettings.selectCoordinator(PangrovaConfiguration.fromYaml(settings))
                    .orElseThrow();
            var selection = (quality ? selected.qualityResultProvider() : selected.semanticDefinitionProvider())
                    .orElseThrow();
            if (quality) {
                var conflict = new HashMap<>(settings);
                conflict.put("meta.client.semantic-definition-provider.certificate-chain", settings.get(chain));
                conflict.put("meta.client.semantic-definition-provider.private-key", settings.get(key));
                assertThatThrownBy(() -> configured(conflict)).hasMessageContaining("public key is shared");
            }
            assertThat(selection.certificateChain()).isEqualTo(writer.certificateChain());
            assertThat(selection.toString()).doesNotContain(writer.privateKey().toString());
            for (var other : List.of(coordinator, issuer, journal, catalog, worker, taskWindow)) {
                var conflict = new HashMap<>(settings);
                conflict.put(chain, other.certificateChain().toString());
                assertThatThrownBy(() -> configured(conflict)).hasMessageContaining("public key is shared");
                conflict.put(chain, writer.certificateChain().toString());
                conflict.put(key, other.privateKey().toString());
                assertThatThrownBy(() -> configured(conflict)).hasMessageContaining("private key is shared");
            }
            var combined = new HashMap<>(settings);
            combined.put("coordinator.role", "COMBINED");
            assertThatThrownBy(() -> configured(combined))
                    .hasMessageContaining("CatalogConfigProvider requires a dedicated Meta QUERY");
            settings.keySet().removeIf(name -> name.startsWith("meta.client.catalog-config-provider."));
            configured(settings).shutdown();
            for (String missing : List.of(chain, key)) {
                var incomplete = new HashMap<>(settings);
                incomplete.remove(missing);
                assertThatThrownBy(() -> configured(incomplete)).hasMessageContaining(missing);
            }
            settings.put("coordinator.role", "COMBINED");
            if (quality) {
                configured(settings).shutdown();
                var missingReadRoute = new HashMap<>(settings);
                missingReadRoute.keySet().removeIf(name -> name.startsWith("meta.catalog-config-provider.storage."));
                assertThatThrownBy(() -> configured(missingReadRoute))
                        .hasMessageContaining("meta.catalog-config-provider.storage.");
                settings.put("coordinator.role", "MAINTENANCE");
                assertThatThrownBy(() -> configured(settings))
                        .hasMessageContaining("QualityResultProvider requires a Meta query");
                settings.remove("coordinator.role");
                assertThatThrownBy(() -> configured(settings)).hasMessageContaining("explicit coordinator.role");
            } else {
                assertThatThrownBy(() -> configured(settings))
                        .hasMessageContaining("SemanticDefinitionProvider requires a dedicated Meta QUERY");
            }
        }
    }

    static Map<String, String> catalogWriterConfig(TestTlsAuthority tls, TestTlsAuthority.Identity coordinator,
            TestTlsAuthority.Identity issuer, TestTlsAuthority.Identity journal,
            TestTlsAuthority.Identity writer, Path ready) throws Exception {
        return catalogWriterConfig(tls.root(), coordinator, issuer, journal,
                tls.issue("catalog-task-window", "localhost", false), writer, ready);
    }

    static Map<String, String> catalogWriterConfig(Path ca, TestTlsAuthority.Identity coordinator,
            TestTlsAuthority.Identity issuer, TestTlsAuthority.Identity journal,
            TestTlsAuthority.Identity taskWindow, TestTlsAuthority.Identity writer, Path ready) {
        var base = metaConfig(ca, coordinator, issuer, journal, taskWindow, ready);
        var settings = new HashMap<>(base);
        settings.put("coordinator.role", "QUERY");
        settings.put("meta.client.catalog-config-provider.certificate-chain", writer.certificateChain().toString());
        settings.put("meta.client.catalog-config-provider.private-key", writer.privateKey().toString());
        base.forEach((key, value) -> {
            if (key.startsWith("meta.query-journal-provider.storage.")) {
                settings.put(key.replace("query-journal-provider", "catalog-config-provider"),
                        value.replace("query-journal", "catalog-config"));
            }
        });
        return settings;
    }

    private static CoordinatorBootstrap configured(Map<String, String> values) {
        var configuration = PangrovaConfiguration.fromYaml(values);
        return PangrovaCoordinatorMain.configuredBootstrap(configuration,
                PangrovaCoordinatorMain.buildBootstrapConfig(configuration));
    }

    private static String scope(String value) {
        return HexFormat.of().formatHex(value.getBytes(StandardCharsets.US_ASCII));
    }

    private static Map<String, String> metaConfig(Path ca, TestTlsAuthority.Identity coordinator,
            TestTlsAuthority.Identity issuer, TestTlsAuthority.Identity journal,
            TestTlsAuthority.Identity taskWindow, Path ready) {
        return Map.ofEntries(
                Map.entry("meta.client.host", "127.0.0.1"),
                Map.entry("meta.client.tls-server-name", "localhost"),
                Map.entry("meta.client.port", "9876"),
                Map.entry("meta.client.cluster-incarnation", "0102"),
                Map.entry("meta.client.group-id", "03"),
                Map.entry("meta.client.scope-id", scope("system/root-directory/v1")),
                Map.entry("meta.client.owner-epoch", "1"),
                Map.entry("meta.client.directory-revision", "1"),
                Map.entry("meta.client.authority-epoch", "1"),
                Map.entry("meta.client.root-ca", ca.toString()),
                Map.entry("meta.client.certificate-chain", coordinator.certificateChain().toString()),
                Map.entry(READY, ready.toString()),
                Map.entry("meta.client.private-key", coordinator.privateKey().toString()),
                Map.entry("meta.client.peer-certificate-sha256", "ab".repeat(32)),
                Map.entry("meta.client.authentication-issuer.certificate-chain", issuer.certificateChain().toString()),
                Map.entry("meta.client.authentication-issuer.private-key", issuer.privateKey().toString()),
                Map.entry("meta.client.query-journal-provider.certificate-chain", journal.certificateChain().toString()),
                Map.entry("meta.client.query-journal-provider.private-key", journal.privateKey().toString()),
                Map.entry("meta.client.task-window.certificate-chain", taskWindow.certificateChain().toString()),
                Map.entry("meta.client.task-window.private-key", taskWindow.privateKey().toString()),
                Map.entry("meta.query-journal-provider.storage.provider", "S3"),
                Map.entry("meta.query-journal-provider.storage.scope-name", "query-journal"),
                Map.entry("meta.query-journal-provider.storage.root-uri", "s3://bucket/private/query-journal"),
                Map.entry("meta.query-journal-provider.storage.endpoint", "https://storage.example"),
                Map.entry("meta.query-journal-provider.storage.region", "us-east-1"),
                Map.entry("meta.query-journal-provider.storage.path-style-access", "true"),
                Map.entry("meta.query-journal-provider.storage.sse-type", "AES256"),
                Map.entry("meta.query-journal-provider.storage.expected-owner", "123456789012"),
                Map.entry("meta.query-journal-provider.storage.access-key-id", "fixture-key"),
                Map.entry("meta.query-journal-provider.storage.secret-access-key", "fixture-secret"));
    }
}
