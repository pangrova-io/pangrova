package org.pangrova.server.coordinator.bootstrap;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.pangrova.config.PangrovaConfiguration;
import org.junit.jupiter.api.Test;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link PangrovaCoordinatorMain} config loading and CLI arg parsing.
 */
class PangrovaCoordinatorMainTest {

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
        assertThat(result.metadataEnabled()).isTrue();
        assertThat(result.governanceEnabled()).isTrue();
        assertThat(result.resilienceEnabled()).isTrue();
        assertThat(result.streamingEnabled()).isTrue();
        assertThat(result.tenantEnabled()).isFalse();
        assertThat(result.operationsEnabled()).isTrue();
        assertThat(result.observabilityEnabled()).isTrue();
        assertThat(result.securityEnabled()).isFalse();
    }

    @Test
    void embeddingCatalogRequiresAnExplicitOptInAndDurableMetadata() {
        assertThat(PangrovaCoordinatorMain.buildBootstrapConfig(
                PangrovaConfiguration.fromYaml(Map.of())).embeddingEnabled()).isFalse();
        var enabled = PangrovaCoordinatorMain.buildBootstrapConfig(
                PangrovaConfiguration.fromYaml(Map.of("embedding.enabled", "true")));
        assertThat(enabled.embeddingEnabled()).isTrue();
        assertThat(enabled.indexingEnabled()).isFalse();
        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(
                PangrovaConfiguration.fromYaml(Map.of("embedding.enabled", "true", "metadata.enabled", "false"))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("metadata.enabled");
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
                "security.auth.properties.issuer-uri", "http://127.0.0.1:9",
                "metadata.enabled", "false"
        ));
        CoordinatorBootstrapConfig result = PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.coordinatorId()).isEqualTo("my-coordinator");
        assertThat(result.httpPort()).isEqualTo(9090);
        assertThat(result.httpHost()).isEqualTo("127.0.0.1");
        assertThat(result.securityEnabled()).isTrue();
        assertThat(result.metadataEnabled()).isFalse();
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
    void buildBootstrapConfig_metadataJdbcConfigNullWhenNoUrl() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of());
        CoordinatorBootstrapConfig result = PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.metadataJdbcConfig()).isNull();
    }

    @Test
    void buildBootstrapConfig_metadataJdbcConfigSetWhenUrlProvided() {
        PangrovaConfiguration config = PangrovaConfiguration.fromYaml(Map.of(
                "metadata.jdbc-url", "jdbc:postgresql://localhost:5432/pangrova"
        ));
        CoordinatorBootstrapConfig result = PangrovaCoordinatorMain.buildBootstrapConfig(config);

        assertThat(result.metadataJdbcConfig()).isNotNull();
        assertThat(result.metadataJdbcConfig().jdbcUrl()).isEqualTo("jdbc:postgresql://localhost:5432/pangrova");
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

        Path ca = Files.createFile(directory.resolve("ca.pem"));
        Path cert = Files.createFile(directory.resolve("cert.pem"));
        Path key = Files.createFile(directory.resolve("key.pem"));
        Path issuerCert = Files.createFile(directory.resolve("issuer-cert.pem"));
        Path issuerKey = Files.createFile(directory.resolve("issuer-key.pem"));
        Path journalCert = Files.createFile(directory.resolve("journal-cert.pem"));
        Path journalKey = Files.createFile(directory.resolve("journal-key.pem"));
        var missingIssuer = new java.util.HashMap<>(metaConfig(ca, cert, key,
                java.util.HexFormat.of().formatHex("system/root-directory/v1".getBytes(
                        java.nio.charset.StandardCharsets.US_ASCII))));
        missingIssuer.remove("meta.client.authentication-issuer.private-key");
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(
                PangrovaConfiguration.fromYaml(missingIssuer),
                PangrovaCoordinatorMain.buildBootstrapConfig(
                        PangrovaConfiguration.fromYaml(missingIssuer))))
                .hasMessageContaining("meta.client.authentication-issuer.private-key");
        var missingJournalRoute = new java.util.HashMap<>(metaConfig(ca, cert, key,
                issuerCert, issuerKey, journalCert, journalKey,
                java.util.HexFormat.of().formatHex("system/root-directory/v1".getBytes(
                        java.nio.charset.StandardCharsets.US_ASCII))));
        missingJournalRoute.remove("meta.query-journal-provider.storage.provider");
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(
                PangrovaConfiguration.fromYaml(missingJournalRoute),
                PangrovaCoordinatorMain.buildBootstrapConfig(
                        PangrovaConfiguration.fromYaml(missingJournalRoute))))
                .hasMessageContaining("meta.query-journal-provider.storage.provider");
        var wrongScope = PangrovaConfiguration.fromYaml(metaConfig(ca, cert, key,
                issuerCert, issuerKey, journalCert, journalKey,
                java.util.HexFormat.of().formatHex("system/not-root/v1".getBytes(
                        java.nio.charset.StandardCharsets.US_ASCII))));
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(wrongScope,
                PangrovaCoordinatorMain.buildBootstrapConfig(wrongScope)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exact selected initial root route");

        var valid = PangrovaConfiguration.fromYaml(metaConfig(ca, cert, key,
                issuerCert, issuerKey, journalCert, journalKey,
                java.util.HexFormat.of().formatHex("system/root-directory/v1".getBytes(
                        java.nio.charset.StandardCharsets.US_ASCII))));
        var bootstrap = PangrovaCoordinatorMain.configuredBootstrap(valid,
                PangrovaCoordinatorMain.buildBootstrapConfig(valid));
        assertThat(bootstrap.isStarted()).isFalse();
        assertThat(bootstrap.metaRuntime()).isNull();
    }

    private static Map<String, String> metaConfig(Path ca, Path cert, Path key, String scopeHex) {
        return metaConfig(ca, cert, key, cert, key, cert, key, scopeHex);
    }

    private static Map<String, String> metaConfig(Path ca, Path cert, Path key, Path issuerCert,
            Path issuerKey, Path journalCert, Path journalKey, String scopeHex) {
        var values = new java.util.HashMap<String, String>(Map.ofEntries(
                Map.entry("meta.client.host", "localhost"),
                Map.entry("meta.client.port", "9876"),
                Map.entry("meta.client.cluster-incarnation", "0102"),
                Map.entry("meta.client.group-id", "03"),
                Map.entry("meta.client.scope-id", scopeHex),
                Map.entry("meta.client.owner-epoch", "1"),
                Map.entry("meta.client.directory-revision", "1"),
                Map.entry("meta.client.authority-epoch", "1"),
                Map.entry("meta.client.root-ca", ca.toString()),
                Map.entry("meta.client.certificate-chain", cert.toString()),
                Map.entry("meta.client.private-key", key.toString()),
                Map.entry("meta.client.peer-certificate-sha256", "ab".repeat(32)),
                Map.entry("meta.client.authentication-issuer.certificate-chain", issuerCert.toString()),
                Map.entry("meta.client.authentication-issuer.private-key", issuerKey.toString()),
                Map.entry("meta.client.query-journal-provider.certificate-chain", journalCert.toString()),
                Map.entry("meta.client.query-journal-provider.private-key", journalKey.toString()),
                Map.entry("meta.query-journal-provider.storage.provider", "S3"),
                Map.entry("meta.query-journal-provider.storage.scope-name", "query-journal"),
                Map.entry("meta.query-journal-provider.storage.root-uri", "s3://bucket/private/query-journal"),
                Map.entry("meta.query-journal-provider.storage.endpoint", "https://storage.example"),
                Map.entry("meta.query-journal-provider.storage.region", "us-east-1"),
                Map.entry("meta.query-journal-provider.storage.path-style-access", "true"),
                Map.entry("meta.query-journal-provider.storage.sse-type", "AES256"),
                Map.entry("meta.query-journal-provider.storage.expected-owner", "123456789012"),
                Map.entry("meta.query-journal-provider.storage.access-key-id", "fixture-key"),
                Map.entry("meta.query-journal-provider.storage.secret-access-key", "fixture-secret")));
        return Map.copyOf(values);
    }
}
