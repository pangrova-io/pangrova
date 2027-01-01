package org.pangrova.testing.integration.e2e;

import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.pangrova.testing.integration.e2e.fixture.catalog.TestCatalogRegistrar;

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual persisted deployment limits and idempotent real-connector schema bootstrap. */
@E2ETest
class E2eDeploymentBootstrapE2ETest extends PangrovaE2ETestBase {
    private static final String ICEBERG_CATALOG = "bootstrap_iceberg";
    private static final String LANCE_CATALOG = "bootstrap_lance";
    private static final String SCHEMA = "default";

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(
                ConnectorTestConfig.icebergLocal(ICEBERG_CATALOG, SCHEMA,
                        tempDir.resolve("bootstrap-iceberg-warehouse").toString()),
                new ConnectorTestConfig(LANCE_CATALOG, SCHEMA, "lance", Map.of(
                        "warehouse", tempDir.resolve("bootstrap-lance-warehouse").toString())));
    }

    @Test
    void finiteQuotaComesFromTheSignedTenantRoster() {
        var admission = fileAuthorityFixture().tenantAdmission();
        var selected = admission.resolveTenant(e2eUserIdentity(),
                ignored -> new org.pangrova.query.lifecycle.TenantAdmissionPort.LocalUsage(0, 0));
        assertThat(selected.tenantId()).isEqualTo(e2eTenantId());
        assertThat(selected.maxConcurrentQueries()).isEqualTo(32);
        selected.requireQuota();
        assertScalarEquals("SELECT CAST(1 AS BIGINT)", 1L);
    }

    @Test
    void repeatedRegistrationUsesExistingScopedSchemasWithoutDuplicatingOrLosingTables() throws Exception {
        var configs = connectorConfigs();
        var registry = metadataBootstrap.catalogRegistry();
        assertThat(Path.of(configs.get(0).properties().get("warehouse"))).isDirectory();
        for (int repetition = 0; repetition < 2; repetition++) {
            TestCatalogRegistrar.registerAll(registry, configs, SqlE2ETestBase::authenticatedCatalogSession);
            for (var config : configs) {
                var session = authenticatedCatalogSession(config.catalogName());
                assertThat(registry.getCatalog(config.catalogName()).getMetadata(session).listSchemaNames(session))
                        .filteredOn(config.schemaName()::equals).hasSize(1);
            }
        }
        for (var config : configs) {
            String table = config.catalogName() + "." + SCHEMA + ".rows_"
                    + UUID.randomUUID().toString().replace("-", "");
            executeDdl("CREATE TABLE " + table + " (id BIGINT)");
            try {
                executeDml("INSERT INTO " + table + " VALUES (7)");
                TestCatalogRegistrar.registerAll(registry, configs, SqlE2ETestBase::authenticatedCatalogSession);
                var deployment = registry.requireCurrentCatalogIdentity(config.catalogName());
                registerTestConnectors(List.of(ConnectorTestConfig.icebergLocal(
                        "bootstrap_intervening", SCHEMA, tempDir.resolve("intervening-warehouse").toString())));
                registerTestConnectors(configs);
                assertThat(registry.requireCurrentCatalogIdentity(config.catalogName())).isEqualTo(deployment);
                assertScalarEquals("SELECT id FROM " + table, 7L);
            } finally {
                executeDdl("DROP TABLE " + table);
            }
        }
        Path blockedWarehouse = Files.createTempFile(tempDir, "warehouse-collision-", ".file");
        String blockedCatalog = "blocked_" + UUID.randomUUID().toString().replace("-", "");
        var blocked = ConnectorTestConfig.icebergLocal(blockedCatalog, SCHEMA, blockedWarehouse.toString());
        assertThatThrownBy(() -> TestCatalogRegistrar.registerAll(
                registry, List.of(blocked), SqlE2ETestBase::authenticatedCatalogSession))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(java.nio.file.FileAlreadyExistsException.class);
        assertThat(registry.listCatalogNames()).doesNotContain(blockedCatalog);
    }

    @Test
    void sameCatalogNamesCannotHideAChangedWarehouseConfiguration() {
        String catalog = "bootstrap_changed_" + UUID.randomUUID().toString().replace("-", "");
        Path first = tempDir.resolve(catalog + "-first");
        Path second = tempDir.resolve(catalog + "-second");
        var registry = metadataBootstrap.catalogRegistry();
        try {
            registerTestConnectors(List.of(ConnectorTestConfig.icebergLocal(catalog, SCHEMA, first.toString())));
            var original = registry.requireCurrentCatalogIdentity(catalog);
            registerTestConnectors(List.of(ConnectorTestConfig.icebergLocal(catalog, SCHEMA, second.toString())));
            assertThat(registry.requireCurrentCatalogIdentity(catalog)).isNotEqualTo(original);
            assertThat(registry.getCatalog(catalog).getDescriptor().properties())
                    .containsEntry("warehouse", second.toString());
            assertThat(second.resolve(SCHEMA)).isDirectory();
        } finally {
            registerTestConnectors(connectorConfigs());
        }
    }

}
