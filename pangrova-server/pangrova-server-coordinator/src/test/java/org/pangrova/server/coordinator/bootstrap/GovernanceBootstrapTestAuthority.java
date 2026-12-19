package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;

import org.pangrova.table.ownership.TableControlService;

import org.pangrova.governance.runtime.classification.ColumnTagAuthority;
import org.pangrova.governance.runtime.classification.ColumnTagService;

import javax.sql.DataSource;

/** Technical metadata wiring matching production startup for governance lifecycle tests. */
final class GovernanceBootstrapTestAuthority {
    private GovernanceBootstrapTestAuthority() {}

    static ColumnTagService bind(ModuleIntegrationBootstrap modules, DataSource source) {
        return bind(modules, registry(source));
    }

    static ColumnTagService bind(ModuleIntegrationBootstrap modules, CatalogRegistry registry) {
        modules.setCatalogRegistry(registry);
        return new ColumnTagAuthority(registry.tableGovernance()).events();
    }

    private static CatalogRegistry registry(DataSource source) {
        var metadata = new PostgresCatalogDeploymentRepository(source);
        var stores = CoordinatorBootstrap.loadTableStores(GovernanceBootstrapTestAuthority.class.getClassLoader(), source);
        var registry = new CatalogRegistry(stores, metadata);
        registry.register(metadata.getCatalogDescriptor("quality_catalog").orElseGet(() ->
                new org.pangrova.metadata.api.catalog.CatalogDescriptor("quality_catalog",
                        org.pangrova.metadata.api.enums.CatalogType.INTERNAL, "internal",
                        org.pangrova.metadata.api.enums.CatalogState.ACTIVE,
                        java.util.Map.of(), "", java.util.Set.of())));
        return registry;
    }

    /** Exercises the executor chosen by production bootstrap using real durable ownership and audit. */
    static void assertMissingRunnerBlocks(org.pangrova.governance.api.quality.WriteQualityGate gate,
            DataSource source) throws Exception {
        var metadata = new PostgresCatalogDeploymentRepository(source);
        var descriptor = metadata.getCatalogDescriptor("quality_catalog").orElseThrow();
        var stores = CoordinatorBootstrap.loadTableStores(GovernanceBootstrapTestAuthority.class.getClassLoader(), source);
        var control = new TableControlService(stores.control(),
                name -> new org.pangrova.table.api.identity.CatalogDeploymentIdentity(
                        descriptor.incarnationId(), descriptor.revision()));
        var owner = control.registrations().registerCreated("quality_catalog", "default", "quality_source", "quality-owner",
                java.util.Optional.of(new org.pangrova.connector.api.metadata.table.TableIdentity(
                        "ICEBERG", "quality-bootstrap-owner", "s3://test/quality-source", "schema")),
                java.util.Optional.empty()).orElseThrow();
        var store = new org.pangrova.persistence.governance.postgresql.JdbcQualityRuleStore(source);
        var now = java.time.Instant.now();
        store.saveRule(new org.pangrova.governance.api.quality.DataQualityRule(1, "required_positive",
                "quality_catalog", "default", "quality_source", "id > 0",
                org.pangrova.governance.api.enums.Severity.ERROR, "msg", true, null, now, now,
                new org.pangrova.governance.api.quality.QualityExecutionIdentity("quality-owner", "quality-tenant"),
                owner.tableId()));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> gate.allowsWrite(
                "quality-tenant", "quality_catalog", "default", "quality_source"))
                .isInstanceOf(org.pangrova.governance.api.exception.GovernanceQueryException.class)
                .hasMessageContaining("was not evaluated");
        org.assertj.core.api.Assertions.assertThat(store.getRule(1)).hasValueSatisfying(rule ->
                org.assertj.core.api.Assertions.assertThat(rule.tableId()).isEqualTo(owner.tableId()));
        try (var connection = source.getConnection(); var query = connection.createStatement();
                var audit = query.executeQuery("SELECT result_id FROM quality_check_results")) {
            org.assertj.core.api.Assertions.assertThat(audit.next()).isFalse();
        }
    }
}
