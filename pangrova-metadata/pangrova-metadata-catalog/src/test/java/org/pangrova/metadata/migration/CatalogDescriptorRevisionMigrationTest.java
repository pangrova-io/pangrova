package org.pangrova.metadata.migration;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.junit.jupiter.api.Test;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class CatalogDescriptorRevisionMigrationTest {

    @Test
    void backfillsNonemptyV34CatalogAndPreservesExactSnapshotAfterUpdate() throws Exception {
        DataSource dataSource = SharedPostgresContainer.isolatedDataSource("catalog_history_upgrade");
        verifyUpgrade(dataSource);
    }

    static void verifyUpgrade(DataSource dataSource) throws Exception {
        migrateTo(dataSource, "34");
        try (var connection = dataSource.getConnection();
                var statement = connection.prepareStatement("INSERT INTO catalog_definitions "
                        + "(name,type,provider,state,properties,comment,allowed_tenants,incarnation_id,revision) "
                        + "VALUES ('upgraded','INTERNAL','iceberg','ACTIVE',?::jsonb,'before',"
                        + "?::jsonb,'incarnation-before',7)")) {
            statement.setString(1, "{\"url\":\"old\"}");
            statement.setString(2, "[\"tenant-a\"]");
            statement.executeUpdate();
        }

        migrateTo(dataSource, "35");

        // Verify the original backfill using only columns that exist at V35.
        try (var connection = dataSource.getConnection();
                var query = connection.prepareStatement("SELECT properties->>'url', allowed_tenants->>0 "
                        + "FROM catalog_descriptor_revisions "
                        + "WHERE name='upgraded' AND incarnation_id='incarnation-before' AND revision=7");
                var rows = query.executeQuery()) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("old");
            assertThat(rows.getString(2)).isEqualTo("tenant-a");
            assertThat(rows.next()).isFalse();
        }

        // The live repository consumes the current schema, including deployment_use from V227.
        var currentMigrations = Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration")
                .load();
        currentMigrations.migrate();
        currentMigrations.validate();
        assertThat(currentMigrations.migrate().migrationsExecuted).isZero();

        var store = new PostgresCatalogDeploymentRepository(dataSource);
        var current = store.getCatalogDescriptor("upgraded").orElseThrow();
        assertThat(current.deploymentUse()).isEqualTo(CatalogDeploymentUse.SERVING);
        var updated = new CatalogDescriptor(current.name(), current.type(), current.provider(), current.state(),
                Map.of("url", "new"), "after", current.allowedTenants(), current.incarnationId(),
                current.revision() + 1, current.deploymentUse());
        store.saveCatalogDescriptor(updated);
        assertThat(store.getCatalogDescriptor("upgraded")).contains(updated);

        var historical = store.findCatalogDescriptorRevision("upgraded", "incarnation-before", 7);
        assertThat(historical).isPresent();
        assertThat(historical.get()).isEqualTo(current);
        assertThat(historical.get().properties()).containsEntry("url", "old");
        assertThat(historical.get().allowedTenants()).containsExactly("tenant-a");
        assertThat(store.findCatalogDescriptorRevision("upgraded", "incarnation-before", 6))
                .isEmpty();
        assertThat(store.findCatalogDescriptorRevision("upgraded", "another-incarnation", 7))
                .isEmpty();
    }

    private static void migrateTo(DataSource dataSource, String version) {
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration")
                .target(MigrationVersion.fromVersion(version))
                .load()
                .migrate();
    }
}
