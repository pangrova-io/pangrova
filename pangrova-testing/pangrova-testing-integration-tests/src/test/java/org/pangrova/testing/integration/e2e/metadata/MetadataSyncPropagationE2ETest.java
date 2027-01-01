package org.pangrova.testing.integration.e2e.metadata;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.pangrova.testing.integration.e2e.fixture.TableInvalidationProbe;
import org.pangrova.types.value.TypedRow;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Revision-aware SQL metadata invalidation")
class MetadataSyncPropagationE2ETest extends SqlE2ETestBase {
    private static final String CATALOG = "iceberg_catalog";
    private static final String SCHEMA = "default";
    private static final String FQN_PREFIX = CATALOG + "." + SCHEMA + ".";

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA, icebergWarehouse().toString()));
    }

    @BeforeAll
    static void setupCatalog() {
        registerTestConnectors(List.of(
                ConnectorTestConfig.icebergLocal(CATALOG, SCHEMA, icebergWarehouse().toString())));
    }

    @Test
    @DisplayName("Query sees fresh data after invalidation propagation")
    void querySeeFreshDataAfterInvalidation() {
        // Create table and insert data
        String tableName = "t_fresh_query_" + System.nanoTime();
        String fqn = FQN_PREFIX + tableName;
        sqlRunner.executeDdl("CREATE TABLE " + fqn
                + " (id BIGINT, name VARCHAR, value BIGINT)");

        sqlRunner.execute("INSERT INTO " + fqn
                + " (id, name, value) VALUES (1, 'alpha', 100)");
        sqlRunner.execute("INSERT INTO " + fqn
                + " (id, name, value) VALUES (2, 'beta', 200)");

        // Query returns correct results
        List<TypedRow> rows = sqlRunner.execute("SELECT * FROM " + fqn);
        assertThat(rows).hasSize(2);

        // Insert more data (simulates external catalog change detected by sync)
        sqlRunner.execute("INSERT INTO " + fqn
                + " (id, name, value) VALUES (3, 'gamma', 300)");

        TableInvalidationProbe.verify(metadataBootstrap, CATALOG, SCHEMA, tableName);
        // Reprocessing the same invalidation must neither lose nor duplicate committed rows.
        TableInvalidationProbe.verify(metadataBootstrap, CATALOG, SCHEMA, tableName);
        List<TypedRow> allRows = sqlRunner.execute("SELECT * FROM " + fqn);
        assertThat(allRows).hasSize(3);

        // Aggregation also reflects fresh data
        List<TypedRow> sumRows = sqlRunner.execute(
                "SELECT SUM(value) AS total FROM " + fqn);
        assertThat(sumRows).hasSize(1);
        long total = ((Number) sumRows.get(0).getRaw("total")).longValue();
        assertThat(total).isEqualTo(600L);
    }

    @Test
    void catalogEvictionIsScopedAndIdempotent() {
        var cache = metadataBootstrap.metadataCache();
        var now = java.time.Instant.now();
        var first = new org.pangrova.metadata.api.object.TableMetadata(CATALOG, SCHEMA, "one", List.of(),
                java.util.Map.of(), List.of(), java.util.Map.of(), now, now);
        var peer = new org.pangrova.metadata.api.object.TableMetadata("peer", SCHEMA, "one", List.of(),
                java.util.Map.of(), List.of(), java.util.Map.of(), now, now);
        try {
            cache.putTable(CATALOG, SCHEMA, "one", first);
            cache.putTable("peer", SCHEMA, "one", peer);
            assertThat(cache.getTable(CATALOG, SCHEMA, "one")).contains(first);
            metadataBootstrap.catalogMetadata().invalidateCatalogCaches(CATALOG);
            assertThat(cache.getTable(CATALOG, SCHEMA, "one")).isEmpty();
            metadataBootstrap.catalogMetadata().invalidateCatalogCaches(CATALOG);
            assertThat(cache.getTable("peer", SCHEMA, "one")).contains(peer);
        } finally {
            cache.invalidateCatalog("peer");
        }
    }
}
