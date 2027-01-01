package org.pangrova.testing.integration.e2e.federation;

import org.pangrova.metadata.api.object.ColumnMetadata;
import org.pangrova.metadata.api.object.ColumnType;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.object.TableMetadata;
import org.pangrova.types.value.TypedRow;
import org.pangrova.testing.integration.e2e.SqlE2ETestBase;
import org.pangrova.testing.integration.e2e.config.ConnectorTestConfig;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import static org.assertj.core.api.Assertions.assertThat;

/** Cross-catalog SQL must resolve the current authorized deployment even with a stale local observation. */
@DisplayName("Cross-Catalog Metadata Consistency E2E")
class CrossCatalogConsistencyE2ETest extends SqlE2ETestBase {

    private static final String ICE_CATALOG = "iceberg_catalog";
    private static final String PAI_CATALOG = "paimon_catalog";
    private static final String SCHEMA = "default";
    private static final String ICE_PREFIX = ICE_CATALOG + "." + SCHEMA + ".";
    private static final String PAI_PREFIX = PAI_CATALOG + "." + SCHEMA + ".";

    private String iceTable;
    private String paiTable;

    @Override
    protected List<ConnectorTestConfig> connectorConfigs() {
        return List.of(
                ConnectorTestConfig.icebergLocal(
                        ICE_CATALOG, SCHEMA, icebergWarehouse().toString()),
                ConnectorTestConfig.paimon(
                        PAI_CATALOG, SCHEMA, paimonWarehouse().toString()));
    }

    @BeforeAll
    static void setupCatalogs() {
        registerTestConnectors(List.of(
                ConnectorTestConfig.icebergLocal(
                        ICE_CATALOG, SCHEMA, icebergWarehouse().toString()),
                ConnectorTestConfig.paimon(
                        PAI_CATALOG, SCHEMA, paimonWarehouse().toString())));
    }

    @BeforeEach
    void initTestState(TestInfo testInfo) {
        String method = testInfo.getTestMethod()
                .map(m -> m.getName()).orElse("unknown");
        long ts = System.nanoTime();
        iceTable = "ice_cc_" + method + "_" + ts;
        paiTable = "pai_cc_" + method + "_" + ts;
    }

    private String iceFqn() {
        return ICE_PREFIX + iceTable;
    }

    private String paiFqn() {
        return PAI_PREFIX + paiTable;
    }

    // -----------------------------------------------------------------------
    // Scenario 1 — Stable cross-catalog JOIN (baseline, no concurrent change)
    // -----------------------------------------------------------------------

    @Nested
    @DisplayName("Scenario 1 — Stable cross-catalog JOIN")
    class StableCrossCatalogJoin {

        @Test
        @DisplayName("Cross-catalog JOIN between Iceberg and Paimon returns correct results")
        void crossCatalogJoinReturnsCorrectResults() {
            // Seed Iceberg table with customer data
            sqlRunner.executeDdl("CREATE TABLE " + iceFqn()
                    + " (id BIGINT, name VARCHAR, region VARCHAR)");
            sqlRunner.execute("INSERT INTO " + iceFqn()
                    + " (id, name, region) VALUES "
                    + "(1, 'alice', 'east'), (2, 'bob', 'west'), (3, 'carol', 'east')");

            // Seed Paimon table with order data
            sqlRunner.executeDdl("CREATE TABLE " + paiFqn()
                    + " (id BIGINT, customer_id BIGINT, amount DOUBLE)");
            sqlRunner.execute("INSERT INTO " + paiFqn()
                    + " (id, customer_id, amount) VALUES "
                    + "(10, 1, 100.0), (20, 2, 200.0), (30, 1, 150.0), (40, 3, 300.0)");

            // Cross-catalog JOIN: Iceberg customers × Paimon orders
            List<TypedRow> rows = sqlRunner.execute(
                    "SELECT c.name, SUM(o.amount) AS total "
                    + "FROM " + iceFqn() + " c "
                    + "JOIN " + paiFqn() + " o ON c.id = o.customer_id "
                    + "GROUP BY c.name "
                    + "ORDER BY c.name");

            assertThat(rows).hasSize(3);

            // alice: 100.0 + 150.0 = 250.0
            assertThat(rows.get(0).getRaw("name")).isEqualTo("alice");
            assertThat(((Number) rows.get(0).getRaw("total")).doubleValue()).isEqualTo(250.0);

            // bob: 200.0
            assertThat(rows.get(1).getRaw("name")).isEqualTo("bob");
            assertThat(((Number) rows.get(1).getRaw("total")).doubleValue()).isEqualTo(200.0);

            // carol: 300.0
            assertThat(rows.get(2).getRaw("name")).isEqualTo("carol");
            assertThat(((Number) rows.get(2).getRaw("total")).doubleValue()).isEqualTo(300.0);
        }

        @Test
        @DisplayName("Cross-catalog JOIN with filter pushdown returns correct subset")
        void crossCatalogJoinWithFilterReturnsCorrectSubset() {
            sqlRunner.executeDdl("CREATE TABLE " + iceFqn()
                    + " (id BIGINT, name VARCHAR, region VARCHAR)");
            sqlRunner.execute("INSERT INTO " + iceFqn()
                    + " (id, name, region) VALUES "
                    + "(1, 'alice', 'east'), (2, 'bob', 'west'), (3, 'carol', 'east')");

            sqlRunner.executeDdl("CREATE TABLE " + paiFqn()
                    + " (id BIGINT, customer_id BIGINT, amount DOUBLE)");
            sqlRunner.execute("INSERT INTO " + paiFqn()
                    + " (id, customer_id, amount) VALUES "
                    + "(10, 1, 100.0), (20, 2, 200.0), (30, 1, 150.0), (40, 3, 300.0)");

            // Filter on Iceberg side (region = 'east') before JOIN
            List<TypedRow> rows = sqlRunner.execute(
                    "SELECT c.name, o.amount "
                    + "FROM " + iceFqn() + " c "
                    + "JOIN " + paiFqn() + " o ON c.id = o.customer_id "
                    + "WHERE c.region = 'east' "
                    + "ORDER BY c.name, o.amount");

            // alice (east): 100.0, 150.0; carol (east): 300.0
            assertThat(rows).hasSize(3);
            assertThat(rows.get(0).getRaw("name")).isEqualTo("alice");
            assertThat(((Number) rows.get(0).getRaw("amount")).doubleValue()).isEqualTo(100.0);
            assertThat(rows.get(1).getRaw("name")).isEqualTo("alice");
            assertThat(((Number) rows.get(1).getRaw("amount")).doubleValue()).isEqualTo(150.0);
            assertThat(rows.get(2).getRaw("name")).isEqualTo("carol");
            assertThat(((Number) rows.get(2).getRaw("amount")).doubleValue()).isEqualTo(300.0);
        }
    }

    // -----------------------------------------------------------------------
    // Scenario 2 — Schema drift detection and auto-correction
    // -----------------------------------------------------------------------

    @Nested
    @DisplayName("Scenario 2 — Schema drift detection")
    class SchemaDriftDetection {

        @Test
        @DisplayName("A stale schema cannot override the authorized table read")
        void driftDetectedAndAutoCorrected() throws Exception {
            // Step 1: Create table and insert data via real pipeline
            sqlRunner.executeDdl("CREATE TABLE " + iceFqn()
                    + " (id BIGINT, name VARCHAR, value BIGINT)");
            sqlRunner.execute("INSERT INTO " + iceFqn()
                    + " (id, name, value) VALUES "
                    + "(1, 'alpha', 100), (2, 'beta', 200)");

            // Verify baseline query works
            List<TypedRow> baseline = sqlRunner.execute(
                    "SELECT * FROM " + iceFqn() + " ORDER BY id");
            assertThat(baseline).hasSize(2);

            verifyCatalogRead("id", "name", "value");

            // Step 6: Query still returns correct results after drift correction
            List<TypedRow> afterCorrection = sqlRunner.execute(
                    "SELECT * FROM " + iceFqn() + " ORDER BY id");
            assertThat(afterCorrection).hasSize(2);
            assertThat(afterCorrection.get(0).getRaw("name")).isEqualTo("alpha");
            assertThat(((Number) afterCorrection.get(0).getRaw("value")).longValue())
                    .isEqualTo(100L);
            assertThat(afterCorrection.get(1).getRaw("name")).isEqualTo("beta");
            assertThat(((Number) afterCorrection.get(1).getRaw("value")).longValue())
                    .isEqualTo(200L);

        }

        @Test
        @DisplayName("Cross-catalog query returns correct results after drift correction on one catalog")
        void crossCatalogQueryCorrectAfterDriftCorrection() throws Exception {
            // Seed both catalogs
            sqlRunner.executeDdl("CREATE TABLE " + iceFqn()
                    + " (id BIGINT, name VARCHAR)");
            sqlRunner.execute("INSERT INTO " + iceFqn()
                    + " (id, name) VALUES (1, 'alice'), (2, 'bob')");

            sqlRunner.executeDdl("CREATE TABLE " + paiFqn()
                    + " (id BIGINT, score DOUBLE)");
            sqlRunner.execute("INSERT INTO " + paiFqn()
                    + " (id, score) VALUES (1, 95.0), (2, 85.0)");

            verifyCatalogRead("id", "name");

            // Cross-catalog JOIN after correction returns correct results
            List<TypedRow> rows = sqlRunner.execute(
                    "SELECT c.name, p.score "
                    + "FROM " + iceFqn() + " c "
                    + "JOIN " + paiFqn() + " p ON c.id = p.id "
                    + "ORDER BY c.name");

            assertThat(rows).hasSize(2);
            assertThat(rows.get(0).getRaw("name")).isEqualTo("alice");
            assertThat(((Number) rows.get(0).getRaw("score")).doubleValue()).isEqualTo(95.0);
            assertThat(rows.get(1).getRaw("name")).isEqualTo("bob");
            assertThat(((Number) rows.get(1).getRaw("score")).doubleValue()).isEqualTo(85.0);

        }
    }

    /** A stale unscoped entry cannot substitute for the selected deployment or its controlled table. */
    private void verifyCatalogRead(String... columns) {
        var source = metadataBootstrap.catalogRegistry();
        var cache = metadataBootstrap.metadataCache();
        var reference = new QualifiedTableRef(ICE_CATALOG, SCHEMA, iceTable);
        var selected = source.requireCurrentCatalogIdentity(ICE_CATALOG);
        var actor = new org.pangrova.metadata.api.session.MetadataSessionContext(E2E_USER_PRINCIPAL,
                ICE_CATALOG, SCHEMA, "UTC", "en-US", Map.of(), "e2e-tenant", null, null);
        var stale = new TableMetadata(ICE_CATALOG, SCHEMA, iceTable,
                List.of(new ColumnMetadata("id", ColumnType.of("BIGINT"), true, null, null),
                        new ColumnMetadata("stale_col", ColumnType.of("VARCHAR"), true, null, null)),
                Map.of(), List.of(), Map.of(), Instant.now(), Instant.now());
        metadataBootstrap.catalogMetadata().invalidateTableCaches(reference);
        cache.putTable(ICE_CATALOG, SCHEMA, iceTable, stale);
        try {
            assertThat(cache.getTable(ICE_CATALOG, SCHEMA, iceTable)).contains(stale);
            var point = new org.pangrova.metadata.resolution.CatalogTableResolution(source, cache)
                    .currentMetadata(actor, reference);
            assertThat(point.columns()).extracting(ColumnMetadata::name).containsExactly(columns);
            var resolved = metadataBootstrap.catalogMetadata().resolveTable(actor, reference);
            assertThat(resolved.tableMetadata().columns()).containsExactly(columns);
            assertThat(source.requireCurrentCatalogIdentity(ICE_CATALOG)).isEqualTo(selected);
        } finally {
            metadataBootstrap.catalogMetadata().invalidateTableCaches(reference);
        }
        assertThat(cache.getTable(ICE_CATALOG, SCHEMA, iceTable)).isEmpty();
    }
}
