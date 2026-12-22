package org.pangrova.persistence.catalog.postgresql.projection;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.object.ColumnMetadata;
import org.pangrova.metadata.api.object.ColumnType;
import org.pangrova.metadata.api.object.TableMetadata;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("integration")
class CatalogProjectionSqlIntegrationTest {
    @Test
    void unchangedLargeProjectionRetainsPhysicalPayloadAndRefreshesObservation() throws SQLException {
        verifyProjection(MigratedPostgres.create());
    }

    static void verifyProjection(DataSource source) throws SQLException {
        // This database belongs exclusively to the test. Disable unrelated vacuum
        // activity so the physical heap-size regression has a stable observation.
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE table_metadata SET (autovacuum_enabled=false, toast.autovacuum_enabled=false)");
        }
        var descriptor = new CatalogDescriptor("catalog", CatalogType.FEDERATION, "inventory", CatalogState.ACTIVE,
                Map.of(), "", Set.of());
        new PostgresCatalogDeploymentRepository(source).saveCatalogDescriptor(descriptor);
        var repository = new PostgresTableProjectionRepository(source);
        var columns = List.of(new ColumnMetadata("region", ColumnType.varchar(64), true, "", Map.of()),
                new ColumnMetadata("id", ColumnType.of("BIGINT"), false, "", Map.of()));
        var properties = wideProperties();
        Instant now = Instant.parse("2026-12-09T22:00:00Z");
        var table = new TableMetadata("catalog", "db", "data", columns, Map.of("region", "identity"),
                List.of("id"), properties, now, now);

        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            CatalogProjectionSql.observeSchemas(connection, table.catalog(), List.of(table.schema()));
            assertThat(CatalogProjectionSql.upsert(connection, table)).isTrue();
            assertThat(repository.loadTable("catalog", "db", "data")).isEmpty();
            connection.commit();
        }
        assertThat(repository.loadTable("catalog", "db", "data")).contains(table);
        long firstToastSize = toastHeapSize(source);
        assertThat(firstToastSize).isPositive();
        LocalDateTime firstObservation = observationTime(source);

        for (int observation = 0; observation < 8; observation++) {
            updateProjection(source, table, table, repository);
        }
        assertThat(observationTime(source)).isAfter(firstObservation);
        assertThat(toastHeapSize(source)).isEqualTo(firstToastSize);
        assertThat(repository.loadTable("catalog", "db", "data")).contains(table);

        var changedProperties = new LinkedHashMap<>(properties);
        changedProperties.put("metadata-1", "new metadata");
        var changed = new TableMetadata("catalog", "db", "data", columns, Map.of("id", "bucket"),
                List.of("region"), changedProperties, now, now.plusSeconds(1));
        updateProjection(source, table, changed, repository);
        assertThat(repository.loadTable("catalog", "db", "data")).contains(changed);
        // The existing separately stored projections remain complete as well.
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT partition_spec->>'id',sort_order->>0,properties->>'metadata-1'
                        FROM table_metadata
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("bucket");
            assertThat(rows.getString(2)).isEqualTo("region");
            assertThat(rows.getString(3)).isEqualTo("new metadata");
            assertThat(rows.next()).isFalse();
        }
    }

    @Test
    void separatelyStoredFieldsExactlyMatchCanonicalPayloadForEmptyAndUnicodeValues() throws SQLException {
        verifyCanonicalProjectionFields(MigratedPostgres.create());
    }

    static void verifyCanonicalProjectionFields(DataSource source) throws SQLException {
        var descriptor = new CatalogDescriptor("catalog", CatalogType.FEDERATION, "inventory", CatalogState.ACTIVE,
                Map.of(), "", Set.of());
        new PostgresCatalogDeploymentRepository(source).saveCatalogDescriptor(descriptor);
        var repository = new PostgresTableProjectionRepository(source);
        var empty = new TableMetadata("catalog", "db", "empty", List.of(), Map.of(), List.of(),
                Map.of(), null, null);
        var unicode = new TableMetadata("catalog", "db", "unicode", List.of(),
                Map.of("地区", "identity"), List.of("地区", "value"),
                Map.of("地区", "中文\"\n", "quote", "a'b\\c"),
                Instant.parse("2026-12-09T00:00:00.123456789Z"), null);
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            CatalogProjectionSql.observeSchemas(connection, "catalog", List.of("db"));
            assertThat(CatalogProjectionSql.upsert(connection, empty)).isTrue();
            assertThat(CatalogProjectionSql.upsert(connection, unicode)).isTrue();
            connection.commit();
        }
        assertThat(repository.loadTable("catalog", "db", "empty")).contains(empty);
        assertThat(repository.loadTable("catalog", "db", "unicode")).contains(unicode);
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT table_name,partition_spec=(columns->'partitionSpec'),
                            sort_order=(columns->'sortOrder'),properties=(columns->'properties'),
                            partition_spec::text,sort_order::text,properties->>'地区'
                        FROM table_metadata ORDER BY table_name
                        """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("empty");
            assertThat(rows.getBoolean(2)).isTrue();
            assertThat(rows.getBoolean(3)).isTrue();
            assertThat(rows.getBoolean(4)).isTrue();
            assertThat(rows.getString(5)).isEqualTo("{}");
            assertThat(rows.getString(6)).isEqualTo("[]");
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("unicode");
            assertThat(rows.getBoolean(2)).isTrue();
            assertThat(rows.getBoolean(3)).isTrue();
            assertThat(rows.getBoolean(4)).isTrue();
            assertThat(rows.getString(7)).isEqualTo(unicode.properties().get("地区"));
            assertThat(rows.next()).isFalse();
        }
    }

    private static Map<String, String> wideProperties() {
        var properties = new LinkedHashMap<String, String>();
        var random = new Random(20261209);
        for (int index = 0; index < 512; index++) {
            byte[] bytes = new byte[128];
            random.nextBytes(bytes);
            properties.put("metadata-" + index, Base64.getEncoder().encodeToString(bytes));
        }
        return properties;
    }

    private static void updateProjection(DataSource source, TableMetadata previous, TableMetadata next,
            PostgresTableProjectionRepository repository) throws SQLException {
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            assertThat(CatalogProjectionSql.upsert(connection, next)).isTrue();
            assertThat(repository.loadTable("catalog", "db", "data")).contains(previous);
            connection.commit();
        }
    }

    private static long toastHeapSize(DataSource source) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT pg_relation_size(reltoastrelid)
                        FROM pg_class WHERE oid='table_metadata'::regclass
                        """)) {
            assertThat(rows.next()).isTrue();
            return rows.getLong(1);
        }
    }

    private static LocalDateTime observationTime(DataSource source) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT synced_at FROM table_metadata")) {
            assertThat(rows.next()).isTrue();
            return rows.getObject(1, LocalDateTime.class);
        }
    }
}
