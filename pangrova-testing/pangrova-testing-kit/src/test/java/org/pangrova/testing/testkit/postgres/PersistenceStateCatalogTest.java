package org.pangrova.testing.testkit.postgres;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Checks installed relations, rather than guessing the final schema from SQL text. */
class PersistenceStateCatalogTest extends ContainerTestBase {
    private static final String CATALOG = "META-INF/pangrova/persistence-state.tsv";
    private static final Set<String> DOMAINS = Set.of(
            "catalog", "coordination", "data-catalog", "evaluation-legacy", "file", "generation",
            "governance", "indexing", "materialization", "migration-legacy", "model-provenance",
            "query-execution", "security", "semantic", "shuffle", "streaming", "table-control");
    private static final Set<String> DISPOSITIONS = Set.of(
            "control", "derived-view", "format-authority", "history-export", "legacy-evaluation", "legacy-review",
            "logical-catalog", "model-provenance", "object-manifest", "rebuildable", "shared-transfer",
            "shuffle-control-payload");
    private static final Set<String> KINDS = Set.of("table", "view", "partitioned-table", "materialized-view");

    @Test
    void installedRelationsExactlyMatchReviewedPhysicalState() throws Exception {
        DataSource source = migrateProductionSchemas(SharedPostgres.isolatedDataSource());
        verifyInstalledRelations(source);
    }

    @Test
    void rejectsAnUnreviewedRelationInANewSchema() throws Exception {
        DataSource source = migrateProductionSchemas(SharedPostgres.isolatedDataSource());
        verifyInstalledRelations(source);
        // An isolated test database only; no migration or product state is altered.
        try (var connection = source.getConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE SCHEMA state_catalog_probe");
            sql.execute("CREATE TABLE state_catalog_probe.extra (id INTEGER)");
        }
        assertThatThrownBy(() -> verifyInstalledRelations(source))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("state_catalog_probe.extra");
    }

    static DataSource migrateProductionSchemas(DataSource isolatedDatabase) throws SQLException {
        // The test fixture owns an isolated database but normally selects a generated
        // test schema. Production main/Shuffle migrations share fixed public identities.
        PGSimpleDataSource source = isolatedDatabase.unwrap(PGSimpleDataSource.class);
        source.setCurrentSchema("public");
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        Flyway.configure().dataSource(source).schemas("shuffle").defaultSchema("shuffle")
                .locations("classpath:org/pangrova/shuffle/migration").load().migrate();
        return source;
    }

    static void verifyInstalledRelations(DataSource source) throws Exception {
        assertThat(installedRelations(source)).containsExactlyInAnyOrderEntriesOf(reviewedRelations());
    }

    private static Map<String, String> reviewedRelations() throws Exception {
        var resources = Collections.list(PersistenceStateCatalogTest.class.getClassLoader().getResources(CATALOG));
        assertThat(resources).as("unique reviewed state catalog").hasSize(1);
        Map<String, String> expected = new HashMap<>();
        try (var input = resources.get(0).openStream();
                var reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
            int line = 0;
            for (String text; (text = reader.readLine()) != null; ) {
                line++;
                if (text.isBlank() || text.startsWith("#")) {
                    continue;
                }
                String[] columns = text.split("\t", -1);
                assertThat(columns).as("catalog line %s", line).hasSize(5);
                assertThat(columns[0]).matches("[a-z_][a-z0-9_]*");
                assertThat(columns[1]).matches("[a-z_][a-z0-9_]*");
                assertThat(columns[2]).isIn(KINDS);
                assertThat(columns[3]).isIn(DOMAINS);
                assertThat(columns[4]).isIn(DISPOSITIONS);
                String identity = columns[0] + "." + columns[1];
                assertThat(expected.putIfAbsent(identity, columns[2])).as("unique relation %s", identity).isNull();
            }
        }
        assertThat(expected).isNotEmpty();
        return expected;
    }

    private static Map<String, String> installedRelations(DataSource source) throws SQLException {
        Map<String, String> actual = new HashMap<>();
        try (var connection = source.getConnection();
                var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT namespace.nspname, relation.relname, relation.relkind
                        FROM pg_catalog.pg_class relation
                        JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation.relnamespace
                        WHERE namespace.nspname <> 'information_schema' AND namespace.nspname !~ '^pg_'
                          AND relation.relkind IN ('r', 'p', 'v', 'm')
                        """)) {
            while (rows.next()) {
                String schema = rows.getString(1);
                String name = rows.getString(2);
                // Only the two actual Flyway bookkeeping relations are not business state.
                if ("flyway_schema_history".equals(name) && ("public".equals(schema) || "shuffle".equals(schema))) {
                    continue;
                }
                String identity = schema + "." + name;
                String kind = switch (rows.getString(3)) {
                    case "r" -> "table";
                    case "p" -> "partitioned-table";
                    case "v" -> "view";
                    case "m" -> "materialized-view";
                    default -> throw new IllegalStateException("Unexpected relation kind");
                };
                assertThat(actual.putIfAbsent(identity, kind)).isNull();
            }
        }
        return actual;
    }
}
