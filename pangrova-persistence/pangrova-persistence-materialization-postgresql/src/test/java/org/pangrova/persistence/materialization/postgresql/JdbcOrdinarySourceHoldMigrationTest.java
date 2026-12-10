package org.pangrova.persistence.materialization.postgresql;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The existing planned history remains distinct from new physical acquisition evidence. */
class JdbcOrdinarySourceHoldMigrationTest extends ContainerTestBase {
    @Test
    void freshDatabaseKeepsOrdinaryTargetHistoryInItsOriginalContract() throws Exception {
        verifyFresh(MigratedPostgres.create());
    }

    @Test
    void originalOrdinaryHistorySurvivesTheCompleteMigrationSequence() throws Exception {
        verifyUpgrade(SharedPostgres.productionTopologyDataSource("ordinary_source_hold_upgrade"));
    }

    static void verifyFresh(DataSource source) throws Exception {
        JdbcMaterializationRepositoryTest.exerciseConservativeRetention(source);
        verifyLegacyEvidence(source);
    }

    static void verifyUpgrade(DataSource source) throws Exception {
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("308").load().migrate();
        JdbcMaterializationRepositoryTest.exerciseConservativeRetention(source);
        List<String> original = originalRows(source, false);
        List<String> relations = materializationRelations(source);
        assertThat(original).hasSize(3);
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        assertThat(originalRows(source, true)).containsExactlyElementsOf(original);
        assertThat(materializationRelations(source)).containsExactlyElementsOf(relations);
        verifyLegacyEvidence(source);
    }

    private static List<String> originalRows(DataSource source, boolean migrated) throws SQLException {
        String sql = migrated ? """
                SELECT (to_jsonb(p) - 'endpoint_role' - 'evidence_contract' - 'selected_hold'
                    - 'acquired_hold' - 'release_observation')::text
                FROM materialization.source_pins p
                ORDER BY attempt_id, connector_id, catalog_name, schema_name, table_name
                """ : """
                SELECT to_jsonb(p)::text FROM materialization.source_pins p
                ORDER BY attempt_id, connector_id, catalog_name, schema_name, table_name
                """;
        try (var connection = source.getConnection(); var statement = connection.prepareStatement(sql);
                var rows = statement.executeQuery()) {
            var result = new ArrayList<String>();
            while (rows.next()) {
                result.add(rows.getString(1));
            }
            return List.copyOf(result);
        }
    }

    private static List<String> materializationRelations(DataSource source) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT table_name FROM information_schema.tables"
                        + " WHERE table_schema='materialization' ORDER BY table_name")) {
            var result = new ArrayList<String>();
            while (rows.next()) {
                result.add(rows.getString(1));
            }
            return List.copyOf(result);
        }
    }

    private static void verifyLegacyEvidence(DataSource source) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT endpoint_role, evidence_contract, p.state,"
                        + " selected_hold, acquired_hold, release_observation,"
                        + " a.ordinary_source_hold_drain_receipt FROM materialization.source_pins p"
                        + " JOIN materialization.attempts a ON a.attempt_id=p.attempt_id ORDER BY p.attempt_id")) {
            int count = 0;
            while (rows.next()) {
                assertThat(rows.getString(1)).isEqualTo("TARGET");
                assertThat(rows.getInt(2)).isZero();
                assertThat(rows.getString(3)).isEqualTo("ACQUIRED");
                for (int column = 4; column <= 7; column++) {
                    assertThat(rows.getBytes(column)).isNull();
                }
                count++;
            }
            assertThat(count).isEqualTo(3);
        }
    }
}
