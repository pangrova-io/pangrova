package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The empty migrated catalog has no prepared original to recover; no serving source is synthesized. */
@Tag("integration")
class JdbcPaimonPreparedRecoveryMigrationTest extends ContainerTestBase {
    @Test
    void noOriginalPreparationDoesNotProduceAPublication() throws Exception {
        verifyEmptySelection(MigratedPostgres.create());
    }

    static void verifyEmptySelection(DataSource db) throws SQLException {
        // A normal unpopulated backend must evaluate its actual decision predicate, not
        // treat a newly acquired successor as evidence that physical work was retained.
        try (var c = db.getConnection(); var statement = c.prepareStatement(
                "SELECT require_live_paimon_compaction_recovery_decision(?,?,?,?,?,?,?,?)")) {
            statement.setString(1, "a".repeat(64));
            statement.setString(2, "coordinator");
            statement.setString(3, "incarnation");
            statement.setLong(4, 1);
            statement.setString(5, "lease");
            statement.setLong(6, 1);
            statement.setObject(7, UUID.randomUUID());
            statement.setLong(8, 1);
            assertThatThrownBy(statement::execute).isInstanceOf(SQLException.class)
                    .hasMessageContaining("complete original preparation");
        }
    }
}
