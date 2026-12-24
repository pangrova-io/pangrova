package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.persistence.workflow.api.maintenance.PaimonCompactionRecoveryRetirement;
import org.pangrova.persistence.workflow.api.maintenance.enums.PaimonCompactionPreparationPhase;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The empty migrated catalog has no prepared original to recover; no serving source is synthesized. */
@Tag("integration")
class JdbcPaimonPreparedRecoveryMigrationTest extends ContainerTestBase {
    @Test
    void noOriginalPreparationDoesNotProduceAPublication() throws Exception {
        verifyEmptySelection(MigratedPostgres.create());
    }

    @Test
    void ordinaryClaimWithNoFormatTerminalRemainsOwned() throws Exception {
        verifyUnresolvedRetirement(MigratedPostgres.create());
    }

    static void verifyUnresolvedRetirement(DataSource db) {
        UUID runId = UUID.randomUUID();
        var anchors = new JdbcExecutionAnchorStore(db);
        Duration duration = Duration.ofMinutes(5);
        var original = anchors.tryAcquire(runId.toString(), "original", "original-incarnation", duration)
                .orElseThrow();
        assertThat(anchors.yield(original)).isTrue();
        var claim = anchors.claimExpired("successor", "successor-incarnation", duration, 256).stream()
                .filter(grant -> grant.executionId().equals(runId.toString())).findFirst().orElseThrow();
        PaimonCompactionRecoveryRetirement recovery = new JdbcPaimonCompactionRecoveryRetirement(db);
        assertThat(recovery.ownsOriginal(runId)).isFalse();
        assertThat(recovery.observePreparation(runId)).isEqualTo(PaimonCompactionPreparationPhase.PENDING);
        assertThat(recovery.confirm(claim)).isFalse();
        assertThat(anchors.current(claim.executionId())).isPresent();
        assertThat(anchors.isQueryRetired(claim.executionId())).isFalse();
        // No physical task was admitted in this ordinary backend fixture.
        assertThat(anchors.release(claim)).isTrue();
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
