package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Actual PostgreSQL acknowledgement failure on a private copy of the start schema.
 * This fixture never creates a serving catalog owner or qualifies a physical SDK stage.
 */
@Tag("integration")
class JdbcPaimonCommitAcknowledgementTest extends ContainerTestBase {
    @Test
    void confirmsOnlyTheExactCommittedReceiptAfterLostReply() throws Exception {
        verifyReceiptLifecycle(MigratedPostgres.create());
    }

    static void verifyReceiptLifecycle(DataSource db) throws SQLException {
        String fixture = "prepare_receipt_fixture_" + UUID.randomUUID().toString().replace("-", "");
        try (var c = db.getConnection(); var sql = c.createStatement()) {
            sql.execute("CREATE TABLE " + fixture
                    + " (LIKE paimon_compaction_preparation_starts INCLUDING DEFAULTS INCLUDING INDEXES)");
        }
        try {
            var once = new AtomicInteger();
            UUID admitted = UUID.randomUUID();
            var committed = JdbcPaimonCommitAcknowledgement.confirm(() -> {
                once.incrementAndGet();
                return start(db, fixture, "a".repeat(64), admitted, true);
            }, () -> observe(db, fixture, "a".repeat(64), admitted));
            assertThat(committed).isEqualTo(admitted);
            assertThat(once).hasValue(1);

            // Another ordinary invocation never borrows a start retained by its predecessor.
            UUID next = UUID.randomUUID();
            assertThatThrownBy(() -> JdbcPaimonCommitAcknowledgement.confirm(
                    () -> start(db, fixture, "a".repeat(64), next, false),
                    () -> observe(db, fixture, "a".repeat(64), next)))
                    .hasMessage("Original preparation already started");
            assertThat(observe(db, fixture, "a".repeat(64), admitted)).contains(admitted);

            // A transaction that rolls back has no successful durable result.
            UUID absent = UUID.randomUUID();
            var original = new IllegalStateException("Controlled preparation rollback");
            assertThatThrownBy(() -> JdbcPaimonCommitAcknowledgement.confirm(
                    () -> rollback(db, fixture, "b".repeat(64), absent, original),
                    () -> observe(db, fixture, "b".repeat(64), absent))).isSameAs(original);
            assertThat(observe(db, fixture, "b".repeat(64), absent)).isEmpty();
        } finally {
            try (var c = db.getConnection(); var sql = c.createStatement()) {
                sql.execute("DROP TABLE " + fixture);
            }
        }
    }

    private static UUID start(DataSource db, String table, String fingerprint, UUID receipt, boolean loseReply) {
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            try (var insert = c.prepareStatement("INSERT INTO " + table
                    + "(fingerprint,start_receipt_id) VALUES(?,?) ON CONFLICT(fingerprint) DO NOTHING")) {
                insert.setString(1, fingerprint);
                insert.setObject(2, receipt);
                if (insert.executeUpdate() != 1) {
                    c.rollback();
                    throw new IllegalStateException("Original preparation already started");
                }
                c.commit();
                if (loseReply) throw new SQLException("Controlled post-commit acknowledgement loss");
                return receipt;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Preparation transaction did not acknowledge", failure);
        }
    }

    private static UUID rollback(DataSource db, String table, String fingerprint, UUID receipt,
            RuntimeException original) {
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            try (var insert = c.prepareStatement("INSERT INTO " + table
                    + "(fingerprint,start_receipt_id) VALUES(?,?)")) {
                insert.setString(1, fingerprint);
                insert.setObject(2, receipt);
                assertThat(insert.executeUpdate()).isOne();
                c.rollback();
                throw original;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException(failure);
        }
    }

    private static Optional<UUID> observe(DataSource db, String table, String fingerprint, UUID receipt) {
        try (var c = db.getConnection(); var select = c.prepareStatement("SELECT start_receipt_id FROM "
                + table + " WHERE fingerprint=? AND start_receipt_id=?")) {
            select.setString(1, fingerprint);
            select.setObject(2, receipt);
            try (var rows = select.executeQuery()) {
                return rows.next() ? Optional.of(rows.getObject(1, UUID.class)) : Optional.empty();
            }
        } catch (SQLException failure) {
            throw new IllegalStateException(failure);
        }
    }
}
