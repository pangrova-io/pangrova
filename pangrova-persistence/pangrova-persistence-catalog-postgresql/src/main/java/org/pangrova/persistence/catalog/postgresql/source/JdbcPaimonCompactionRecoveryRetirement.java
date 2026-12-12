package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.operation.JdbcExecutionIdentityLock;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

/** Confirms only a format-owned terminal and its original physical exit, before ordinary execution retirement. */
@Internal
public final class JdbcPaimonCompactionRecoveryRetirement {
    private final JdbcConnectionSource connections;

    public JdbcPaimonCompactionRecoveryRetirement(DataSource data) {
        this.connections = Objects.requireNonNull(data)::getConnection;
    }

    /** Observes whether the original run has a retained Paimon compaction admission. */
    public boolean ownsOriginal(UUID runId) {
        try (var c = connections.open(); var select = c.prepareStatement(
                "SELECT 1 FROM paimon_compaction_admissions WHERE run_id=?")) {
            select.setObject(1, runId);
            try (var rows = select.executeQuery()) {
                return rows.next();
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot route original Paimon compaction recovery", failure);
        }
    }

    /** Advisory discovery only; the publication transaction rechecks the full original evidence. */
    public boolean hasRetainedPreparation(UUID runId) {
        try (var c = connections.open(); var select = c.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM paimon_compaction_admissions a
                    JOIN paimon_catalog_preparations p ON p.fingerprint=a.fingerprint
                    JOIN paimon_catalog_membership_seals s ON s.fingerprint=a.fingerprint
                    WHERE a.run_id=?)
                """)) {
            select.setObject(1, runId);
            try (var rows = select.executeQuery()) {
                if (!rows.next()) throw new SQLException("Missing compaction preparation observation");
                return rows.getBoolean(1);
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot observe retained Paimon preparation", failure);
        }
    }

    /** Advisory discovery only; no preparation or retirement right is inferred. */
    public boolean hasPreparationStart(UUID runId) {
        try (var c = connections.open(); var select = c.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM paimon_compaction_admissions a
                    JOIN paimon_compaction_preparation_starts s ON s.fingerprint=a.fingerprint
                    WHERE a.run_id=?)
                """)) {
            select.setObject(1, runId);
            try (var rows = select.executeQuery()) {
                if (!rows.next()) throw new SQLException("Missing compaction preparation start observation");
                return rows.getBoolean(1);
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot observe original Paimon preparation start", failure);
        }
    }

    /** Observes the complete original physical chain with an untouched metadata phase. */
    public boolean hasCompletedUnstartedPreparation(UUID runId) {
        try (var c = connections.open(); var select = c.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM paimon_compaction_admissions a
                    WHERE a.run_id=? AND paimon_compaction_physical_completion(a)
                      AND NOT EXISTS(SELECT 1 FROM paimon_compaction_preparation_starts s
                          WHERE s.fingerprint=a.fingerprint)
                      AND NOT EXISTS(SELECT 1 FROM paimon_reserved_append_objects o
                          WHERE o.fingerprint=a.fingerprint AND o.compaction_preparation)
                      AND NOT EXISTS(SELECT 1 FROM paimon_catalog_preparations p
                          WHERE p.fingerprint=a.fingerprint)
                      AND NOT EXISTS(SELECT 1 FROM paimon_catalog_membership_seals s
                          WHERE s.fingerprint=a.fingerprint)
                      AND NOT EXISTS(SELECT 1 FROM paimon_catalog_publications p
                          WHERE p.fingerprint=a.fingerprint))
                """)) {
            select.setObject(1, runId);
            try (var rows = select.executeQuery()) {
                if (!rows.next()) throw new SQLException("Missing Paimon metadata preparation recovery observation");
                return rows.getBoolean(1);
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot observe untouched original Paimon metadata phase", failure);
        }
    }

    /** A prepared start alone never permits another metadata submission. */
    public boolean confirmAbandonedPreparation(ExecutionAnchor claim, String holder, long epoch) {
        if (holder == null || holder.isBlank() || epoch <= 0) {
            throw new IllegalArgumentException("Expected an exact successor maintenance lease");
        }
        return confirm(claim, "SELECT confirm_abandoned_paimon_compaction_preparation(?,?,?,?,?,?)", holder, epoch);
    }

    public boolean confirm(ExecutionAnchor claim) {
        return confirm(claim, "SELECT confirm_paimon_compaction_recovery_drained(?,?,?,?)");
    }

    /** No-dispatch recovery is a separate positive terminal decision, not a publication or drain inference. */
    public boolean confirmUnstarted(ExecutionAnchor claim) {
        return confirm(claim, "SELECT confirm_unstarted_worker_compaction_drained(?,?,?,?)");
    }

    private boolean confirm(ExecutionAnchor claim, String decision) {
        return confirm(claim, decision, null, 0);
    }

    private boolean confirm(ExecutionAnchor claim, String decision, String holder, long epoch) {
        UUID runId;
        try {
            runId = UUID.fromString(claim.executionId());
        } catch (IllegalArgumentException notMaintenance) {
            return false;
        }
        if (!runId.toString().equals(claim.executionId())) return false;
        try (var c = connections.open()) {
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            c.setAutoCommit(false);
            try {
                JdbcExecutionIdentityLock.lock(c, claim.executionId());
                boolean confirmed = readDecision(c, runId, claim, decision, holder, epoch);
                c.commit();
                return confirmed;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot confirm original Paimon compaction retirement", failure);
        }
    }

    private static boolean readDecision(Connection connection, UUID runId, ExecutionAnchor claim, String decision,
            String holder, long epoch) throws SQLException {
        try (var statement = connection.prepareStatement(decision)) {
            statement.setObject(1, runId);
            statement.setString(2, claim.ownerId());
            statement.setString(3, claim.ownerIncarnation());
            statement.setLong(4, claim.fencingToken());
            if (holder != null) {
                statement.setString(5, holder);
                statement.setLong(6, epoch);
            }
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new SQLException("Missing compaction recovery retirement decision");
                return rows.getBoolean(1);
            }
        }
    }
}
