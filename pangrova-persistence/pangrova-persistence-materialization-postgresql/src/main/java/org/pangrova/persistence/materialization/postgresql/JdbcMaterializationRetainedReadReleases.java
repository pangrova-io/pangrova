package org.pangrova.persistence.materialization.postgresql;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.materialization.RetainedReadRelease;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.enums.RetainedReadRole;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadReleaseStore;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Durable per-role release intent and atomic complete original member settlement. */
public final class JdbcMaterializationRetainedReadReleases implements MaterializationRetainedReadReleaseStore {
    private final JdbcMaterializationSql sql;

    public JdbcMaterializationRetainedReadReleases(DataSource dataSource) {
        sql = new JdbcMaterializationSql(dataSource);
    }

    @Override
    public List<PendingMember> pendingAfter(Optional<PendingMember> after, int limit) {
        Objects.requireNonNull(after, "after");
        if (limit < 1 || limit > MAX_CANDIDATE_PAGE) {
            throw new IllegalArgumentException("Invalid retained release candidate page size");
        }
        // This is a retry hint only. The exact original V205 transaction takes the attempt lock again.
        return List.copyOf(sql.queryList("list pending retained read releases", """
                SELECT h.attempt_id,h.role
                FROM materialization.retained_execution_drain_receipts d
                JOIN materialization.attempts a ON a.attempt_id=d.attempt_id
                JOIN materialization.retained_read_holds h ON h.attempt_id=d.attempt_id
                WHERE (a.state IN ('PUBLISHED','FAILED','ABANDONED','SUPERSEDED')
                    OR (a.state='QUARANTINED' AND d.scope_kind='ALLOCATION_ONLY')) AND h.state='HELD'
                    AND NOT EXISTS (SELECT 1 FROM materialization.retained_read_release_completions c
                        WHERE c.attempt_id=d.attempt_id)
                    AND NOT EXISTS (SELECT 1 FROM materialization.retained_read_releases r
                        WHERE r.attempt_id=h.attempt_id AND r.role=h.role AND r.state='RELEASED')
                    AND (CAST(? AS uuid) IS NULL OR h.attempt_id>CAST(? AS uuid)
                        OR (h.attempt_id=CAST(? AS uuid) AND h.role<CAST(? AS varchar)))
                ORDER BY h.attempt_id,h.role DESC
                LIMIT ?
                """, statement -> {
                    UUID attempt = after.map(value -> value.attempt().value()).orElse(null);
                    statement.setObject(1, attempt);
                    statement.setObject(2, attempt);
                    statement.setObject(3, attempt);
                    statement.setString(4, after.map(value -> value.role().name()).orElse(null));
                    statement.setInt(5, limit);
                }, row -> new PendingMember(new AttemptId(row.getObject(1, UUID.class)),
                        RetainedReadRole.valueOf(row.getString(2)))));
    }

    @Override
    public Intent begin(AttemptId attempt, RetainedReadRole role) {
        Objects.requireNonNull(attempt, "attempt");
        Objects.requireNonNull(role, "role");
        return sql.inTransaction("begin retained read release", connection -> {
            var original = lockOriginal(connection, attempt);
            original.selection(role);
            var existing = read(connection, original, role);
            if (existing.isPresent()) return existing.orElseThrow();
            try (var statement = connection.prepareStatement("""
                    INSERT INTO materialization.retained_read_releases (attempt_id,role,terminal_event_id)
                    SELECT d.attempt_id,?,d.terminal_event_id FROM materialization.retained_execution_drain_receipts d
                    WHERE d.attempt_id=?
                    """)) {
                statement.setString(1, role.name());
                statement.setObject(2, attempt.value());
                if (statement.executeUpdate() != 1) throw conflict();
            }
            return read(connection, original, role).orElseThrow(JdbcMaterializationRetainedReadReleases::conflict);
        });
    }

    @Override
    public Intent confirm(Intent expected, RetainedReadRelease.Receipt observed, String catalogSha256) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(observed, "observed");
        Objects.requireNonNull(catalogSha256, "catalogSha256");
        if (!observed.matches(expected.request())
                || !Sha256Digests.equalSha256(catalogSha256, expected.selection().identity().catalogSha256())) {
            throw conflict();
        }
        return sql.inTransaction("confirm retained read release", connection -> {
            var attempt = expected.scope().attempt();
            var role = expected.selection().role();
            var original = lockOriginal(connection, attempt);
            var old = read(connection, original, role).orElseThrow(JdbcMaterializationRetainedReadReleases::conflict);
            if (!old.request().equals(expected.request()) || !old.terminalEvent().equals(expected.terminalEvent())
                    || !old.scope().equals(expected.scope()) || !old.selection().equals(expected.selection())) {
                throw conflict();
            }
            if (old.confirmed()) return old;
            try (var statement = connection.prepareStatement("""
                    UPDATE materialization.retained_read_releases SET state='RELEASED', observed_catalog_sha256=?,
                        observed_table_uuid=?, observed_table_location=?, observed_snapshot=?, observed_pin_owner=?,
                        observed_metadata_location=?
                    WHERE attempt_id=? AND role=? AND intent_id=? AND state='RELEASING'
                    """)) {
                statement.setString(1, catalogSha256);
                statement.setObject(2, observed.observedTableUuid());
                statement.setString(3, observed.observedTableLocation());
                statement.setLong(4, observed.selectedSnapshot());
                statement.setString(5, observed.pin().pinOwner());
                statement.setString(6, observed.observedMetadataLocation());
                statement.setObject(7, attempt.value());
                statement.setString(8, role.name());
                statement.setObject(9, old.id());
                if (statement.executeUpdate() != 1) throw conflict();
            }
            completeIfAllConfirmed(connection, attempt);
            return read(connection, original, role).orElseThrow(JdbcMaterializationRetainedReadReleases::conflict);
        });
    }

    private static void completeIfAllConfirmed(Connection connection, AttemptId attempt) throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO materialization.retained_read_release_completions (attempt_id,terminal_event_id)
                SELECT d.attempt_id,d.terminal_event_id FROM materialization.retained_execution_drain_receipts d
                WHERE d.attempt_id=? AND (SELECT count(*) FROM materialization.retained_read_releases r
                    WHERE r.attempt_id=d.attempt_id AND r.state='RELEASED')
                    =(SELECT count(*) FROM materialization.retained_read_holds h WHERE h.attempt_id=d.attempt_id)
                AND NOT EXISTS (SELECT 1 FROM materialization.retained_read_release_completions c
                    WHERE c.attempt_id=d.attempt_id)
                """)) {
            statement.setObject(1, attempt.value());
            statement.executeUpdate();
        }
    }

    private static MaterializationRetainedReadHolds lockOriginal(Connection connection, AttemptId attempt)
            throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT attempt_id FROM materialization.require_retained_release_ready(?)")) {
            statement.setObject(1, attempt.value());
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !attempt.value().equals(rows.getObject(1, UUID.class))) throw conflict();
            }
        }
        return JdbcMaterializationRetainedReadHolds.read(connection, attempt)
                .orElseThrow(JdbcMaterializationRetainedReadReleases::conflict).reservation();
    }

    private static Optional<Intent> read(Connection connection, MaterializationRetainedReadHolds original,
            RetainedReadRole role)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT intent_id,terminal_event_id,state,observed_metadata_location
                FROM materialization.retained_read_releases WHERE attempt_id=? AND role=?
                """)) {
            statement.setObject(1, original.scope().attempt().value());
            statement.setString(2, role.name());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var location = Optional.ofNullable(rows.getString("observed_metadata_location"));
                if (location.isPresent() != "RELEASED".equals(rows.getString("state"))) throw conflict();
                return Optional.of(new Intent(rows.getObject("intent_id", UUID.class),
                        rows.getObject("terminal_event_id", UUID.class), original.scope(), original.selection(role),
                        location));
            }
        }
    }

    private static MaterializationException conflict() {
        return MaterializationException.requestRejected("Conflicting retained read release authority or receipt");
    }
}
