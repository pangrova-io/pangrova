package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

/** Pauses only the terminal acknowledgement after the original Stage publication commits in the fixture database. */
final class FrozenStageTerminalGate implements AutoCloseable {
    private final DataSource database;
    private final UUID importId;
    private final Connection lock;

    private FrozenStageTerminalGate(DataSource database, UUID importId, Connection lock) {
        this.database = database;
        this.importId = importId;
        this.lock = lock;
    }

    static FrozenStageTerminalGate install(DataSource database, UUID importId) throws SQLException {
        var lock = database.getConnection();
        try (var statement = lock.createStatement()) {
            statement.execute("SELECT pg_advisory_lock(161, 216)");
            statement.execute("""
                    CREATE FUNCTION fixture_pause_frozen_stage_terminal() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        PERFORM pg_advisory_xact_lock(161, 216);
                        RETURN NEW;
                    END;
                    $$
                    """);
            // importId is a parsed UUID, not a SQL string supplied by the fixture caller.
            statement.execute("""
                    CREATE TRIGGER fixture_pause_frozen_stage_terminal
                    BEFORE UPDATE OF terminal ON stage_import_jobs FOR EACH ROW
                    WHEN (NEW.import_id = '%s'::uuid AND OLD.terminal IS NULL AND NEW.terminal = 'PUBLISHED')
                    EXECUTE FUNCTION fixture_pause_frozen_stage_terminal()
                    """.formatted(importId));
            return new FrozenStageTerminalGate(database, importId, lock);
        } catch (SQLException | RuntimeException failure) {
            try {
                lock.close();
            } catch (SQLException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    record Snapshot(long version, String manifestSha256, String fingerprint) {}

    Snapshot awaitCommittedBeforeTerminal(Duration timeout) {
        return Awaitility.await("official FILE snapshot committed; parent terminal update blocked")
                .atMost(timeout).until(this::committedBeforeTerminal, Optional::isPresent).orElseThrow();
    }

    private Optional<Snapshot> committedBeforeTerminal() throws SQLException {
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT m.snapshot_version,m.snapshot_manifest_sha256,m.commit_identity
                FROM stage_import_jobs j JOIN stage_import_manifests m USING(import_id)
                WHERE j.import_id=? AND j.terminal IS NULL AND m.snapshot_version IS NOT NULL
                    AND EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' AND classid=161
                        AND objid=216 AND objsubid=2 AND NOT granted)
                """)) {
            query.setObject(1, importId);
            try (var row = query.executeQuery()) {
                return row.next() ? Optional.of(new Snapshot(row.getLong(1), row.getString(2), row.getString(3)))
                        : Optional.empty();
            }
        }
    }

    /** The old process is already dead when the replacement Coordinator is allowed to acknowledge. */
    void release() throws SQLException {
        if (lock.isClosed()) return;
        try (var statement = lock.createStatement();
                var result = statement.executeQuery("SELECT pg_advisory_unlock(161, 216)")) {
            if (!result.next() || !result.getBoolean(1)) {
                throw new IllegalStateException("Fixture did not own the terminal acknowledgement gate");
            }
        } finally {
            lock.close();
        }
    }

    @Override
    public void close() throws SQLException {
        try {
            release();
        } finally {
            try (var connection = database.getConnection(); var statement = connection.createStatement()) {
                statement.execute("DROP TRIGGER IF EXISTS fixture_pause_frozen_stage_terminal ON stage_import_jobs");
                statement.execute("DROP FUNCTION IF EXISTS fixture_pause_frozen_stage_terminal()");
            }
        }
    }
}
