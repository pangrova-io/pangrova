package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleEvidence;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.MAX_SHUFFLE_FACT_BYTES;

/** Original SQL admission's immutable provider facts; never confers dispatch or object access. */
final class JournalLiveShuffleEvidenceSql {
    private static final int MAX_LEDGER_SIZE = 262_144;
    private static final String RECORD = """
            WITH payload AS (
                SELECT ?::text AS stage_epoch, ?::text AS registration, ?::text AS publication
            ), proposed AS (
                SELECT q.event_id, q.query_id, coalesce(q.live_read_shuffle_evidence, '{}'::jsonb) e, p.*
                FROM execution_anchor a
                JOIN query_state_journal q ON q.query_id = a.execution_id
                CROSS JOIN payload p
                WHERE a.execution_id = ? AND a.owner_id = ? AND a.owner_incarnation = ? AND a.fencing_token = ?
                    AND a.expires_at > clock_timestamp() AND a.recovery_drain_state = 0
                    AND q.event_id = ? AND q.coordinator_id = a.owner_id AND q.state = 'QUEUED'
                    AND q.live_read_checkpoint IS NOT NULL
                    AND NOT EXISTS (SELECT 1 FROM query_state_journal terminal
                        WHERE terminal.query_id = q.query_id AND terminal.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
            ), updated AS (
                SELECT event_id, query_id, e || jsonb_build_object(stage_epoch, jsonb_build_object(
                        'registration', registration, 'publication',
                        coalesce(publication, e -> stage_epoch ->> 'publication'))) AS evidence
                FROM proposed
                WHERE ((publication IS NULL AND NOT jsonb_exists(e, stage_epoch))
                        OR e -> stage_epoch ->> 'registration' = registration)
                    AND (publication IS NULL OR e -> stage_epoch ->> 'publication' IS NULL
                        OR e -> stage_epoch ->> 'publication' = publication)
            )
            UPDATE query_state_journal q SET live_read_shuffle_evidence = u.evidence
            FROM updated u WHERE q.event_id = u.event_id AND q.query_id = u.query_id
                AND q.state = 'QUEUED' AND octet_length(u.evidence::text) <= 262144
            """;
    private static final String LOCK_OWNER = """
            SELECT recovery_drain_state = 0 AND expires_at > clock_timestamp()
            FROM execution_anchor WHERE execution_id = ? AND owner_id = ?
                AND owner_incarnation = ? AND fencing_token = ?
            FOR UPDATE
            """;

    private JournalLiveShuffleEvidenceSql() { }

    /** Requires a caller-owned transaction; lock the same anchor before taking a fresh snapshot of the journal. */
    static boolean record(Connection connection, ExecutionAnchor owner, UUID event, int stage, long epoch,
            byte[] registration, byte[] publication) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException("Shuffle evidence requires an owned transaction");
        }
        requireBounded(stage, epoch, registration, publication);
        try (var lock = connection.prepareStatement(LOCK_OWNER)) {
            bindOwner(lock, 1, owner);
            try (var row = lock.executeQuery()) {
                if (!row.next() || !row.getBoolean(1)) return false;
            }
        }
        try (var write = connection.prepareStatement(RECORD)) {
            write.setString(1, stage + ":" + epoch);
            write.setString(2, HexFormat.of().formatHex(registration));
            write.setString(3, publication == null ? null : HexFormat.of().formatHex(publication));
            bindOwner(write, 4, owner);
            write.setObject(8, event);
            return write.executeUpdate() == 1;
        }
    }

    private static void bindOwner(java.sql.PreparedStatement statement, int start, ExecutionAnchor owner)
            throws SQLException {
        statement.setString(start, owner.executionId());
        statement.setString(start + 1, owner.ownerId());
        statement.setString(start + 2, owner.ownerIncarnation());
        statement.setLong(start + 3, owner.fencingToken());
    }

    static void requireBounded(int stage, long epoch, byte[] registration, byte[] publication) {
        if (stage < 0 || epoch <= 0 || registration == null || !bounded(registration)
                || (publication != null && !bounded(publication))) {
            throw new IllegalArgumentException("Shuffle evidence requires a bounded attempt");
        }
    }

    static Map<ShuffleAttempt, ShuffleEvidence> decode(String json) throws SQLException {
        if (json == null) return Map.of();
        if (json.length() > MAX_LEDGER_SIZE) throw new SQLException("Original shuffle ledger is too large");
        try {
            var result = new HashMap<ShuffleAttempt, ShuffleEvidence>();
            var ledger = CanonicalJsonMapper.readTree(json);
            if (ledger == null || !ledger.isObject()) throw new IllegalArgumentException("Expected shuffle ledger");
            var fields = ledger.fields();
            while (fields.hasNext()) {
                var pair = fields.next();
                var coordinate = pair.getKey().split(":", -1);
                if (coordinate.length != 2 || !pair.getValue().isObject() || pair.getValue().size() != 2) {
                    throw new IllegalArgumentException("Invalid shuffle ledger entry");
                }
                var attempt = new ShuffleAttempt(Integer.parseInt(coordinate[0]), Long.parseLong(coordinate[1]));
                if (!pair.getKey().equals(attempt.stage() + ":" + attempt.epoch())) {
                    throw new IllegalArgumentException("Noncanonical shuffle coordinate");
                }
                var registration = pair.getValue().path("registration");
                var publication = pair.getValue().path("publication");
                if (!registration.isTextual() || (!publication.isNull() && !publication.isTextual())) {
                    throw new IllegalArgumentException("Invalid shuffle ledger slot");
                }
                result.put(attempt, new ShuffleEvidence(HexFormat.of().parseHex(registration.textValue()),
                        publication.isNull() ? null : HexFormat.of().parseHex(publication.textValue())));
            }
            return Map.copyOf(result);
        } catch (java.io.IOException | IllegalArgumentException failure) {
            throw new SQLException("Invalid original shuffle ledger", failure);
        }
    }

    private static boolean bounded(byte[] bytes) {
        return bytes.length > 0 && bytes.length <= MAX_SHUFFLE_FACT_BYTES;
    }
}
