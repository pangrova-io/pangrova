package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveLayoutHeader;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.JournalSessionPayload;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;

/** Edits only the existing adaptive attempt slot, under its exact locked issuing anchor. */
final class JournalAdaptivePublicationSql {
    private JournalAdaptivePublicationSql() { }

    static boolean publish(Connection connection, ExecutionAnchor claim, String tenant, QueryAcceptanceRequest retry,
            OriginalAdaptiveLayoutHeader layout, byte[] saved, long generation, byte[] registration, byte[] proof)
            throws SQLException {
        try (var read = connection.prepareStatement("""
                SELECT q.session_json FROM query_state_journal q
                WHERE q.event_id = ? AND q.query_id = ? AND q.state = 'QUEUED' AND q.principal = ?
                    AND q.idempotency_key_digest = ? AND q.request_fingerprint = ?
                    AND q.original_adaptive_compute_layout = ? AND q.original_result_read_intent IS NULL
                    AND NOT EXISTS (SELECT 1 FROM query_state_journal terminal
                        WHERE terminal.query_id = q.query_id AND terminal.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
                """)) {
            read.setObject(1, layout.admission());
            read.setString(2, claim.executionId());
            read.setString(3, retry.principal());
            read.setString(4, retry.idempotencyKeyDigest());
            read.setString(5, retry.requestFingerprint());
            read.setBytes(6, saved);
            try (var row = read.executeQuery()) {
                if (!row.next() || !JournalSessionPayload.matchesAdmittedSubject(
                        claim.executionId(), tenant, retry.principal(), row.getString(1))) {
                    return false;
                }
            }
        }
        var slot = layout.computeStage() + ":" + generation;
        var hex = HexFormat.of();
        var encoded = hex.formatHex(proof);
        try (var write = connection.prepareStatement("""
                WITH payload AS (
                    SELECT ?::text slot, ?::text registration, ?::text publication
                ), proposed AS (
                    SELECT q.event_id, q.query_id, jsonb_set(q.live_read_shuffle_evidence, ARRAY[p.slot, 'publication'],
                        to_jsonb(p.publication), false) AS evidence
                    FROM query_state_journal q JOIN execution_anchor a ON a.execution_id = q.query_id
                    CROSS JOIN payload p
                    WHERE q.event_id = ? AND q.query_id = ? AND q.state = 'QUEUED'
                        AND a.expires_at > clock_timestamp() AND a.recovery_drain_state = 1
                        AND q.live_read_shuffle_evidence -> p.slot ->> 'registration' = p.registration
                        AND (q.live_read_shuffle_evidence -> p.slot ->> 'publication' IS NULL
                            OR q.live_read_shuffle_evidence -> p.slot ->> 'publication' = p.publication)
                )
                UPDATE query_state_journal q SET live_read_shuffle_evidence = p.evidence
                FROM proposed p WHERE q.event_id = p.event_id AND q.query_id = p.query_id AND q.state = 'QUEUED'
                    AND octet_length(p.evidence::text) <= 262144
                """)) {
            write.setString(1, slot);
            write.setString(2, hex.formatHex(registration));
            write.setString(3, encoded);
            write.setObject(4, layout.admission());
            write.setString(5, claim.executionId());
            return write.executeUpdate() == 1;
        }
    }
}
