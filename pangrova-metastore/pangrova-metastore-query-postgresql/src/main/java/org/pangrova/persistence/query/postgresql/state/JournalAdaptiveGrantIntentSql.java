package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.UUID;

/** Only the caller holding the exact locked live recovery claim may elect the original physical intent. */
final class JournalAdaptiveGrantIntentSql {
    private JournalAdaptiveGrantIntentSql() { }

    static OriginalAdaptiveShuffleIntent read(Connection connection, ExecutionAnchor claim, UUID event, byte[] layout)
            throws SQLException, IOException {
        var bytes = readBytes(connection, claim, event, layout);
        return bytes == null ? null : OriginalAdaptiveShuffleIntent.decode(bytes);
    }

    private static byte[] readBytes(Connection connection, ExecutionAnchor claim, UUID event, byte[] layout)
            throws SQLException {
        try (var read = connection.prepareStatement("""
                SELECT original_adaptive_shuffle_intent FROM query_state_journal
                WHERE event_id = ? AND query_id = ? AND state = 'QUEUED' AND original_adaptive_compute_layout = ?
                """)) {
            read.setObject(1, event);
            read.setString(2, claim.executionId());
            read.setBytes(3, layout);
            try (var row = read.executeQuery()) {
                return row.next() ? row.getBytes(1) : null;
            }
        }
    }

    static boolean reserve(Connection connection, ExecutionAnchor claim, UUID event, byte[] layout, byte[] intent)
            throws SQLException, IOException {
        var previous = readBytes(connection, claim, event, layout);
        if (previous != null && !Arrays.equals(previous, intent)
                && OriginalAdaptiveShuffleIntent.decode(previous).fence() >= claim.fencingToken()) {
            return false;
        }
        try (var update = connection.prepareStatement("""
                UPDATE query_state_journal q SET original_adaptive_shuffle_intent = ?
                FROM execution_anchor a
                WHERE a.execution_id = q.query_id AND q.query_id = ? AND q.event_id = ?
                    AND q.state = 'QUEUED' AND q.original_adaptive_compute_layout = ?
                    AND q.original_result_read_intent IS NULL AND a.expires_at > clock_timestamp()
                    AND q.original_adaptive_shuffle_intent IS NOT DISTINCT FROM ?::bytea
                """)) {
            update.setBytes(1, intent);
            update.setString(2, claim.executionId());
            update.setObject(3, event);
            update.setBytes(4, layout);
            update.setBytes(5, previous);
            return update.executeUpdate() == 1;
        }
    }
}
