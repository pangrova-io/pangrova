package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.protocol.catalog.OriginalSdkWriteIssuance;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergCdcIssuedWrite;
import org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort.NativeWinnerIssuance;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;
import java.util.List;
import java.util.ArrayList;

/** Shared V156 exact original Worker issuance lookup; accepts no inferred current provider version. */
final class JdbcOriginalWorkerIssuance {
    private JdbcOriginalWorkerIssuance() {}

    static UUID requireEvent(Connection c, OriginalSdkWriteIssuance a) throws SQLException {
        var event = requireFinishedEvent(c, a.executionId(), a.taskId(), row -> matchesIssuance(row, a));
        if (a.requiresExclusiveWriter()) {
            requireExclusiveOriginalWriter(c, a);
        }
        return event;
    }

    /** Joins a typed Native original-input winner to the same V156 event inventory. */
    static UUID requireNativeInputEvent(Connection c, NativeWinnerIssuance winner) throws SQLException {
        return requireFinishedEvent(c, winner.executionId(), winner.taskId(), row -> {
            try {
                boolean exact = winner.matchesOriginalSeal(row.getBytes("admission_seal"),
                        row.getString("coordinator_id"), row.getString("owner_incarnation"),
                        row.getLong("owner_fencing_token"));
                return row.getBoolean("finished_or_retired") && exact
                        && winner.inventory().equals(CanonicalJsonMapper.readValue(
                                row.getString("physical_write_allocation"), PhysicalWriteIssuance.class));
            } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
                throw new IllegalStateException("Malformed retained Native original-input issuance", malformed);
            }
        });
    }

    @FunctionalInterface
    private interface Match {
        boolean test(ResultSet row) throws SQLException;
    }

    private static UUID requireFinishedEvent(Connection c, String executionId, String taskId, Match match)
            throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT i.*, (i.retired OR EXISTS (
                    SELECT 1 FROM task_state_journal t
                    WHERE t.query_id=i.query_id AND t.task_id=i.task_id AND t.worker_id=i.worker_id
                    AND t.coordinator_id=i.coordinator_id AND t.owner_incarnation=i.owner_incarnation
                    AND t.owner_fencing_token=i.owner_fencing_token AND t.state='FINISHED' AND t.report_sequence>0
                )) AS finished_or_retired
                FROM physical_write_issuance_inventory i WHERE i.query_id=? AND i.task_id=?
                """)) {
            read.setString(1, executionId);
            read.setString(2, taskId);
            try (var row = read.executeQuery()) {
                if (!row.next() || !match.test(row)) {
                    throw new IllegalStateException("Worker receipt has no exact durable issued and finished attempt");
                }
                UUID event = row.getObject("event_id", UUID.class);
                if (row.next()) throw new IllegalStateException("Ambiguous durable SDK Worker issuance");
                return event;
            }
        }
    }

    /** Current live original issuance is distinct from the historical finished receipt adoption inventory. */
    static UUID requireActive(Connection c, IcebergIssuedWrite original) throws SQLException {
        return requireActive(c, original, original.seal().getDeadlineEpochMs());
    }

    static UUID requireActive(Connection c, IcebergCdcIssuedWrite original) throws SQLException {
        var event = requireActive(c, original, original.original().seal().getDeadlineEpochMs());
        requireExclusiveOriginalWriter(c, original);
        return event;
    }

    static UUID requireActive(Connection c, PaimonIssuedWrite a) throws SQLException {
        return requireActive(c, a, a.deadlineEpochMs());
    }

    static UUID requireActive(Connection c, PaimonFixedIssuedOutputs a) throws SQLException {
        var event = requireActive(c, a, a.original().deadlineEpochMs());
        if (a.requiresExclusiveWriter()) requireExclusiveOriginalWriter(c, a);
        return event;
    }

    /** Format-owned exclusive mutation uses one issued writer in the existing retained inventory. */
    private static void requireExclusiveOriginalWriter(Connection c, OriginalSdkWriteIssuance allocation)
            throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT count(*) FROM physical_write_issuance_inventory i
                WHERE i.query_id=? AND i.physical_write_allocation->>'provider'=?
                  AND i.physical_write_allocation->>'catalogName'=?
                  AND i.physical_write_allocation->>'targetTable'=?
                """)) {
            read.setString(1, allocation.executionId());
            read.setString(2, allocation.format());
            read.setString(3, allocation.deployment().catalog());
            read.setString(4, allocation.qualifiedTable());
            try (var rows = read.executeQuery()) {
                if (!rows.next() || rows.getLong(1) != 1) {
                    throw new IllegalStateException(
                            allocation.format() + " original mutation is not its sole issued writer");
                }
            }
        }
    }

    private static UUID requireActive(Connection c, OriginalSdkWriteIssuance a, long deadline) throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT t.event_id,t.coordinator_id,t.owner_incarnation,t.owner_fencing_token,
                       t.admission_seal,t.physical_write_allocation
                FROM task_state_journal t
                JOIN execution_anchor a ON a.execution_id=t.query_id
                WHERE t.query_id=? AND t.task_id=? AND t.state='SCHEDULED' AND t.report_sequence=0
                  AND t.recovery_drain_receipt IS NULL
                  AND extract(epoch FROM clock_timestamp())*1000 < ?
                  AND a.owner_id=t.coordinator_id AND a.owner_incarnation=t.owner_incarnation
                  AND a.fencing_token=t.owner_fencing_token AND a.expires_at>clock_timestamp()
                  AND NOT EXISTS (SELECT 1 FROM task_state_journal terminal WHERE terminal.query_id=t.query_id
                      AND terminal.task_id=t.task_id AND terminal.owner_incarnation=t.owner_incarnation
                      AND terminal.owner_fencing_token=t.owner_fencing_token
                      AND terminal.report_sequence>0 AND terminal.state IN ('FINISHED','FAILED','CANCELLED'))
                FOR SHARE OF t,a
                """)) {
            read.setString(1, a.executionId());
            read.setString(2, a.taskId());
            read.setLong(3, deadline);
            try (var row = read.executeQuery()) {
                if (!row.next() || !matchesOriginal(row, a)) {
                    throw new IllegalStateException("SDK source has no exact active original task issuance");
                }
                UUID event = row.getObject("event_id", UUID.class);
                if (row.next()) throw new IllegalStateException("Ambiguous active SDK Worker issuance");
                return event;
            }
        }
    }

    private static boolean matchesIssuance(ResultSet row, OriginalSdkWriteIssuance a) throws SQLException {
        return row.getBoolean("finished_or_retired") && matchesOriginal(row, a);
    }

    static boolean matchesOriginal(ResultSet row, OriginalSdkWriteIssuance a) throws SQLException {
        return a.matchesOriginalOwner(row.getString("coordinator_id"), row.getString("owner_incarnation"),
                        row.getLong("owner_fencing_token"))
                && a.matchesCanonicalSeal(row.getBytes("admission_seal"))
                && sameAllocation(row.getString("physical_write_allocation"), a);
    }

    static boolean sameAllocation(String encoded, OriginalSdkWriteIssuance a) {
        try {
            var row = CanonicalJsonMapper.readTree(encoded);
            return a.format().equals(row.path("provider").asText())
                    && a.tenant().equals(row.path("tenantId").asText())
                    && a.deployment().catalog().equals(row.path("catalogName").asText())
                    && a.deployment().incarnation().equals(row.path("catalogIncarnation").asText())
                    && a.deployment().revision() == row.path("catalogRevision").asLong(-1)
                    && a.qualifiedTable().equals(row.path("targetTable").asText())
                    && Sha256Digests.equalSha256(a.outputHandleSha256(), row.path("outputHandleSha256").asText())
                    && a.baseSnapshot() == row.path("baseSnapshotId").asLong(Long.MIN_VALUE)
                    && a.executionId().equals(row.path("writeId").asText())
                    && Sha256Digests.equalSha256(a.generation(), row.path("generation").asText())
                    && a.uri().equals(row.path("objectLocation").asText())
                    && a.uris().equals(locations(row))
                    && Sha256Digests.equalSha256(a.allocationSha256(), row.path("allocationSha256").asText());
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new IllegalStateException("Malformed original physical issuance inventory", malformed);
        }
    }

    private static List<String> locations(com.fasterxml.jackson.databind.JsonNode row) {
        var nodes = row.get("outputLocations");
        if (nodes == null) return List.of(row.path("objectLocation").asText());
        if (!nodes.isArray()) return List.of();
        var result = new ArrayList<String>(nodes.size());
        for (var node : nodes) {
            if (!node.isTextual()) return List.of();
            result.add(node.textValue());
        }
        return List.copyOf(result);
    }
}
