package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCatalogPublication.Operation;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;

/** The actual elected original journal envelope adopts its immutable V156 task output into V192. */
final class JdbcIcebergWorkerReceipts {
    private static final long MAX_FRAGMENT_BYTES = 64L * 1024 * 1024;

    private JdbcIcebergWorkerReceipts() {}

    static List<CatalogWriteObjectReservation.Recorded> adopt(Connection c, WriteCommitEntry intent,
            CatalogWriteObjectReservation.Plan plan, Consumer<String> requireUri) throws SQLException {
        var result = new ArrayList<CatalogWriteObjectReservation.Recorded>();
        for (var worker : originalWorkers(c, intent, plan, requireUri)) {
            result.add(JdbcWriteReservedObjectRows.adopt(c, plan, worker.event(), worker.receipt().object()));
        }
        return List.copyOf(result);
    }

    /**
     * Even a direct private candidate publication must not bypass the issued ACK association by creating a
     * separate post-PUT ordinary slot. Older raw SDK fragment writers retain their original V192 path.
     */
    static void requireVerified(Connection c, WriteCommitEntry intent, CatalogWriteObjectReservation.Plan plan)
            throws SQLException {
        if (intent.fragments().stream().noneMatch(IcebergWorkerWriteReceipt::isEnvelope)) return;
        for (var worker : originalWorkers(c, intent, plan, ignored -> {})) {
            JdbcWriteReservedObjectRows.requireVerifiedAdopted(c, plan, worker.event(), worker.receipt().object());
        }
    }

    private record Worker(UUID event, IcebergWorkerWriteReceipt receipt) {}

    private static List<Worker> originalWorkers(Connection c, WriteCommitEntry intent,
            CatalogWriteObjectReservation.Plan plan, Consumer<String> requireUri) throws SQLException {
        var fragments = recognizedOriginal(intent);
        var operation = Operation.require(intent.writeMode(), intent.baseSnapshotId());
        String handle = IcebergIssuedWrite.originalOutputHandleSha256(intent.writeOutputBinding());
        var result = new ArrayList<Worker>(fragments.size());
        var tasks = new HashSet<String>();
        for (byte[] bytes : fragments) {
            var receipt = IcebergWorkerWriteReceipt.decode(bytes);
            receipt.requireOperation(operation);
            var allocation = receipt.restoreAllocation(plan, handle);
            requireOriginalOwner(intent, allocation);
            requireUri.accept(allocation.uri());
            if (!tasks.add(allocation.taskId())) {
                throw new IllegalArgumentException("Original Iceberg winners repeat an issued attempt");
            }
            result.add(new Worker(issuedEvent(c, allocation), receipt));
        }
        return List.copyOf(result);
    }

    private static List<byte[]> recognizedOriginal(WriteCommitEntry intent) {
        var fragments = intent.fragments();
        if (intent.copyFile() != null || intent.cdcSource() != null
                || fragments.isEmpty() || fragments.size() > IcebergCatalogPublication.MAX_MEMBERS) {
            throw new IllegalArgumentException("Iceberg Worker adoption requires original bounded ordinary winners");
        }
        long bytes = 0;
        for (var fragment : fragments) {
            bytes = Math.addExact(bytes, fragment.length);
            if (bytes > MAX_FRAGMENT_BYTES || !IcebergWorkerWriteReceipt.isEnvelope(fragment)) {
                throw new IllegalArgumentException("Iceberg Worker adoption requires all exact original receipts");
            }
        }
        var actual = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(intent.queryId(),
                intent.tenantId(), intent.catalogName(), intent.tableName(), intent.writeMode(),
                intent.baseSnapshotId(), intent.writeOutputBinding(), intent.principal(),
                intent.authorizationReceipt(), intent.copyFile(), intent.cdcSource()), fragments);
        if (!Sha256Digests.equalSha256(actual, intent.commitFingerprint())) {
            throw new IllegalArgumentException("Worker receipts differ from the elected original write fingerprint");
        }
        return fragments;
    }

    private static void requireOriginalOwner(WriteCommitEntry intent, IcebergIssuedWrite a) {
        if (!intent.queryId().equals(a.executionId()) || !a.matchesOriginalOwner(intent.ownerId(),
                intent.ownerIncarnation(), intent.executionFencingToken())) {
            throw new IllegalArgumentException("Original Iceberg Worker receipt belongs to another issued owner");
        }
    }

    private static UUID issuedEvent(Connection c, IcebergIssuedWrite a) throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT i.*, (i.retired OR EXISTS (
                    SELECT 1 FROM task_state_journal t
                    WHERE t.query_id=i.query_id AND t.task_id=i.task_id AND t.worker_id=i.worker_id
                    AND t.coordinator_id=i.coordinator_id AND t.owner_incarnation=i.owner_incarnation
                    AND t.owner_fencing_token=i.owner_fencing_token AND t.state='FINISHED' AND t.report_sequence>0
                )) AS finished_or_retired
                FROM physical_write_issuance_inventory i WHERE i.query_id=? AND i.task_id=?
                """)) {
            read.setString(1, a.executionId());
            read.setString(2, a.taskId());
            try (var row = read.executeQuery()) {
                if (!row.next() || !matchesIssuance(row, a)) {
                    throw new IllegalStateException("Worker receipt has no exact durable issued and finished attempt");
                }
                UUID event = row.getObject("event_id", UUID.class);
                if (row.next()) throw new IllegalStateException("Ambiguous durable Iceberg Worker issuance");
                return event;
            }
        }
    }

    private static boolean matchesIssuance(ResultSet row, IcebergIssuedWrite a) throws SQLException {
        return row.getBoolean("finished_or_retired")
                && a.matchesOriginalOwner(row.getString("coordinator_id"), row.getString("owner_incarnation"),
                        row.getLong("owner_fencing_token"))
                && a.matchesCanonicalSeal(row.getBytes("admission_seal"))
                && sameAllocation(row.getString("physical_write_allocation"), a);
    }

    private static boolean sameAllocation(String encoded, IcebergIssuedWrite a) {
        try {
            var row = CanonicalJsonMapper.readTree(encoded);
            return "iceberg".equals(row.path("provider").asText())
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
                    && Sha256Digests.equalSha256(a.allocationSha256(), row.path("allocationSha256").asText());
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new IllegalStateException("Malformed original physical issuance inventory", malformed);
        }
    }
}
