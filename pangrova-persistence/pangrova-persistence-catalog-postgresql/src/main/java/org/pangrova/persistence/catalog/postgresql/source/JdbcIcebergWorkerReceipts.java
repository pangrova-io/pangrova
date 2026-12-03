package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;

import java.sql.Connection;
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
        var operation = IcebergPublicationOperation.require(intent.writeMode(), intent.baseSnapshotId());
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
            result.add(new Worker(JdbcOriginalWorkerIssuance.requireEvent(c, allocation), receipt));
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

}
