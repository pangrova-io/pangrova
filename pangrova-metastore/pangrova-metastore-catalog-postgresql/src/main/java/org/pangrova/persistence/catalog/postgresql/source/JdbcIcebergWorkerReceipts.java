package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.OriginalSdkWriteIssuance.Partition;
import org.pangrova.persistence.catalog.postgresql.enums.WriteReceiptAdoption;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergEmptyAppendReceipt;
import org.pangrova.protocol.catalog.IcebergWorkerWriteReceipt;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

/** The actual elected original journal envelope adopts its immutable V156 task output into V192. */
final class JdbcIcebergWorkerReceipts {
    private static final long MAX_FRAGMENT_BYTES = 64L * 1024 * 1024;

    private JdbcIcebergWorkerReceipts() {}

    static List<CatalogWriteObjectReservation.Recorded> adopt(Connection c, WriteCommitEntry intent,
            CatalogWriteObjectReservation.Plan plan, Consumer<String> requireUri,
            WriteReceiptAdoption mode) throws SQLException {
        var result = new ArrayList<CatalogWriteObjectReservation.Recorded>();
        for (var worker : originalWorkers(c, intent, plan, requireUri)) {
            if (worker.receipt().isEmpty()) {
                requireNoOutput(c, worker.event());
            } else {
                result.add(JdbcWriteReservedObjectRows.adopt(c, plan, worker.event(),
                        worker.receipt().orElseThrow().object(), mode));
            }
        }
        return List.copyOf(result);
    }

    /**
     * Even a direct private candidate publication must not bypass the issued ACK association by creating a
     * separate post-PUT ordinary slot. Older raw SDK fragment writers retain their original V192 path.
     */
    static void requireVerified(Connection c, WriteCommitEntry intent, CatalogWriteObjectReservation.Plan plan)
            throws SQLException {
        if (intent.fragments().stream().noneMatch(JdbcIcebergWorkerReceipts::issued)) return;
        for (var worker : originalWorkers(c, intent, plan, ignored -> {})) {
            if (worker.receipt().isEmpty()) {
                requireNoOutput(c, worker.event());
            } else {
                JdbcWriteReservedObjectRows.requireVerifiedAdopted(c, plan, worker.event(),
                        worker.receipt().orElseThrow().object());
            }
        }
    }

    static void requireEmptyAppend(Connection c, WriteCommitEntry intent, CatalogWriteObjectReservation.Plan plan)
            throws SQLException {
        if (!"INSERT".equals(intent.writeMode())) throw new IllegalArgumentException("Expected original APPEND");
        for (var worker : originalWorkers(c, intent, plan, ignored -> {})) {
            if (worker.receipt().isPresent()) throw new IllegalArgumentException("APPEND has physical winners");
            requireNoOutput(c, worker.event());
        }
        try (var read = c.prepareStatement(
                "SELECT 1 FROM write_commit_reserved_objects WHERE fingerprint=? LIMIT 1")) {
            read.setString(1, plan.fingerprint());
            try (var rows = read.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("Zero-row original APPEND has durable outputs");
            }
        }
    }

    private static void requireNoOutput(Connection c, UUID event) throws SQLException {
        try (var read = c.prepareStatement(
                "SELECT 1 FROM write_commit_reserved_objects WHERE issued_event=? LIMIT 1")) {
            read.setObject(1, event);
            try (var rows = read.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("Zero-row original writer has an adopted object");
            }
        }
    }

    private static boolean issued(byte[] bytes) {
        return IcebergWorkerWriteReceipt.isEnvelope(bytes) || IcebergEmptyAppendReceipt.isEnvelope(bytes);
    }

    private record Worker(UUID event, Optional<IcebergWorkerWriteReceipt> receipt) {}

    private static List<Worker> originalWorkers(Connection c, WriteCommitEntry intent,
            CatalogWriteObjectReservation.Plan plan, Consumer<String> requireUri) throws SQLException {
        var fragments = recognizedOriginal(intent);
        var operation = IcebergPublicationOperation.require(intent.writeMode(), intent.baseSnapshotId());
        String handle = IcebergIssuedWrite.originalOutputHandleSha256(intent.writeOutputBinding());
        var result = new ArrayList<Worker>(fragments.size());
        var tasks = new HashSet<String>();
        var selectedPartitions = new HashSet<Partition>();
        for (byte[] bytes : fragments) {
            var receipt = Optional.<IcebergWorkerWriteReceipt>empty();
            IcebergIssuedWrite allocation;
            if (IcebergEmptyAppendReceipt.isEnvelope(bytes)) {
                var empty = IcebergEmptyAppendReceipt.decode(bytes);
                empty.requireOperation(operation);
                allocation = empty.restoreAllocation(plan, handle);
            } else {
                var data = IcebergWorkerWriteReceipt.decode(bytes);
                data.requireOperation(operation);
                allocation = data.restoreAllocation(plan, handle);
                receipt = Optional.of(data);
            }
            requireOriginalOwner(intent, allocation);
            requireUri.accept(allocation.uri());
            if (!tasks.add(allocation.taskId())) {
                throw new IllegalArgumentException("Original Iceberg winners repeat an issued attempt");
            }
            var partition = allocation.partition();
            if (operation == IcebergPublicationOperation.APPEND
                    && !selectedPartitions.add(partition)) {
                throw new IllegalArgumentException("Original Iceberg APPEND repeats an elected partition");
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
            if (bytes > MAX_FRAGMENT_BYTES || !issued(fragment)) {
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
