package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.catalog.postgresql.enums.WriteReceiptAdoption;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCdcWorkerWriteReceipt;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;

/** Sole original CDC range winner, adopting only its actual pre-issued and independently verified roles. */
final class JdbcIcebergCdcWorkerReceipts {
    private JdbcIcebergCdcWorkerReceipts() {}

    static List<CatalogWriteObjectReservation.Recorded> adopt(Connection c, WriteCommitEntry intent,
            CatalogWriteObjectReservation.Plan plan, Consumer<String> verify,
            WriteReceiptAdoption mode) throws SQLException {
        var worker = original(c, intent, plan);
        var results = new ArrayList<CatalogWriteObjectReservation.Recorded>();
        for (var output : worker.receipt().outputs()) {
            verify.accept(output.object().uri());
            results.add(JdbcWriteReservedObjectRows.adoptCdc(c, plan, worker.event(), output.slot(),
                    output.object(), mode));
        }
        return List.copyOf(results);
    }

    static void requireVerified(Connection c, WriteCommitEntry intent, CatalogWriteObjectReservation.Plan plan)
            throws SQLException {
        var worker = original(c, intent, plan);
        if (worker.receipt().outputs().isEmpty()) {
            throw new IllegalStateException("Empty original CDC range cannot create a physical snapshot publication");
        }
        for (var output : worker.receipt().outputs()) {
            JdbcWriteReservedObjectRows.requireVerifiedCdc(c, plan, worker.event(), output.slot(), output.object());
        }
    }

    static void requireEmpty(Connection c, WriteCommitEntry intent, CatalogWriteObjectReservation.Plan plan)
            throws SQLException {
        if (!original(c, intent, plan).receipt().outputs().isEmpty()) {
            throw new IllegalArgumentException("Original CDC completion contains actual physical outputs");
        }
        try (var read = c.prepareStatement(
                "SELECT 1 FROM write_commit_reserved_objects WHERE fingerprint=? LIMIT 1")) {
            read.setString(1, plan.fingerprint());
            try (var rows = read.executeQuery()) {
                if (rows.next()) {
                    throw new IllegalStateException("Empty original CDC has retained physical output slots");
                }
            }
        }
    }

    private record Worker(UUID event, IcebergCdcWorkerWriteReceipt receipt) {}

    private static Worker original(Connection c, WriteCommitEntry intent, CatalogWriteObjectReservation.Plan plan)
            throws SQLException {
        if (intent.copyFile() != null || intent.cdcSource() == null || intent.cdcSource().ranges().size() != 1
                || !List.of("INSERT", "MERGE").contains(intent.writeMode()) || intent.baseSnapshotId() <= 0
                || intent.fragments().size() != 1) {
            throw new IllegalArgumentException("Expected exactly one original Iceberg RowDelta range winner");
        }
        var fragments = intent.fragments();
        var actual = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(intent.queryId(),
                intent.tenantId(), intent.catalogName(), intent.tableName(), intent.writeMode(),
                intent.baseSnapshotId(), intent.writeOutputBinding(), intent.principal(),
                intent.authorizationReceipt(), intent.copyFile(), intent.cdcSource()), fragments);
        if (!Sha256Digests.equalSha256(actual, intent.commitFingerprint())) {
            throw new IllegalArgumentException("Original CDC winner differs from the elected journal");
        }
        var receipt = IcebergCdcWorkerWriteReceipt.decode(fragments.get(0));
        receipt.requireSource(intent.cdcSource(), intent.writeOutputBinding());
        receipt.requireOperation(intent.writeMode());
        var allocation = receipt.restoreAllocation(plan,
                IcebergIssuedWrite.originalOutputHandleSha256(intent.writeOutputBinding()));
        if (!intent.queryId().equals(allocation.executionId()) || !allocation.matchesOriginalOwner(intent.ownerId(),
                intent.ownerIncarnation(), intent.executionFencingToken())) {
            throw new IllegalArgumentException("Original CDC winner belongs to another issued owner");
        }
        return new Worker(JdbcOriginalWorkerIssuance.requireEvent(c, allocation), receipt);
    }
}
