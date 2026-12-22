package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.FrozenStageCatalog;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.FrozenStagePreparation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/** Projects, but cannot originate, the Stage owner's immutable expectation into Catalog preparation. */
final class JdbcFrozenStagePreparation {
    private static final int MAX_PROJECTION_ROWS = 4096;

    private JdbcFrozenStagePreparation() {}

    static Optional<FrozenStagePreparation> read(Connection connection, String executionId, String tenant,
            String principal, SourcePublicationReservation reservation, FrozenStageCatalog catalog)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT tenant_id,principal,table_id,catalog_name,schema_name,table_name,catalog_incarnation,
                       catalog_revision,base_version,file_column,expected_rows,projection_sha256,worker_id,
                       worker_domain,worker_incarnation,eligible,worker_inventory_sha256
                FROM stage_frozen_native_preparation_v WHERE child_execution_id=?
                """)) {
            query.setString(1, executionId);
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var base = reservation.base();
                String digest = row.getString("projection_sha256");
                String column = row.getString("file_column");
                int rows = row.getInt("expected_rows");
                String worker = row.getString("worker_id");
                String inventory = row.getString("worker_inventory_sha256");
                if (!row.getBoolean("eligible") || !executionId.equals(reservation.executionId())
                        || !tenant.equals(base.key().tenant()) || !tenant.equals(row.getString("tenant_id"))
                        || !principal.equals(row.getString("principal"))
                        || !base.tableId().equals(row.getString("table_id"))
                        || !base.key().table().schema().equals(row.getString("schema_name"))
                        || !base.key().table().table().equals(row.getString("table_name"))
                        || !catalog.name().equals(row.getString("catalog_name"))
                        || !catalog.incarnation().equals(row.getString("catalog_incarnation"))
                        || catalog.revision() != row.getLong("catalog_revision")
                        || base.version() != row.getLong("base_version") || column == null || column.isBlank()
                        || rows <= 0 || rows > MAX_PROJECTION_ROWS || worker == null || worker.isBlank()
                        || !Sha256Digests.isSha256Hex(digest) || !Sha256Digests.isSha256Hex(inventory)) {
                    throw new SecurityException("Ordinary write differs from the original frozen Stage child");
                }
                var target = FrozenStagePreparation.fromPersisted(column, rows, digest, worker,
                        row.getString("worker_domain"), row.getString("worker_incarnation"), inventory);
                if (row.next()) throw new IllegalStateException("Multiple owners for frozen Stage child");
                return Optional.of(target);
            }
        }
    }

    /** Fresh dispatch and Worker callback both need the original qualified registration.
     * Sealed-candidate recovery deliberately uses already joined receipts instead of a live Worker.
     */
    static void requireRegisteredInventory(Connection connection, Optional<FrozenStagePreparation> selected)
            throws SQLException {
        if (selected.isEmpty()) return;
        var original = selected.orElseThrow();
        try (var query = connection.prepareStatement("""
                SELECT capability_inventory_proto FROM worker_registry
                WHERE worker_id=? AND admission_domain_id=? AND incarnation_id=? FOR SHARE
                """)) {
            query.setString(1, original.workerId());
            query.setString(2, original.worker().admissionDomainId());
            query.setString(3, original.worker().incarnationId());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !original.matchesRegisteredInventory(rows.getString(1))) {
                    throw new SecurityException("Frozen Stage callback differs from its qualified Worker inventory");
                }
            }
        }
    }
}
