package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.protocol.catalog.LanceOrdinaryAcknowledgement;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import javax.sql.DataSource;
import org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole;
import java.net.URI;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

/** Stores only an already-started original ordinary provider version, including after its execution lease. */
public final class JdbcLanceOrdinaryAcknowledgements {
    private final JdbcConnectionSource connections;

    public JdbcLanceOrdinaryAcknowledgements(DataSource source) {
        this.connections = Objects.requireNonNull(source)::getConnection;
    }

    /** The existing verified Worker transport is the caller; never reserve, START, VERIFY or publish here. */
    public ExactObjectRevision retain(LanceOrdinaryAcknowledgement evidence) {
        Receipt retained = JdbcObjectAcknowledgement.record(
                recorded -> transact(evidence, (c, slot) -> {
                    if (slot.state() == CatalogWriteObjectState.STARTED) {
                        acknowledge(c, slot.id(), evidence.revision());
                    } else {
                        slot.requireRetained(evidence.revision());
                    }
                }, recorded),
                () -> transact(evidence, (c, slot) -> slot.requireRetained(evidence.revision()), ignored -> {}));
        return retained.revision();
    }

    private record Receipt(UUID slot, ExactObjectRevision revision) {}

    private record Slot(UUID id, CatalogWriteObjectState state, String version) {
        void requireRetained(ExactObjectRevision revision) {
            if ((state != CatalogWriteObjectState.ACKNOWLEDGED && state != CatalogWriteObjectState.VERIFIED)
                    || !revision.versionId().equals(version)) {
                throw new IllegalStateException("Original provider acknowledgement differs from its retained version");
            }
        }
    }

    @FunctionalInterface
    private interface SlotAction {
        void apply(Connection connection, Slot slot) throws SQLException;
    }

    private Receipt transact(LanceOrdinaryAcknowledgement evidence, SlotAction action, Consumer<Receipt> recorded) {
        try (var c = connections.open()) {
            c.setAutoCommit(false);
            try {
                var slot = original(c, evidence);
                action.apply(c, slot);
                var result = new Receipt(slot.id(), evidence.revision());
                recorded.accept(result);
                c.commit();
                return result;
            } catch (SQLException | RuntimeException failure) {
                try {
                    c.rollback();
                } catch (SQLException rollback) {
                    failure.addSuppressed(rollback);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Original ordinary acknowledgement is unconfirmed", failure);
        }
    }

    private static void acknowledge(Connection c, UUID slot, ExactObjectRevision revision) throws SQLException {
        try (var update = c.prepareStatement("UPDATE write_commit_reserved_objects "
                + "SET state='ACKNOWLEDGED',object_version=? WHERE reservation=? AND state='STARTED'")) {
            update.setString(1, revision.versionId());
            update.setObject(2, slot);
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Original started acknowledgement lost its reservation");
            }
        }
    }

    private static Slot original(Connection c, LanceOrdinaryAcknowledgement evidence) throws SQLException {
        // Preserve the existing physical owner-before-slot lock order.
        try (var owner = c.prepareStatement("SELECT fingerprint FROM iceberg_object_owners "
                + "WHERE fingerprint=? AND worker_write_issuance_event IS NOT NULL FOR SHARE")) {
            owner.setString(1, evidence.fingerprint());
            try (var row = owner.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original ordinary receipt owner is absent");
            }
        }
        try (var read = c.prepareStatement("""
                SELECT i.admission_seal,i.physical_write_allocation,i.query_id,i.coordinator_id,
                    i.owner_incarnation,i.owner_fencing_token,o.worker_write_scope_sha256,
                    o.worker_write_file_bytes,s.*
                FROM physical_write_issuance_inventory i
                JOIN iceberg_object_owners o ON o.worker_write_issuance_event=i.event_id
                JOIN write_commit_reserved_objects s ON s.fingerprint=o.fingerprint
                JOIN worker_registry w ON w.worker_id=i.worker_id
                WHERE i.task_id=? AND o.fingerprint=? AND s.ordinary_slot_role=?
                    AND COALESCE(s.ordinary_data_ordinal,0)=?
                    AND w.admission_domain_id=? AND w.incarnation_id=?
                FOR UPDATE OF s FOR SHARE OF w
                """)) {
            read.setString(1, evidence.taskId());
            read.setString(2, evidence.fingerprint());
            read.setString(3, evidence.output().role().name());
            read.setInt(4, evidence.output().ordinal());
            read.setString(5, evidence.workerDomain());
            read.setString(6, evidence.workerIncarnation());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("No retained original ordinary acknowledgement slot");
                requireOriginal(row, evidence);
                var slot = new Slot(row.getObject("reservation", UUID.class),
                        CatalogWriteObjectState.valueOf(row.getString("state")), row.getString("object_version"));
                if (row.next()) throw new IllegalStateException("Ambiguous original ordinary acknowledgement");
                return slot;
            }
        }
    }

    private static void requireOriginal(ResultSet row, LanceOrdinaryAcknowledgement evidence) throws SQLException {
        evidence.requireAdmission(row.getBytes("admission_seal"), row.getString("query_id"),
                row.getString("coordinator_id"), row.getString("owner_incarnation"),
                row.getLong("owner_fencing_token"));
        PhysicalWriteIssuance allocation;
        try {
            allocation = CanonicalJsonMapper.readValue(row.getString("physical_write_allocation"),
                    PhysicalWriteIssuance.class);
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalStateException("Malformed retained ordinary issuance", failure);
        }
        String uri = evidence.originalUri(allocation);
        var revision = evidence.revision();
        var output = evidence.output();
        long maximum = output.role() == LanceOrdinaryFileRole.DATA ? row.getLong("worker_write_file_bytes")
                : allocation.ordinaryTransaction().maximumBytes();
        if (!row.getString("query_id").equals(row.getString("execution_id"))
                || !allocation.tenantId().equals(row.getString("tenant_id"))
                || !allocation.catalogName().equals(row.getString("catalog_name"))
                || !allocation.catalogIncarnation().equals(row.getString("catalog_incarnation"))
                || allocation.catalogRevision() != row.getLong("catalog_revision")
                || !allocation.targetTable().equals(row.getString("catalog_name") + "."
                        + row.getString("schema_name") + "." + row.getString("table_name"))
                || !uri.equals(row.getString("uri")) || output.bytes() > maximum
                || row.getLong("bytes") != output.bytes()
                || !output.sha256().equals(HexFormat.of().formatHex(row.getBytes("sha256")))) {
            throw new IllegalStateException("Original acknowledgement differs from its immutable physical owner");
        }
        if (!revision.provider().name().equals(row.getString("provider"))
                || !revision.scopeSha256().equals(row.getString("worker_write_scope_sha256"))
                || !revision.scopeSha256().equals(row.getString("storage_scope"))
                || !revision.objectKey().equals(row.getString("object_key"))
                || !("/" + revision.objectKey()).equals(URI.create(uri).getRawPath())) {
            throw new IllegalStateException("Original acknowledgement differs from its immutable provider route");
        }
    }
}
