package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.persistence.catalog.postgresql.enums.WriteReceiptAdoption;
import org.pangrova.protocol.catalog.enums.IcebergCdcSlotKind;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Transaction-local physical slot transitions. The caller holds the actual journal and execution fence. */
final class JdbcWriteReservedObjectRows {
    private JdbcWriteReservedObjectRows() {}

    static void reserve(Connection c, CatalogWriteObjectReservation s) throws SQLException {
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, java.util.List.of(
                new PackRegistration(s.plan().provider().name(), s.objectKey(), null)));
        try (var insert = c.prepareStatement("""
                INSERT INTO write_commit_reserved_objects
                (reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
                 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
                 table_root,uri,object_key,bytes,sha256)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """)) {
            bindSlot(insert, s);
            if (insert.executeUpdate() != 1) throw new IllegalStateException("Original physical slot not reserved");
        }
    }

    private static int bindSlot(java.sql.PreparedStatement insert, CatalogWriteObjectReservation s)
            throws SQLException {
        var p = s.plan();
        int i = 1;
        insert.setObject(i++, s.id());
        insert.setString(i++, p.fingerprint());
        insert.setString(i++, p.executionId());
        insert.setString(i++, p.tenant());
        insert.setString(i++, p.deployment().catalog());
        insert.setString(i++, p.deployment().incarnation());
        insert.setLong(i++, p.deployment().revision());
        insert.setString(i++, p.schema());
        insert.setString(i++, p.table());
        insert.setObject(i++, p.controlTableId());
        insert.setObject(i++, p.tableUuid());
        insert.setLong(i++, p.baseSnapshot());
        insert.setString(i++, p.provider().name());
        insert.setString(i++, p.scope().namespaceId());
        insert.setString(i++, p.scope().tableRoot());
        insert.setString(i++, s.uri());
        insert.setString(i++, s.objectKey());
        insert.setLong(i++, s.bytes());
        insert.setBytes(i++, HexFormat.of().parseHex(s.sha256()));
        return i;
    }

    /** The original task issuance is the reservation: insert its real original ACK, never fake a post-PUT START. */
    static CatalogWriteObjectReservation.Recorded adopt(Connection c, CatalogWriteObjectReservation.Plan p,
            UUID event, CatalogObjectMembership.ExactReceipt original, WriteReceiptAdoption mode) throws SQLException {
        return adopt(c, p, event, null, original, mode);
    }

    static CatalogWriteObjectReservation.Recorded adoptCdc(Connection c, CatalogWriteObjectReservation.Plan p,
            UUID event, IcebergCdcSlotKind slot, CatalogObjectMembership.ExactReceipt original,
            WriteReceiptAdoption mode) throws SQLException {
        return adopt(c, p, event, java.util.Objects.requireNonNull(slot).ordinal(), original, mode);
    }

    private static CatalogWriteObjectReservation.Recorded adopt(Connection c, CatalogWriteObjectReservation.Plan p,
            UUID event, Integer ordinal, CatalogObjectMembership.ExactReceipt original, WriteReceiptAdoption mode)
            throws SQLException {
        var receipt = original.toMembershipReceipt(p.scope());
        var s = new CatalogWriteObjectReservation(reservation(event, ordinal), p, receipt.uri(),
                receipt.bytes(), receipt.sha256());
        s.requireRevision(original.revision());
        var retained = retainedAdopted(c, s, event, ordinal, original);
        if (retained.isPresent()) return retained.orElseThrow();
        if (mode != WriteReceiptAdoption.RECORD) {
            throw new IllegalStateException("Original Worker adoption is missing from the committed batch");
        }
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, java.util.List.of(
                new PackRegistration(s.plan().provider().name(), s.objectKey(), receipt.version())));
        try (var insert = c.prepareStatement("""
                INSERT INTO write_commit_reserved_objects
                (reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
                 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
                 table_root,uri,object_key,bytes,sha256,state,object_version,issued_event,issued_slot)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'ACKNOWLEDGED',?,?,?)
                """)) {
            int next = bindSlot(insert, s);
            insert.setString(next++, receipt.version());
            insert.setObject(next++, event);
            insert.setObject(next, ordinal, java.sql.Types.INTEGER);
            if (insert.executeUpdate() != 1) {
                throw new IllegalStateException("Original Worker ACK was not adopted");
            }
        }
        return new CatalogWriteObjectReservation.Recorded(s, CatalogWriteObjectState.ACKNOWLEDGED,
                Optional.of(original.revision()));
    }

    static void requireVerifiedAdopted(Connection c, CatalogWriteObjectReservation.Plan p, UUID event,
            CatalogObjectMembership.ExactReceipt original) throws SQLException {
        requireVerifiedAdopted(c, p, event, null, original);
    }

    static void requireVerifiedCdc(Connection c, CatalogWriteObjectReservation.Plan p,
            UUID event, IcebergCdcSlotKind ordinal, CatalogObjectMembership.ExactReceipt original)
            throws SQLException {
        requireVerifiedAdopted(c, p, event, java.util.Objects.requireNonNull(ordinal).ordinal(), original);
    }

    private static void requireVerifiedAdopted(Connection c, CatalogWriteObjectReservation.Plan p, UUID event,
            Integer ordinal, CatalogObjectMembership.ExactReceipt original) throws SQLException {
        var receipt = original.toMembershipReceipt(p.scope());
        var slot = new CatalogWriteObjectReservation(reservation(event, ordinal), p, receipt.uri(),
                receipt.bytes(), receipt.sha256());
        slot.requireRevision(original.revision());
        var retained = retainedAdopted(c, slot, event, ordinal, original);
        if (retained.isEmpty() || retained.orElseThrow().state() != CatalogWriteObjectState.VERIFIED) {
            throw new IllegalStateException("Worker winner has no independently verified original adopted ACK");
        }
    }

    private static Optional<CatalogWriteObjectReservation.Recorded> retainedAdopted(Connection c,
            CatalogWriteObjectReservation slot, UUID event, Integer ordinal,
            CatalogObjectMembership.ExactReceipt original) throws SQLException {
        try (var query = c.prepareStatement(
                "SELECT * FROM write_commit_reserved_objects WHERE reservation=? FOR UPDATE")) {
            query.setObject(1, slot.id());
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                if (!matches(row, slot) || !event.equals(row.getObject("issued_event", UUID.class))
                        || !java.util.Objects.equals(ordinal, row.getObject("issued_slot", Integer.class))
                        || !original.revision().versionId().equals(row.getString("object_version"))) {
                    throw new IllegalStateException("Original Worker adoption differs from the retained slot");
                }
                return Optional.of(new CatalogWriteObjectReservation.Recorded(slot,
                        CatalogWriteObjectState.valueOf(row.getString("state")),
                        Optional.of(original.revision())));
            }
        }
    }

    private static UUID reservation(UUID event, Integer ordinal) {
        return ordinal == null ? event : UUID.nameUUIDFromBytes(
                ("pangrova-iceberg-cdc-original-slot-v1:" + event + ":" + ordinal).getBytes(StandardCharsets.UTF_8));
    }

    static List<CatalogWriteObjectReservation.Recorded> recoverPage(Connection c,
            CatalogWriteObjectReservation.Plan plan, UUID after, int maximum) throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT * FROM write_commit_reserved_objects WHERE fingerprint=?
                AND (CAST(? AS uuid) IS NULL OR reservation>?) ORDER BY reservation LIMIT ?
                """)) {
            read.setString(1, plan.fingerprint());
            read.setObject(2, after);
            read.setObject(3, after);
            read.setInt(4, maximum);
            var result = new ArrayList<CatalogWriteObjectReservation.Recorded>();
            try (var rows = read.executeQuery()) {
                while (rows.next()) {
                    var slot = new CatalogWriteObjectReservation(rows.getObject("reservation", UUID.class), plan,
                            rows.getString("uri"), rows.getLong("bytes"),
                            HexFormat.of().formatHex(rows.getBytes("sha256")));
                    if (!matches(rows, slot)) throw new SecurityException("Original durable recovery slot differs");
                    String version = rows.getString("object_version");
                    var original = version == null ? Optional.<ExactObjectRevision>empty()
                            : Optional.of(new ExactObjectRevision(plan.provider(), plan.scope().namespaceId(),
                                    slot.objectKey(), version, slot.bytes()));
                    result.add(new CatalogWriteObjectReservation.Recorded(slot,
                            CatalogWriteObjectState.valueOf(rows.getString("state")), original));
                }
            }
            return List.copyOf(result);
        }
    }

    static void start(Connection c, CatalogWriteObjectReservation s) throws SQLException {
        if (!"RESERVED".equals(lock(c, s).state)) {
            throw new IllegalStateException("Original physical write already started; do not resubmit");
        }
        advance(c, s, "STARTED", null);
    }

    static void acknowledge(Connection c, CatalogWriteObjectReservation s, ExactObjectRevision original)
            throws SQLException {
        s.requireRevision(original);
        var row = lock(c, s);
        if ("STARTED".equals(row.state)) {
            advance(c, s, "ACKNOWLEDGED", original.versionId());
        } else if (!original.versionId().equals(row.version)) {
            throw new IllegalStateException("A different original PUT acknowledgement is already recorded");
        }
    }

    static ExactObjectRevision acknowledged(Connection c, CatalogWriteObjectReservation s) throws SQLException {
        var row = lock(c, s);
        if (row.version == null) throw new IllegalStateException("Original physical PUT acknowledgement is unknown");
        return new ExactObjectRevision(s.plan().provider(), s.plan().scope().namespaceId(), s.objectKey(),
                row.version, s.bytes());
    }

    static CatalogObjectMembership.Receipt confirm(Connection c, CatalogWriteObjectReservation s,
            ExactObjectRevision original, String digest) throws SQLException {
        var receipt = s.verified(original, digest);
        var row = lock(c, s);
        if (!original.versionId().equals(row.version)) {
            throw new IllegalStateException("Physical verification differs from original acknowledged version");
        }
        if ("ACKNOWLEDGED".equals(row.state)) advance(c, s, "VERIFIED", row.version);
        return receipt;
    }

    private static final class State {
        private final String state;
        private final String version;

        private State(String state, String version) {
            this.state = state;
            this.version = version;
        }
    }

    private static State lock(Connection c, CatalogWriteObjectReservation s) throws SQLException {
        try (var query = c.prepareStatement(
                "SELECT * FROM write_commit_reserved_objects WHERE reservation=? FOR UPDATE")) {
            query.setObject(1, s.id());
            try (var row = query.executeQuery()) {
                if (!row.next() || !matches(row, s)) throw new SecurityException("Unknown original physical slot");
                return new State(row.getString("state"), row.getString("object_version"));
            }
        }
    }

    private static boolean matches(ResultSet r, CatalogWriteObjectReservation s) throws SQLException {
        return matchesPlan(r, s.plan()) && matchesObject(r, s);
    }

    private static boolean matchesPlan(ResultSet r, CatalogWriteObjectReservation.Plan p) throws SQLException {
        return Sha256Digests.equalSha256(p.fingerprint(), r.getString("fingerprint"))
                && p.executionId().equals(r.getString("execution_id")) && p.tenant().equals(r.getString("tenant_id"))
                && p.deployment().catalog().equals(r.getString("catalog_name"))
                && p.deployment().incarnation().equals(r.getString("catalog_incarnation"))
                && p.deployment().revision() == r.getLong("catalog_revision")
                && p.schema().equals(r.getString("schema_name")) && p.table().equals(r.getString("table_name"))
                && p.controlTableId().equals(r.getObject("control_table_id", UUID.class))
                && p.tableUuid().equals(r.getObject("format_table_uuid", UUID.class))
                && p.baseSnapshot() == r.getLong("base_snapshot") && p.provider().name().equals(r.getString("provider"))
                && Sha256Digests.equalSha256(p.scope().namespaceId(), r.getString("storage_scope"))
                && p.scope().tableRoot().equals(r.getString("table_root"));
    }

    private static boolean matchesObject(ResultSet r, CatalogWriteObjectReservation s) throws SQLException {
        return s.uri().equals(r.getString("uri")) && s.objectKey().equals(r.getString("object_key"))
                && s.bytes() == r.getLong("bytes") && Sha256Digests.equalSha256(s.sha256(),
                        HexFormat.of().formatHex(r.getBytes("sha256")));
    }

    private static void advance(Connection c, CatalogWriteObjectReservation s, String state, String version)
            throws SQLException {
        try (var update = c.prepareStatement(
                "UPDATE write_commit_reserved_objects SET state=?,object_version=? WHERE reservation=?")) {
            update.setString(1, state);
            update.setString(2, version);
            update.setObject(3, s.id());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Original physical slot was lost");
        }
    }
}
