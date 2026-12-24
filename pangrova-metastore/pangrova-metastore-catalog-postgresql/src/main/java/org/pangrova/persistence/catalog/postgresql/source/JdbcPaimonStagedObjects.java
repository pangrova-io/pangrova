package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.protocol.catalog.enums.PaimonStagedObjectKind;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.UUID;

/** Private transaction-local physical staging rows, under the catalog execution lock. No network or deletion. */
final class JdbcPaimonStagedObjects {
    private JdbcPaimonStagedObjects() {}

    static PaimonStagedObject reserve(Connection c, PaimonStagedObject.Plan plan, String uri, long bytes, String sha)
            throws SQLException {
        return reserve(c, plan, uri, bytes, sha, null);
    }

    static PaimonStagedObject reserve(Connection c, PaimonStagedObject.Plan plan, String uri, long bytes,
            String sha, UUID compactionEvent) throws SQLException {
        return reserve(c, plan, uri, bytes, sha, compactionEvent, false, PaimonStagedObjectKind.ORDINARY);
    }

    static PaimonStagedObject reservePreparation(Connection c, PaimonStagedObject.Plan plan, String uri,
            long bytes, String sha) throws SQLException {
        return reserve(c, plan, uri, bytes, sha, null, true, PaimonStagedObjectKind.ORDINARY);
    }

    static PaimonStagedObject reserveMowIndex(Connection c, PaimonStagedObject.Plan plan, String uri, long bytes,
            String sha, UUID compactionEvent) throws SQLException {
        if (compactionEvent == null) throw new IllegalArgumentException("MOW index requires its original stage");
        return reserve(c, plan, uri, bytes, sha, compactionEvent, false, PaimonStagedObjectKind.MOW_DELETION_VECTOR);
    }

    static PaimonStagedObject reserveLookup(Connection c,
            org.pangrova.protocol.catalog.PaimonStageExchange.LookupReserve output, UUID event) throws SQLException {
        var request = output.object();
        if (event == null) throw new IllegalArgumentException("LOOKUP output requires its original stage");
        return reserve(c, request.plan(), request.uri(), request.bytes(), request.sha256(), event, false,
                output.role().slot());
    }

    private static PaimonStagedObject reserve(Connection c, PaimonStagedObject.Plan plan, String uri,
            long bytes, String sha, UUID compactionEvent, boolean preparation, PaimonStagedObjectKind kind)
            throws SQLException {
        var slot = new PaimonStagedObject(UUID.randomUUID(), plan, uri, bytes, sha, kind);
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, java.util.List.of(
                new PackRegistration(slot.provider().name(), slot.objectKey(), null)));
        try (var query = c.prepareStatement("SELECT 1 FROM paimon_catalog_members WHERE md5(uri)=md5(?) AND uri=?")) {
            query.setString(1, uri);
            query.setString(2, uri);
            try (var row = query.executeQuery()) {
                if (row.next()) throw new IllegalStateException("Paimon name was already retained");
            }
        }
        String command = preparation ? """
                INSERT INTO paimon_reserved_append_objects
                (reservation,fingerprint,table_uuid,branch,parent_revision,parent_snapshot,
                 provider,storage_scope,uri,object_key,bytes,sha256,compaction_issuance_event,compaction_preparation)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,true)
                """ : """
                INSERT INTO paimon_reserved_append_objects
                (reservation,fingerprint,table_uuid,branch,parent_revision,parent_snapshot,
                 provider,storage_scope,uri,object_key,bytes,sha256,compaction_issuance_event)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                """;
        try (var insert = c.prepareStatement(command)) {
            int i = 1;
            insert.setObject(i++, slot.reservation());
            insert.setString(i++, plan.fingerprint());
            insert.setObject(i++, plan.root().tableUuid());
            insert.setString(i++, plan.root().branch());
            insert.setObject(i++, plan.parentRevision());
            insert.setLong(i++, plan.parentSnapshot());
            insert.setString(i++, slot.provider().name());
            insert.setString(i++, slot.scope());
            insert.setString(i++, slot.uri());
            insert.setString(i++, slot.objectKey());
            insert.setLong(i++, slot.bytes());
            insert.setBytes(i++, HexFormat.of().parseHex(slot.sha256()));
            insert.setObject(i, compactionEvent);
            insert.executeUpdate();
        }
        return slot;
    }

    static PaimonStagedObject adopt(Connection c, PaimonStagedObject.Plan plan, UUID event,
            CatalogObjectMembership.ExactReceipt receipt) throws SQLException {
        return adopt(c, plan, event, null, receipt);
    }

    static PaimonStagedObject adoptFixed(Connection c, PaimonStagedObject.Plan plan, UUID event, int ordinal,
            CatalogObjectMembership.ExactReceipt receipt) throws SQLException {
        return adopt(c, plan, event, ordinal, receipt);
    }

    private static PaimonStagedObject adopt(Connection c, PaimonStagedObject.Plan plan, UUID event,
            Integer ordinal, CatalogObjectMembership.ExactReceipt receipt) throws SQLException {
        receipt.toMembershipReceipt(plan.root().scope());
        try (var read = c.prepareStatement(
                "SELECT * FROM paimon_reserved_append_objects WHERE issued_event=? "
                        + "AND issued_slot IS NOT DISTINCT FROM ? FOR UPDATE")) {
            read.setObject(1, event);
            read.setObject(2, ordinal, java.sql.Types.INTEGER);
            try (var row = read.executeQuery()) {
                if (row.next()) {
                    var slot = issued(row.getObject("reservation", UUID.class), plan, receipt);
                    if (!matches(row, slot) || !receipt.revision().versionId().equals(row.getString("object_version"))
                            || !java.util.List.of("ACKNOWLEDGED", "VERIFIED").contains(row.getString("state"))) {
                        throw new IllegalStateException(
                                "Original Paimon Worker adoption differs from its retained slot");
                    }
                    return slot;
                }
            }
        }
        var slot = issued(ordinal == null ? event : UUID.randomUUID(), plan, receipt);
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, java.util.List.of(
                new PackRegistration(slot.provider().name(), slot.objectKey(), receipt.revision().versionId())));
        try (var insert = c.prepareStatement("""
                INSERT INTO paimon_reserved_append_objects
                (reservation,fingerprint,table_uuid,branch,parent_revision,parent_snapshot,provider,storage_scope,
                 uri,object_key,bytes,sha256,state,object_version,issued_event,issued_slot)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'ACKNOWLEDGED',?,?,?)
                """)) {
            int i = 1;
            insert.setObject(i++, slot.reservation());
            insert.setString(i++, plan.fingerprint());
            insert.setObject(i++, plan.root().tableUuid());
            insert.setString(i++, plan.root().branch());
            insert.setObject(i++, plan.parentRevision());
            insert.setLong(i++, plan.parentSnapshot());
            insert.setString(i++, slot.provider().name());
            insert.setString(i++, slot.scope());
            insert.setString(i++, slot.uri());
            insert.setString(i++, slot.objectKey());
            insert.setLong(i++, slot.bytes());
            insert.setBytes(i++, HexFormat.of().parseHex(slot.sha256()));
            insert.setString(i++, receipt.revision().versionId());
            insert.setObject(i++, event);
            insert.setObject(i, ordinal, java.sql.Types.INTEGER);
            insert.executeUpdate();
        }
        return slot;
    }

    private static PaimonStagedObject issued(UUID reservation, PaimonStagedObject.Plan plan,
            CatalogObjectMembership.ExactReceipt receipt) {
        var slot = new PaimonStagedObject(reservation, plan, receipt.uri(), receipt.revision().sizeBytes(),
                receipt.sha256());
        slot.requireRevision(receipt.revision());
        return slot;
    }

    static void requireVerifiedAdopted(Connection c, PaimonStagedObject.Plan plan, UUID event,
            CatalogObjectMembership.ExactReceipt exact) throws SQLException {
        requireVerifiedAdopted(c, plan, event, null, exact);
    }

    static void requireVerifiedFixed(Connection c, PaimonStagedObject.Plan plan, UUID event, int ordinal,
            CatalogObjectMembership.ExactReceipt exact) throws SQLException {
        requireVerifiedAdopted(c, plan, event, ordinal, exact);
    }

    private static void requireVerifiedAdopted(Connection c, PaimonStagedObject.Plan plan, UUID event,
            Integer ordinal, CatalogObjectMembership.ExactReceipt exact) throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT s.* FROM paimon_reserved_append_objects s
                JOIN paimon_catalog_members m ON m.fingerprint=s.fingerprint AND m.uri=s.uri
                   AND m.object_version=s.object_version AND m.bytes=s.bytes AND m.sha256=s.sha256
                WHERE s.issued_event=? AND s.issued_slot IS NOT DISTINCT FROM ? AND s.state='VERIFIED'
                """)) {
            read.setObject(1, event);
            read.setObject(2, ordinal, java.sql.Types.INTEGER);
            try (var row = read.executeQuery()) {
                if (!row.next() || !matches(row, issued(row.getObject("reservation", UUID.class), plan, exact))
                        || !exact.revision().versionId().equals(row.getString("object_version"))) {
                    throw new IllegalStateException("Paimon accepted closure lacks its exact verified original Worker");
                }
            }
        }
    }

    static void start(Connection c, PaimonStagedObject slot) throws SQLException {
        if (!"RESERVED".equals(lock(c, slot).state())) {
            throw new IllegalStateException("Paimon object submission was already started; do not resubmit");
        }
        advance(c, slot, "STARTED", null);
    }

    static void acknowledge(Connection c, PaimonStagedObject slot, ExactObjectRevision revision) throws SQLException {
        slot.requireRevision(revision);
        var previous = lock(c, slot);
        if ("STARTED".equals(previous.state())) {
            advance(c, slot, "ACKNOWLEDGED", revision.versionId());
        } else if (!revision.versionId().equals(previous.version())) {
            throw new IllegalStateException("A different Paimon acknowledgement is already recorded");
        }
    }

    static ExactObjectRevision observed(Connection c, PaimonStagedObject slot) throws SQLException {
        var row = lock(c, slot);
        if (row.version() == null) throw new IllegalStateException("Original Paimon PUT acknowledgement is unknown");
        return new ExactObjectRevision(slot.provider(), slot.scope(), slot.objectKey(), row.version(), slot.bytes());
    }

    static CatalogObjectMembership.Receipt verify(Connection c, PaimonStagedObject slot,
            ExactObjectRevision version, String digest) throws SQLException {
        var receipt = slot.verified(version, digest);
        var row = lock(c, slot);
        if (!version.versionId().equals(row.version())) {
            throw new IllegalStateException("Paimon verification did not read the originating acknowledged version");
        }
        if ("ACKNOWLEDGED".equals(row.state())) advance(c, slot, "VERIFIED", row.version());
        return receipt;
    }

    private record State(String state, String version) {}

    private static State lock(Connection c, PaimonStagedObject s) throws SQLException {
        try (var query = c.prepareStatement(
                "SELECT * FROM paimon_reserved_append_objects WHERE reservation=? FOR UPDATE")) {
            query.setObject(1, s.reservation());
            try (var row = query.executeQuery()) {
                if (!row.next() || !matches(row, s)) throw new SecurityException("Unknown original Paimon reservation");
                return new State(row.getString("state"), row.getString("object_version"));
            }
        }
    }

    private static boolean matches(java.sql.ResultSet r, PaimonStagedObject slot) throws SQLException {
        var plan = slot.plan();
        return plan.fingerprint().equals(r.getString("fingerprint"))
                && plan.root().tableUuid().equals(r.getObject("table_uuid", UUID.class))
                && plan.root().branch().equals(r.getString("branch"))
                && plan.parentRevision().equals(r.getObject("parent_revision", UUID.class))
                && plan.parentSnapshot() == r.getLong("parent_snapshot")
                && slot.provider().name().equals(r.getString("provider"))
                && slot.scope().equals(r.getString("storage_scope"))
                && slot.uri().equals(r.getString("uri")) && slot.objectKey().equals(r.getString("object_key"))
                && slot.bytes() == r.getLong("bytes") && Sha256Digests.equalSha256(slot.sha256(),
                        HexFormat.of().formatHex(r.getBytes("sha256")));
    }

    private static void advance(Connection c, PaimonStagedObject slot, String state, String version)
            throws SQLException {
        try (var update = c.prepareStatement(
                "UPDATE paimon_reserved_append_objects SET state=?,object_version=? WHERE reservation=?")) {
            update.setString(1, state);
            update.setString(2, version);
            update.setObject(3, slot.reservation());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Lost Paimon reservation");
        }
    }

    /** Validate the retained rows as a set, in the same transaction as the closure seal. */
    static void requireProvenance(Connection c, PaimonCatalogProposal p) throws SQLException {
        if (!Sha256Digests.isSha256Hex(p.scope().namespaceId())) {
            throw new IllegalArgumentException("Paimon publication requires its exact provider revision scope");
        }
        try (var query = c.prepareStatement("""
                SELECT EXISTS (
                  SELECT 1 FROM paimon_catalog_members m WHERE m.fingerprint=?
                    AND NOT EXISTS (
                      SELECT 1 FROM paimon_reserved_append_objects s
                       WHERE s.fingerprint=m.fingerprint AND s.table_uuid=? AND s.branch=?
                         AND s.parent_revision=? AND s.parent_snapshot=? AND s.storage_scope=?
                         AND md5(s.uri)=md5(m.uri) AND s.uri=m.uri AND s.state='VERIFIED'
                         AND s.object_version=m.object_version AND s.bytes=m.bytes AND s.sha256=m.sha256
                    )
                    AND NOT EXISTS (
                      SELECT 1 FROM paimon_accepted_publication_inventory a JOIN paimon_catalog_members inherited
                         ON inherited.fingerprint=a.fingerprint
                       WHERE a.table_uuid=? AND a.branch=? AND a.selected_revision=? AND a.selected_snapshot=?
                         AND md5(inherited.uri)=md5(m.uri)
                         AND inherited.uri=m.uri AND inherited.object_version=m.object_version
                         AND inherited.bytes=m.bytes AND inherited.sha256=m.sha256
                    )
                )
                """)) {
            int i = 1;
            query.setString(i++, p.fingerprint());
            query.setObject(i++, p.tableUuid());
            query.setString(i++, p.branch());
            query.setObject(i++, p.parentRevision());
            query.setLong(i++, p.parentSnapshot());
            query.setString(i++, p.scope().namespaceId());
            query.setObject(i++, p.tableUuid());
            query.setString(i++, p.branch());
            query.setObject(i++, p.parentRevision());
            query.setLong(i, p.parentSnapshot());
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getBoolean(1)) {
                    throw new IllegalArgumentException("Paimon closure lacks independently verified receipts");
                }
            }
        }
    }
}
