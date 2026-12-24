package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.protocol.catalog.LanceOfficialIndexAuthority;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority.Recorded;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority.Slot;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence.Prepared;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Objects;
import java.util.UUID;

/** Original V245 owner and V192 slot roster, containing only actual closed SDK objects. */
final class JdbcSourceIndexOutputs {
    private JdbcSourceIndexOutputs() {}

    private record OutputFact(String role, String relativePath, ExactObjectRevision.Target target, String sha256) {
        ExactReceipt verified(String root, ExactObjectRevision exact, String observed) {
            if (!target.acknowledged(exact.versionId()).equals(exact)
                    || !Sha256Digests.equalSha256(sha256, observed)) {
                throw new IllegalArgumentException("Index output differs from its independently verified revision");
            }
            return new ExactReceipt(root + "/" + relativePath, exact, sha256);
        }
    }

    private record SlotFact(UUID id, OutputFact output) {
        SlotFact {
            Objects.requireNonNull(id);
            Objects.requireNonNull(output);
        }
    }

    private record RecordedFact(SlotFact slot, CatalogWriteObjectState state,
            Optional<ExactObjectRevision> revision) {
        RecordedFact {
            Objects.requireNonNull(revision);
            switch (state) {
                case RESERVED, STARTED -> {
                    if (revision.isPresent()) throw new IllegalArgumentException("Unacknowledged index output");
                }
                case ACKNOWLEDGED, VERIFIED -> {
                    var exact = revision.orElseThrow();
                    if (!slot.output().target().acknowledged(exact.versionId()).equals(exact)) {
                        throw new IllegalArgumentException("Index receipt differs from its original slot");
                    }
                }
                default -> throw new IllegalArgumentException("Unqualified original index slot");
            }
        }
    }

    private record Plan(SourcePublicationReservation reservation, SourceSnapshot source,
            List<OutputFact> outputs, int indexCount) {}

    private static Plan plan(Prepared prepared) {
        var candidate = prepared.candidate();
        return new Plan(prepared.request().reservation(), prepared.request().proposal().source(),
                candidate.outputs().stream().map(value -> new OutputFact(
                        value.role().name(), value.relativePath(), value.target(), value.sha256())).toList(),
                candidate.indexMembers().size());
    }

    private static Plan plan(LanceOfficialIndexEvidence.Prepared prepared) {
        var candidate = prepared.candidate();
        return new Plan(prepared.request().reservation(), prepared.request().proposal().source(),
                candidate.outputs().stream().map(value -> new OutputFact(
                        value.role().name(), value.relativePath(), value.target(), value.sha256())).toList(),
                candidate.indexMembers().size());
    }

    private static SlotFact slot(Slot slot) {
        var value = slot.output();
        return new SlotFact(slot.id(), new OutputFact(
                value.role().name(), value.relativePath(), value.target(), value.sha256()));
    }

    private static SlotFact slot(LanceOfficialIndexAuthority.Slot slot) {
        var value = slot.output();
        return new SlotFact(slot.id(), new OutputFact(
                value.role().name(), value.relativePath(), value.target(), value.sha256()));
    }

    private static Recorded recorded(Prepared prepared, RecordedFact retained) {
        var fact = retained.slot().output();
        var output = prepared.candidate().outputs().stream()
                .filter(value -> fact.equals(new OutputFact(
                        value.role().name(), value.relativePath(), value.target(), value.sha256())))
                .findFirst().orElseThrow();
        return new Recorded(new Slot(retained.slot().id(), output), retained.state(), retained.revision());
    }

    private static LanceOfficialIndexAuthority.Recorded recorded(LanceOfficialIndexEvidence.Prepared prepared,
            RecordedFact retained) {
        var fact = retained.slot().output();
        var output = prepared.candidate().outputs().stream()
                .filter(value -> fact.equals(new OutputFact(
                        value.role().name(), value.relativePath(), value.target(), value.sha256())))
                .findFirst().orElseThrow();
        return new LanceOfficialIndexAuthority.Recorded(new LanceOfficialIndexAuthority.Slot(
                retained.slot().id(), output), retained.state(), retained.revision());
    }

    static List<Recorded> reserve(Connection connection, Prepared prepared) throws SQLException {
        return reserve(connection, plan(prepared)).stream().map(value -> recorded(prepared, value)).toList();
    }

    static ExactObjectRevision acknowledged(Connection connection, Prepared prepared, Slot slot)
            throws SQLException {
        return require(connection, plan(prepared), slot(slot)).revision().orElseThrow(() ->
                new IllegalStateException("Original index acknowledgement is unknown"));
    }

    static ExactObjectRevision acknowledged(Connection connection, LanceOfficialIndexEvidence.Prepared prepared,
            LanceOfficialIndexAuthority.Slot slot) throws SQLException {
        return require(connection, plan(prepared), slot(slot)).revision().orElseThrow(() ->
                new IllegalStateException("Original index acknowledgement is unknown"));
    }

    static Recorded memberForProof(Connection connection, Prepared prepared, UUID id, int ordinal)
            throws SQLException {
        return recorded(prepared, memberForProof(connection, plan(prepared), id, ordinal));
    }

    static void start(Connection connection, Prepared prepared, Slot slot) throws SQLException {
        start(connection, plan(prepared), slot(slot));
    }

    static void acknowledge(Connection connection, Prepared prepared, Slot slot, ExactObjectRevision actual)
            throws SQLException {
        acknowledge(connection, plan(prepared), slot(slot), actual);
    }

    static ExactReceipt confirm(Connection connection, Prepared prepared, Slot slot,
            ExactObjectRevision exact, String digest) throws SQLException {
        return confirm(connection, plan(prepared), slot(slot), exact, digest);
    }

    static List<ExactReceipt> verified(Connection connection, Prepared prepared) throws SQLException {
        return verified(connection, plan(prepared));
    }

    static List<LanceOfficialIndexAuthority.Recorded> reserve(Connection connection,
            LanceOfficialIndexEvidence.Prepared prepared) throws SQLException {
        return reserve(connection, plan(prepared)).stream().map(value -> recorded(prepared, value)).toList();
    }

    static LanceOfficialIndexAuthority.Recorded memberForProof(Connection connection,
            LanceOfficialIndexEvidence.Prepared prepared, UUID id, int ordinal)
            throws SQLException {
        return recorded(prepared, memberForProof(connection, plan(prepared), id, ordinal));
    }

    static void start(Connection connection,
            LanceOfficialIndexEvidence.Prepared prepared, LanceOfficialIndexAuthority.Slot slot) throws SQLException {
        start(connection, plan(prepared), slot(slot));
    }

    static void acknowledge(Connection connection,
            LanceOfficialIndexEvidence.Prepared prepared, LanceOfficialIndexAuthority.Slot slot,
            ExactObjectRevision actual)
            throws SQLException {
        acknowledge(connection, plan(prepared), slot(slot), actual);
    }

    static ExactReceipt confirm(Connection connection,
            LanceOfficialIndexEvidence.Prepared prepared, LanceOfficialIndexAuthority.Slot slot,
            ExactObjectRevision exact, String digest) throws SQLException {
        return confirm(connection, plan(prepared), slot(slot), exact, digest);
    }

    static List<ExactReceipt> verified(Connection connection,
            LanceOfficialIndexEvidence.Prepared prepared) throws SQLException {
        return verified(connection, plan(prepared));
    }

    private static List<RecordedFact> reserve(Connection connection, Plan prepared) throws SQLException {
        var original = read(connection, prepared);
        if (original.isEmpty()) {
            var fingerprint = prepared.reservation().fingerprint();
            try (var insert = connection.prepareStatement("""
                    INSERT INTO iceberg_object_owners(fingerprint,index_publication_fingerprint) VALUES(?,?)
                    """)) {
                insert.setString(1, fingerprint);
                insert.setString(2, fingerprint);
                insert.executeUpdate();
            }
            UUID table = requireTable(connection, prepared);
            for (var output : prepared.outputs()) {
                insert(connection, prepared, table, new SlotFact(UUID.randomUUID(), output));
            }
            original = read(connection, prepared);
        }
        return requireInventory(prepared, original);
    }

    private static UUID requireTable(Connection connection, Plan prepared) throws SQLException {
        var source = prepared.source();
        var base = source.table();
        var deployment = source.reference().deployment();
        try (var query = connection.prepareStatement("""
                SELECT z.table_id FROM table_control_registry z
                JOIN table_control_name_reservation n ON n.table_id=z.table_id AND n.catalog_name=z.catalog_name
                    AND n.schema_name=z.schema_name AND n.table_name=z.table_name
                WHERE z.catalog_name=? AND z.catalog_incarnation_id=? AND z.catalog_revision=?
                    AND z.schema_name=? AND z.table_name=? AND z.format='LANCE'
                    AND z.ownership_mode='MANAGED' AND z.state='ACTIVE'
                    AND z.format_table_uuid=? AND z.format_location=?
                FOR SHARE OF z,n
                """)) {
            query.setString(1, deployment.catalog());
            query.setString(2, deployment.incarnation());
            query.setLong(3, deployment.revision());
            query.setString(4, base.key().table().schema());
            query.setString(5, base.key().table().table());
            query.setString(6, base.tableId());
            query.setString(7, base.datasetUri());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original index table is absent");
                UUID table = row.getObject(1, UUID.class);
                if (row.next()) throw new IllegalStateException("Ambiguous original index table");
                return table;
            }
        }
    }

    private static void insert(Connection connection, Plan prepared, UUID table, SlotFact slot) throws SQLException {
        var target = slot.output().target();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(connection, java.util.List.of(
                new PackRegistration(target.provider().name(), target.objectKey(), null)));
        var reservation = prepared.reservation();
        var base = reservation.base();
        var deployment = prepared.source().reference().deployment();
        var output = slot.output();
        try (var insert = connection.prepareStatement("""
                INSERT INTO write_commit_reserved_objects
                (reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
                 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
                 table_root,uri,object_key,bytes,sha256)
                VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,?,?,?,?,?,?,?)
                """)) {
            int p = 1;
            insert.setObject(p++, slot.id());
            insert.setString(p++, reservation.fingerprint());
            insert.setString(p++, reservation.executionId());
            insert.setString(p++, base.key().tenant());
            insert.setString(p++, deployment.catalog());
            insert.setString(p++, deployment.incarnation());
            insert.setLong(p++, deployment.revision());
            insert.setString(p++, base.key().table().schema());
            insert.setString(p++, base.key().table().table());
            insert.setObject(p++, table);
            insert.setString(p++, output.target().provider().name());
            insert.setString(p++, output.target().scopeSha256());
            insert.setString(p++, base.datasetUri());
            insert.setString(p++, base.datasetUri() + "/" + output.relativePath());
            insert.setString(p++, output.target().objectKey());
            insert.setLong(p++, output.target().sizeBytes());
            insert.setBytes(p, HexFormat.of().parseHex(output.sha256()));
            insert.executeUpdate();
        }
    }

    private static List<RecordedFact> read(Connection connection, Plan prepared) throws SQLException {
        var reservation = prepared.reservation();
        var base = reservation.base();
        var deployment = prepared.source().reference().deployment();
        var table = requireTable(connection, prepared);
        var outputs = prepared.outputs();
        try (var query = connection.prepareStatement("""
                SELECT w.* FROM write_commit_reserved_objects w
                JOIN iceberg_object_owners o ON o.fingerprint=w.fingerprint
                    AND o.index_publication_fingerprint=w.fingerprint
                WHERE w.fingerprint=? FOR UPDATE OF w
                """)) {
            query.setString(1, reservation.fingerprint());
            try (var rows = query.executeQuery()) {
                var result = new ArrayList<RecordedFact>();
                while (rows.next()) {
                    String uri = rows.getString("uri");
                    var output = outputs.stream().filter(value -> (base.datasetUri() + "/" + value.relativePath())
                            .equals(uri)).findFirst().orElseThrow(() ->
                                new IllegalStateException("Unknown original scalar index object"));
                    if (!table.equals(rows.getObject("control_table_id", UUID.class))
                            || !reservation.executionId().equals(rows.getString("execution_id"))
                            || !base.key().tenant().equals(rows.getString("tenant_id"))
                            || !deployment.catalog().equals(rows.getString("catalog_name"))
                            || !deployment.incarnation().equals(rows.getString("catalog_incarnation"))
                            || deployment.revision() != rows.getLong("catalog_revision")
                            || !base.key().table().schema().equals(rows.getString("schema_name"))
                            || !base.key().table().table().equals(rows.getString("table_name"))
                            || !base.datasetUri().equals(rows.getString("table_root"))
                            || !output.target().provider().name().equals(rows.getString("provider"))
                            || !output.target().scopeSha256().equals(rows.getString("storage_scope"))
                            || !output.target().objectKey().equals(rows.getString("object_key"))
                            || output.target().sizeBytes() != rows.getLong("bytes")
                            || !java.security.MessageDigest.isEqual(HexFormat.of().parseHex(output.sha256()),
                                    rows.getBytes("sha256"))) {
                        throw new IllegalStateException("Original index output differs from its durable reservation");
                    }
                    result.add(new RecordedFact(new SlotFact(rows.getObject("reservation", UUID.class), output),
                            CatalogWriteObjectState.valueOf(rows.getString("state")),
                            Optional.ofNullable(rows.getString("object_version")).map(output.target()::acknowledged)));
                }
                return List.copyOf(result);
            }
        }
    }

    private static List<RecordedFact> requireInventory(Plan prepared, List<RecordedFact> original) {
        var ordered = new ArrayList<RecordedFact>();
        for (var output : prepared.outputs()) {
            var matched = original.stream().filter(row -> row.slot().output().equals(output)).toList();
            if (matched.size() != 1) throw new IllegalStateException("Incomplete original index roster");
            ordered.add(matched.get(0));
        }
        if (ordered.size() != original.size()) throw new IllegalStateException("Unexpected original index slot");
        return List.copyOf(ordered);
    }

    private static RecordedFact require(Connection connection, Plan prepared, SlotFact slot) throws SQLException {
        return requireInventory(prepared, read(connection, prepared)).stream().filter(row -> row.slot().equals(slot))
                .findFirst().orElseThrow(() -> new IllegalArgumentException("Index slot differs from original roster"));
    }

    /** Reopen the original member slot without modifying its transfer state. */
    private static RecordedFact memberForProof(Connection connection, Plan prepared, UUID id, int ordinal)
            throws SQLException {
        if (ordinal < 0 || ordinal >= prepared.indexCount()) {
            throw new IllegalArgumentException("Index member exceeds its original closed roster");
        }
        return require(connection, prepared, new SlotFact(id, prepared.outputs().get(ordinal)));
    }

    private static void start(Connection connection, Plan prepared, SlotFact slot) throws SQLException {
        if (require(connection, prepared, slot).state() != CatalogWriteObjectState.RESERVED) {
            throw new IllegalStateException("Only the original unsubmitted index output may start");
        }
        advance(connection, slot, CatalogWriteObjectState.STARTED, null);
    }

    private static void acknowledge(Connection connection, Plan prepared, SlotFact slot, ExactObjectRevision actual)
            throws SQLException {
        slot.output().verified(prepared.reservation().base().datasetUri(), actual, slot.output().sha256());
        var retained = require(connection, prepared, slot);
        if (retained.state() == CatalogWriteObjectState.STARTED) {
            advance(connection, slot, CatalogWriteObjectState.ACKNOWLEDGED, actual.versionId());
        } else if (!retained.revision().equals(Optional.of(actual))) {
            throw new IllegalStateException("Original index acknowledgement differs from its retained version");
        }
    }

    private static ExactReceipt confirm(Connection connection, Plan prepared, SlotFact slot,
            ExactObjectRevision exact, String digest) throws SQLException {
        var receipt = slot.output().verified(prepared.reservation().base().datasetUri(), exact, digest);
        var retained = require(connection, prepared, slot);
        if (!retained.revision().equals(Optional.of(exact))) {
            throw new IllegalStateException(
                    "Independent index readback differs from its original acknowledged version");
        }
        if (retained.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
            advance(connection, slot, CatalogWriteObjectState.VERIFIED, exact.versionId());
        } else if (retained.state() != CatalogWriteObjectState.VERIFIED) {
            throw new IllegalStateException("Original index output was never acknowledged");
        }
        return receipt;
    }

    private static List<ExactReceipt> verified(Connection connection, Plan prepared) throws SQLException {
        var root = prepared.reservation().base().datasetUri();
        return requireInventory(prepared, read(connection, prepared)).stream().map(row -> {
            if (row.state() != CatalogWriteObjectState.VERIFIED) {
                throw new IllegalStateException("Original index roster has unverified outputs");
            }
            var output = row.slot().output();
            return output.verified(root, row.revision().orElseThrow(), output.sha256());
        }).toList();
    }

    private static void advance(Connection connection, SlotFact slot, CatalogWriteObjectState state, String version)
            throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE write_commit_reserved_objects SET state=?,object_version=? WHERE reservation=?
                """)) {
            update.setString(1, state.name());
            update.setString(2, version);
            update.setObject(3, slot.id());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Original index slot was absent");
        }
    }
}
