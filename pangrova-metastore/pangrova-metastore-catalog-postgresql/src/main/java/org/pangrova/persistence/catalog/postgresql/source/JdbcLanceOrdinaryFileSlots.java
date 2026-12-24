package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Output;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Recorded;

import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Slot;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole;

import java.net.URI;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** One original V156 ordinary data file in the existing V192 physical ledger. */
final class JdbcLanceOrdinaryFileSlots implements LanceOrdinaryFileAuthority.Session {
    record Context(UUID event, UUID controlTable, CatalogObjectMembership.Scope scope) {}

    @FunctionalInterface
    interface Operation<T> {
        T run(Connection connection) throws SQLException;
    }

    interface Transactions {
        <T> T run(Operation<T> operation);
    }

    private final Issued original;
    private final Context context;
    private final Transactions transactions;

    JdbcLanceOrdinaryFileSlots(Issued original, Context context, Transactions transactions) {
        this.original = Objects.requireNonNull(original);
        this.context = Objects.requireNonNull(context);
        this.transactions = Objects.requireNonNull(transactions);
    }

    static Context requireActive(Connection c, Issued original, CatalogObjectMembership.Scope scope)
            throws SQLException {
        var source = original.source();
        try (var read = c.prepareStatement("""
                SELECT t.event_id,t.admission_seal,t.physical_write_allocation,z.table_id
                FROM task_state_journal t
                JOIN worker_registry w ON w.worker_id=t.worker_id AND w.host=t.worker_host
                    AND w.http_port=t.worker_http_port
                JOIN table_control_registry z ON z.catalog_name=? AND z.catalog_incarnation_id=?
                    AND z.catalog_revision=? AND z.schema_name=? AND z.table_name=?
                    AND z.format='LANCE' AND z.ownership_mode='MANAGED' AND z.state='ACTIVE'
                    AND z.format_table_uuid=? AND z.format_location=?
                JOIN table_control_name_reservation n ON n.table_id=z.table_id AND n.catalog_name=z.catalog_name
                    AND n.schema_name=z.schema_name AND n.table_name=z.table_name
                WHERE t.query_id=? AND t.task_id=? AND t.coordinator_id=? AND t.owner_incarnation=?
                    AND t.owner_fencing_token=? AND w.admission_domain_id=? AND w.incarnation_id=?
                    AND t.state='SCHEDULED' AND t.report_sequence=0 AND t.recovery_drain_receipt IS NULL
                    AND extract(epoch FROM clock_timestamp())*1000<?
                    AND NOT EXISTS (SELECT 1 FROM task_state_journal terminal
                        WHERE terminal.query_id=t.query_id AND terminal.task_id=t.task_id
                            AND terminal.owner_incarnation=t.owner_incarnation
                            AND terminal.owner_fencing_token=t.owner_fencing_token
                            AND terminal.report_sequence>0 AND terminal.state IN ('FINISHED','FAILED','CANCELLED'))
                FOR SHARE OF t,w,z,n
                """)) {
            var deployment = original.deployment();
            int i = 1;
            read.setString(i++, deployment.catalog());
            read.setString(i++, deployment.incarnation());
            read.setLong(i++, deployment.revision());
            read.setString(i++, source.key().table().schema());
            read.setString(i++, source.key().table().table());
            read.setString(i++, source.tableId());
            read.setString(i++, source.datasetUri());
            read.setString(i++, original.executionId());
            read.setString(i++, original.taskId());
            read.setString(i++, original.ownerId());
            read.setString(i++, original.ownerIncarnation());
            read.setLong(i++, original.ownerToken());
            read.setString(i++, original.workerDomain());
            read.setString(i++, original.workerIncarnation());
            read.setLong(i, original.deadlineEpochMs());
            try (var row = read.executeQuery()) {
                if (!row.next() || !matchesIssuance(row, original)) {
                    throw new IllegalStateException("Ordinary file has no exact active original task issuance");
                }
                var result = new Context(row.getObject("event_id", UUID.class),
                        row.getObject("table_id", UUID.class), scope);
                if (row.next()) throw new IllegalStateException("Ambiguous original ordinary file issuance");
                return result;
            }
        }
    }

    private static boolean matchesIssuance(ResultSet row, Issued original) throws SQLException {
        try {
            return Arrays.equals(original.seal(), row.getBytes("admission_seal"))
                    && original.inventory().equals(CanonicalJsonMapper.readValue(
                            row.getString("physical_write_allocation"), PhysicalWriteIssuance.class));
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new IllegalStateException("Malformed ordinary physical issuance inventory", malformed);
        }
    }

    @Override
    public Recorded reserve(Output actual) {
        if (actual.bytes() > original.maximumBytes(actual.role())) {
            throw new IllegalArgumentException("Ordinary data file exceeds its original staging grant");
        }
        return transactions.run(c -> {
            enrollOwner(c);
            var retained = retained(c, actual.role(), actual.ordinal());
            if (retained.isPresent()) {
                var prior = retained.orElseThrow();
                if (!prior.slot().output().equals(actual)) {
                    throw new IllegalStateException("Ordinary closed SDK output differs on replay");
                }
                return prior;
            }
            requireOriginalCohort(c, actual);
            var slot = slot(UUID.randomUUID(), actual);
            insert(c, slot);
            return retained(c, actual.role(), actual.ordinal()).orElseThrow();
        });
    }

    @Override
    public Recorded retained(Output actual) {
        return transactions.run(c -> {
            var record = retained(c, actual.role(), actual.ordinal())
                    .orElseThrow(() -> new IllegalStateException("No original file slot"));
            if (!record.slot().output().equals(actual)) {
                throw new IllegalStateException("Ordinary closed SDK output differs on replay");
            }
            return record;
        });
    }

    /** The existing per-owner row lock serializes mutually exclusive actual file cohorts. */
    private void requireOriginalCohort(Connection c, Output output) throws SQLException {
        int verifiedData = 0;
        try (var read = c.prepareStatement("""
                SELECT ordinary_slot_role,state,COALESCE(ordinary_data_ordinal,0) AS ordinal
                FROM write_commit_reserved_objects WHERE fingerprint=? ORDER BY ordinal FOR SHARE
                """)) {
            read.setString(1, original.fingerprint());
            try (var rows = read.executeQuery()) {
                while (rows.next()) {
                    var role = LanceOrdinaryFileRole.valueOf(rows.getString("ordinary_slot_role"));
                    if (role == LanceOrdinaryFileRole.EMPTY_TRANSACTION
                            || output.role() == LanceOrdinaryFileRole.EMPTY_TRANSACTION
                            || role != LanceOrdinaryFileRole.DATA || !"VERIFIED".equals(rows.getString("state"))
                            || rows.getInt("ordinal") != verifiedData) {
                        throw new IllegalStateException("Original file custody differs from its closed data prefix");
                    }
                    verifiedData++;
                }
            }
        }
        if ((output.role() == LanceOrdinaryFileRole.DATA && output.ordinal() != verifiedData)
                || (output.role() == LanceOrdinaryFileRole.TRANSACTION && verifiedData == 0)) {
            throw new IllegalStateException("Original next slot has no independently verified data prefix");
        }
    }

    private Slot slot(UUID id, Output output) {
        return new Slot(id, original.fingerprint(), output, new ExactObjectRevision.Target(
                StorageObjectScope.requireRemoteProvider(original.source().datasetUri()),
                context.scope().namespaceId(), URI.create(original.objectUri(output)).getRawPath()
                        .substring(1), output.bytes()));
    }

    private void enrollOwner(Connection c) throws SQLException {
        try (var insert = c.prepareStatement("""
                INSERT INTO iceberg_object_owners(fingerprint,worker_write_issuance_event,worker_write_scope_sha256,
                    worker_write_source_sha256,worker_write_authorization_sha256,worker_write_principal,
                    worker_write_file_bytes,worker_write_deadline_ms)
                    VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(fingerprint) DO NOTHING
                """)) {
            insert.setString(1, original.fingerprint());
            insert.setObject(2, context.event());
            insert.setString(3, context.scope().namespaceId());
            insert.setString(4, original.sourceSha256());
            insert.setString(5, original.authorizationSha256());
            insert.setString(6, original.principal());
            insert.setLong(7, original.maximumFileBytes());
            insert.setLong(8, original.deadlineEpochMs());
            insert.executeUpdate();
        }
        try (var read = c.prepareStatement("SELECT * FROM iceberg_object_owners WHERE fingerprint=? FOR UPDATE")) {
            read.setString(1, original.fingerprint());
            try (var row = read.executeQuery()) {
                if (!row.next() || !matchesOwner(row)) {
                    throw new IllegalStateException("Ordinary physical owner differs from its original admission");
                }
            }
        }
    }

    private boolean matchesOwner(ResultSet row) throws SQLException {
        return context.event().equals(row.getObject("worker_write_issuance_event", UUID.class))
                && context.scope().namespaceId().equals(row.getString("worker_write_scope_sha256"))
                && original.sourceSha256().equals(row.getString("worker_write_source_sha256"))
                && original.authorizationSha256().equals(row.getString("worker_write_authorization_sha256"))
                && original.principal().equals(row.getString("worker_write_principal"))
                && original.maximumFileBytes() == row.getLong("worker_write_file_bytes")
                && original.deadlineEpochMs() == row.getLong("worker_write_deadline_ms");
    }

    private void insert(Connection c, Slot slot) throws SQLException {
        var target = slot.target();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, java.util.List.of(
                new PackRegistration(target.provider().name(), target.objectKey(), null)));
        try (var insert = c.prepareStatement("""
                INSERT INTO write_commit_reserved_objects
                (reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
                 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
                 table_root,uri,object_key,bytes,sha256,ordinary_slot_role,ordinary_data_ordinal)
                VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,?,?,?,?,?,?,?,?,?)
                """)) {
            var d = original.deployment();
            var key = original.source().key();
            int i = 1;
            insert.setObject(i++, slot.id());
            insert.setString(i++, slot.ownerFingerprint());
            insert.setString(i++, original.executionId());
            insert.setString(i++, key.tenant());
            insert.setString(i++, d.catalog());
            insert.setString(i++, d.incarnation());
            insert.setLong(i++, d.revision());
            insert.setString(i++, key.table().schema());
            insert.setString(i++, key.table().table());
            insert.setObject(i++, context.controlTable());
            insert.setString(i++, slot.target().provider().name());
            insert.setString(i++, context.scope().namespaceId());
            insert.setString(i++, context.scope().tableRoot());
            insert.setString(i++, original.objectUri(slot.output()));
            insert.setString(i++, slot.target().objectKey());
            insert.setLong(i++, slot.output().bytes());
            insert.setBytes(i++, HexFormat.of().parseHex(slot.output().sha256()));
            insert.setString(i++, slot.output().role().name());
            if (slot.output().role() == LanceOrdinaryFileRole.DATA) insert.setInt(i, slot.output().ordinal());
            else insert.setNull(i, java.sql.Types.INTEGER);
            if (insert.executeUpdate() != 1) throw new IllegalStateException("Ordinary physical slot was not reserved");
        }
    }

    private Optional<Recorded> retained(Connection c, LanceOrdinaryFileRole role, int ordinal) throws SQLException {
        try (var read = c.prepareStatement(
                "SELECT * FROM write_commit_reserved_objects WHERE fingerprint=? "
                        + "AND ordinary_slot_role=? AND COALESCE(ordinary_data_ordinal,0)=? FOR UPDATE")) {
            read.setString(1, original.fingerprint());
            read.setString(2, role.name());
            read.setInt(3, ordinal);
            try (var row = read.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var slot = slot(row.getObject("reservation", UUID.class),
                        new Output(role, ordinal, row.getLong("bytes"),
                                HexFormat.of().formatHex(row.getBytes("sha256"))));
                if (!matchesSlot(row, slot)) throw new IllegalStateException("Original physical slot differs");
                var state = CatalogWriteObjectState.valueOf(row.getString("state"));
                var version = Optional.ofNullable(row.getString("object_version")).map(slot.target()::acknowledged);
                if (row.next()) throw new IllegalStateException("Original ordinary file owns more than one data slot");
                return Optional.of(new Recorded(slot, state, version));
            }
        }
    }

    private boolean matchesSlot(ResultSet row, Slot slot) throws SQLException {
        var d = original.deployment();
        var key = original.source().key();
        return original.executionId().equals(row.getString("execution_id"))
                && key.tenant().equals(row.getString("tenant_id"))
                && d.catalog().equals(row.getString("catalog_name"))
                && d.incarnation().equals(row.getString("catalog_incarnation"))
                && d.revision() == row.getLong("catalog_revision")
                && key.table().schema().equals(row.getString("schema_name"))
                && key.table().table().equals(row.getString("table_name"))
                && context.controlTable().equals(row.getObject("control_table_id", UUID.class))
                && matchesObject(row, slot);
    }

    private boolean matchesObject(ResultSet row, Slot slot) throws SQLException {
        return row.getObject("format_table_uuid") == null && row.getObject("base_snapshot") == null
                && row.getObject("issued_event") == null
                && slot.target().provider().name().equals(row.getString("provider"))
                && context.scope().namespaceId().equals(row.getString("storage_scope"))
                && context.scope().tableRoot().equals(row.getString("table_root"))
                && original.objectUri(slot.output()).equals(row.getString("uri"))
                && slot.output().role().name().equals(row.getString("ordinary_slot_role"))
                && slot.output().ordinal() == row.getInt("ordinary_data_ordinal")
                && slot.target().objectKey().equals(row.getString("object_key"));
    }

    private Recorded requireSlot(Connection c, Slot slot) throws SQLException {
        enrollOwner(c);
        var current = retained(c, slot.output().role(), slot.output().ordinal()).orElseThrow();
        if (!current.slot().equals(slot)) throw new IllegalArgumentException("Ordinary slot differs from its owner");
        return current;
    }

    @Override
    public void start(Slot slot) {
        transactions.run(c -> {
            if (requireSlot(c, slot).state() != CatalogWriteObjectState.RESERVED) {
                throw new IllegalStateException("Ordinary physical submission already started");
            }
            advance(c, slot, CatalogWriteObjectState.STARTED, null);
            return null;
        });
    }

    @Override
    public void acknowledge(Slot slot, ExactObjectRevision originalRevision) {
        slot.requireRevision(originalRevision);
        transactions.run(c -> {
            var current = requireSlot(c, slot);
            if (current.state() == CatalogWriteObjectState.STARTED) {
                advance(c, slot, CatalogWriteObjectState.ACKNOWLEDGED, originalRevision.versionId());
            } else if (!current.revision().equals(Optional.of(originalRevision))) {
                throw new IllegalStateException("Ordinary original provider receipt differs or never started");
            }
            return null;
        });
    }

    @Override
    public ExactObjectRevision acknowledged(Slot slot) {
        return transactions.run(c -> requireSlot(c, slot).revision().orElseThrow());
    }

    @Override
    public CatalogObjectMembership.ExactReceipt confirm(
            Slot slot, ExactObjectRevision originalRevision, String digest) {
        slot.requireRevision(originalRevision);
        if (!Sha256Digests.equalSha256(slot.output().sha256(), digest)) {
            throw new IllegalArgumentException("Independent ordinary SDK object readback differs");
        }
        return transactions.run(c -> {
            var current = requireSlot(c, slot);
            if (!current.revision().equals(Optional.of(originalRevision))) {
                throw new IllegalStateException("Independent readback differs from original provider acknowledgement");
            }
            if (current.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
                advance(c, slot, CatalogWriteObjectState.VERIFIED, originalRevision.versionId());
            }
            return new CatalogObjectMembership.ExactReceipt(original.objectUri(slot.output()),
                    originalRevision, digest);
        });
    }

    private static void advance(Connection c, Slot slot, CatalogWriteObjectState state, String version)
            throws SQLException {
        try (var update = c.prepareStatement(
                "UPDATE write_commit_reserved_objects SET state=?,object_version=? WHERE reservation=?")) {
            update.setString(1, state.name());
            update.setString(2, version);
            update.setObject(3, slot.id());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Original ordinary slot was absent");
        }
    }
}
