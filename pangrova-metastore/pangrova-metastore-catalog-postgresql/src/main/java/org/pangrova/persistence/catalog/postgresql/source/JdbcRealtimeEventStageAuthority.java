package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract.Issued;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts.Fragment;
import org.pangrova.protocol.catalog.RealtimeEventAcknowledgement;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import javax.sql.DataSource;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Event fragment staging over the existing original Worker-owned physical slot ledger. */
public final class JdbcRealtimeEventStageAuthority implements RealtimeEventStageAuthority {
    private final JdbcConnectionSource connections;

    /** Uses the existing catalog database and original physical slot ledger. */
    public JdbcRealtimeEventStageAuthority(DataSource dataSource) {
        this.connections = Objects.requireNonNull(dataSource)::getConnection;
    }

    @Override
    public Session open(Issued issued) {
        var facts = transaction(connection -> active(connection, issued));
        return new OriginalSession(issued, facts);
    }

    /** Preserve only the joined original provider ACK after the same task has drained or lost its lease. */
    public ExactObjectRevision retainAcknowledgement(RealtimeEventAcknowledgement acknowledgement) {
        return JdbcObjectAcknowledgement.record(recorded -> transaction(c -> {
            var revision = originalAcknowledgement(c, acknowledgement, true);
            recorded.accept(revision);
            return revision;
        }), () -> transaction(c -> originalAcknowledgement(c, acknowledgement, false)));
    }

    private static ExactObjectRevision originalAcknowledgement(Connection c, RealtimeEventAcknowledgement a,
            boolean allowTransition) throws SQLException {
        try (var lock = c.prepareStatement("SELECT fingerprint FROM iceberg_object_owners "
                + "WHERE fingerprint=? AND worker_realtime_event FOR SHARE")) {
            lock.setString(1, a.fingerprint());
            try (var row = lock.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Retained original event owner is absent");
            }
        }
        try (var read = c.prepareStatement("""
                SELECT i.admission_seal,i.physical_write_allocation,i.query_id,s.*,
                    s.realtime_event_slot=CAST(? AS jsonb) AS exact_metadata
                FROM physical_write_issuance_inventory i
                JOIN iceberg_object_owners o ON o.worker_write_issuance_event=i.event_id
                JOIN write_commit_reserved_objects s ON s.fingerprint=o.fingerprint
                JOIN worker_registry w ON w.worker_id=i.worker_id
                WHERE i.task_id=? AND o.fingerprint=? AND o.worker_realtime_event AND s.reservation=?
                    AND w.admission_domain_id=? AND w.incarnation_id=?
                FOR UPDATE OF s FOR SHARE OF w
                """)) {
            int index = 1;
            read.setString(index++, fragmentMetadata(a.fragment()));
            read.setString(index++, a.fragment().taskId());
            read.setString(index++, a.fingerprint());
            read.setObject(index++, a.reservation());
            read.setString(index++, a.workerAdmissionDomainId());
            read.setString(index, a.workerIncarnationId());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("No retained original event ACK slot");
                requireLateOriginal(row, a);
                String state = row.getString("state");
                String version = row.getString("object_version");
                if (row.next()) throw new IllegalStateException("Ambiguous retained original event ACK");
                if (allowTransition && state.equals("STARTED")) {
                    try (var update = c.prepareStatement("""
                            UPDATE write_commit_reserved_objects SET state='ACKNOWLEDGED',object_version=?
                            WHERE reservation=? AND state='STARTED'
                            """)) {
                        update.setString(1, a.revision().versionId());
                        update.setObject(2, a.reservation());
                        if (update.executeUpdate() != 1) {
                            throw new IllegalStateException("Original event ACK lost slot");
                        }
                    }
                } else if (!(state.equals("ACKNOWLEDGED") || state.equals("VERIFIED"))
                        || !a.revision().versionId().equals(version)) {
                    throw new IllegalStateException("Original event ACK differs from the retained provider version");
                }
                return a.revision();
            }
        }
    }

    private static void requireLateOriginal(java.sql.ResultSet row, RealtimeEventAcknowledgement a)
            throws SQLException {
        try {
            byte[] bytes = row.getBytes("admission_seal");
            var inventory = CanonicalJsonMapper.readValue(row.getString("physical_write_allocation"),
                    PhysicalWriteIssuance.class);
            var extent = inventory.realtimeEventExtent();
            var f = a.fragment();
            var revision = a.revision();
            String contentSha = f.contentSha256();
            if (extent == null || !Sha256Digests.sha256Hex(bytes).equals(a.fingerprint())
                    || !f.matchesSeal(bytes)
                    || !row.getString("query_id").equals(f.executionId())
                    || !inventory.generation().equals(
                            f.requestSha256())
                    || !inventory.writeId().equals(f.allocationId())
                    || !extent.sourceProvider().equals(f.sourceProvider())
                    || !extent.sourceIncarnation().equals(f.sourceIncarnation())
                    || !row.getBoolean("exact_metadata") || !row.getString("uri").equals(
                        inventory.objectLocation() + "/fragment-" + contentSha + ".arrow")
                    || !row.getString("uri").equals(row.getString("table_root") + "/" + f.relativePath())
                    || !revision.provider().name().equals(row.getString("provider"))
                    || !revision.scopeSha256().equals(row.getString("storage_scope"))
                    || !revision.objectKey().equals(row.getString("object_key"))
                    || revision.sizeBytes() != row.getLong("bytes")
                    || !Arrays.equals(f.contentDigest(), row.getBytes("sha256"))) {
                throw new IllegalArgumentException("Late event ACK differs from exact retained original issue or slot");
            }
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("Invalid retained event issuance", e);
        }
    }

    static String fragmentMetadata(Fragment receipt) {
        return CanonicalJsonMapper.writeValueAsStringUnchecked(Map.of("topic", receipt.topic(),
                "partition", receipt.partition(), "firstOffset", receipt.firstOffset(),
                "lastOffsetExclusive", receipt.lastOffsetExclusive(), "rows", receipt.rows(),
                "shardId", receipt.shardHex()));
    }

    private record Facts(UUID event, UUID controlTable, String sourceHash, String schema, String table) {}

    private static Facts active(Connection c, Issued original) throws SQLException {
        var inventory = original.inventory();
        try (var read = c.prepareStatement("""
                SELECT t.event_id,t.admission_seal,t.physical_write_allocation,z.table_id,
                    h.schema_name,h.table_name,h.payload
                FROM task_state_journal t
                JOIN execution_anchor x ON x.execution_id=t.query_id
                JOIN worker_registry w ON w.worker_id=t.worker_id AND w.host=t.worker_host
                    AND w.http_port=t.worker_http_port
                JOIN managed_source_heads h ON h.catalog_name=? AND h.catalog_incarnation=? AND h.tenant_id=?
                    AND h.dataset_uri=? AND h.visible_version=? AND h.table_id=?
                JOIN table_control_registry z ON z.catalog_name=h.catalog_name AND z.schema_name=h.schema_name
                    AND z.table_name=h.table_name AND z.format_table_uuid=h.table_id AND z.format_location=h.dataset_uri
                WHERE t.query_id=? AND t.task_id=? AND t.state='SCHEDULED' AND t.report_sequence=0
                    AND t.recovery_drain_receipt IS NULL AND w.admission_domain_id=? AND w.incarnation_id=?
                    AND x.owner_id=t.coordinator_id AND x.owner_incarnation=t.owner_incarnation
                    AND x.fencing_token=t.owner_fencing_token AND x.recovery_drain_state<>2
                    AND x.expires_at>clock_timestamp() AND extract(epoch FROM clock_timestamp())*1000<?
                    AND NOT EXISTS(SELECT 1 FROM task_state_journal terminal WHERE terminal.query_id=t.query_id
                        AND terminal.task_id=t.task_id AND terminal.owner_incarnation=t.owner_incarnation
                        AND terminal.owner_fencing_token=t.owner_fencing_token AND terminal.report_sequence>0
                        AND terminal.state IN('FINISHED','FAILED','CANCELLED'))
                FOR SHARE OF t,x,w,h,z
                """)) {
            int i = 1;
            read.setString(i++, inventory.catalogName());
            read.setString(i++, inventory.catalogIncarnation());
            read.setString(i++, inventory.tenantId());
            read.setString(i++, original.scope().tableRoot());
            read.setLong(i++, inventory.baseSnapshotId());
            read.setString(i++, original.targetTableId());
            read.setString(i++, original.executionId());
            read.setString(i++, original.taskId());
            read.setString(i++, original.workerAdmissionDomainId());
            read.setString(i++, original.workerIncarnationId());
            read.setLong(i, original.deadlineEpochMs());
            try (var row = read.executeQuery()) {
                if (!row.next() || !matchesIssuance(original, row)) {
                    throw new IllegalStateException("No exact active original event task issuance");
                }
                var result = new Facts(row.getObject("event_id", UUID.class), row.getObject("table_id", UUID.class),
                        Sha256Digests.sha256Hex(row.getBytes("payload")), row.getString("schema_name"),
                        row.getString("table_name"));
                if (row.next()) throw new IllegalStateException("Ambiguous original event issuance");
                return result;
            }
        }
    }

    private static boolean matchesIssuance(Issued original, java.sql.ResultSet row) throws SQLException {
        try {
            return Arrays.equals(original.seal(), row.getBytes("admission_seal"))
                    && original.inventory().equals(CanonicalJsonMapper.readValue(
                            row.getString("physical_write_allocation"), PhysicalWriteIssuance.class));
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalStateException("Malformed original realtime issuance", failure);
        }
    }

    private final class OriginalSession implements Session {
        private final Issued original;
        private final Facts facts;

        private OriginalSession(Issued original, Facts facts) {
            this.original = original;
            this.facts = facts;
        }

        @Override public void requireCurrent() {
            transaction(c -> {
                requireFacts(c);
                return null;
            });
        }

        private void requireFacts(Connection c) throws SQLException {
            if (!facts.equals(active(c, original))) throw new IllegalStateException("Original event owner changed");
        }

        @Override public Recorded reserve(Fragment receipt, ExactObjectRevision.Target target) {
            requireTarget(receipt, target);
            return transaction(c -> {
                requireFacts(c);
                enroll(c);
                var previous = retained(c, receipt, target);
                if (previous.isPresent()) return previous.orElseThrow();
                var slot = new Slot(UUID.randomUUID(), receipt, target);
                insert(c, slot);
                return retained(c, receipt, target).orElseThrow();
            });
        }

        @Override public Recorded retained(Fragment receipt, ExactObjectRevision.Target target) {
            requireTarget(receipt, target);
            return transaction(c -> {
                lockOwner(c);
                return retained(c, receipt, target).orElseThrow();
            });
        }

        private void requireTarget(Fragment receipt, ExactObjectRevision.Target target) {
            original.requireFragment(receipt);
            String uri = original.scope().tableRoot() + "/" + receipt.relativePath();
            var location = URI.create(uri);
            if (target.sizeBytes() <= 0
                    || target.sizeBytes() > RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES
                    || target.sizeBytes() > original.inventory().realtimeEventExtent().maximumBytes()
                    || !target.scopeSha256().equals(original.scope().namespaceId())
                    || target.provider() != StorageType.valueOf(location.getScheme().toUpperCase(java.util.Locale.ROOT))
                    || !target.objectKey().equals(location.getRawPath().substring(1))) {
                throw new IllegalArgumentException(
                        "Event fragment target differs from original private staging extent");
            }
        }

        private void enroll(Connection c) throws SQLException {
            try (var insert = c.prepareStatement("""
                    INSERT INTO iceberg_object_owners(fingerprint,worker_write_issuance_event,worker_write_scope_sha256,
                        worker_write_source_sha256,worker_write_authorization_sha256,worker_write_principal,
                        worker_write_file_bytes,worker_write_deadline_ms,worker_realtime_event)
                    VALUES(?,?,?,?,?,?,?,?,true) ON CONFLICT(fingerprint) DO NOTHING
                    """)) {
                int i = 1;
                insert.setString(i++, original.fingerprint());
                insert.setObject(i++, facts.event());
                insert.setString(i++, original.scope().namespaceId());
                insert.setString(i++, facts.sourceHash());
                insert.setString(i++, original.inventory().realtimeEventExtent().authorizationSha256());
                insert.setString(i++, original.principal());
                insert.setLong(i++, RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES);
                insert.setLong(i, original.deadlineEpochMs());
                insert.executeUpdate();
            }
            lockOwner(c);
        }

        private void lockOwner(Connection c) throws SQLException {
            try (var read = c.prepareStatement("""
                    SELECT * FROM iceberg_object_owners WHERE fingerprint=? AND worker_realtime_event
                        AND worker_write_issuance_event=? AND worker_write_scope_sha256=?
                        AND worker_write_source_sha256=? AND worker_write_authorization_sha256=?
                        AND worker_write_principal=? AND worker_write_file_bytes=? AND worker_write_deadline_ms=?
                    FOR UPDATE
                    """)) {
                int i = 1;
                read.setString(i++, original.fingerprint());
                read.setObject(i++, facts.event());
                read.setString(i++, original.scope().namespaceId());
                read.setString(i++, facts.sourceHash());
                read.setString(i++, original.inventory().realtimeEventExtent().authorizationSha256());
                read.setString(i++, original.principal());
                read.setLong(i++, RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES);
                read.setLong(i, original.deadlineEpochMs());
                try (var row = read.executeQuery()) {
                    if (!row.next()) throw new IllegalStateException("Retained event owner differs from original");
                }
            }
        }

        private String uri(Fragment receipt) {
            return original.scope().tableRoot() + "/" + receipt.relativePath();
        }

        private void insert(Connection c, Slot slot) throws SQLException {
            var a = original.inventory();
            var t = slot.target();
            JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, java.util.List.of(
                    new PackRegistration(t.provider().name(), t.objectKey(), null)));
            var r = slot.original();
            try (var insert = c.prepareStatement("""
                    INSERT INTO write_commit_reserved_objects(reservation,fingerprint,execution_id,tenant_id,
                        catalog_name,catalog_incarnation,catalog_revision,schema_name,table_name,control_table_id,
                        provider,storage_scope,table_root,uri,object_key,bytes,sha256,realtime_event_slot)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,CAST(? AS jsonb))
                    """)) {
                int i = 1;
                insert.setObject(i++, slot.id());
                insert.setString(i++, original.fingerprint());
                insert.setString(i++, original.executionId());
                insert.setString(i++, a.tenantId());
                insert.setString(i++, a.catalogName());
                insert.setString(i++, a.catalogIncarnation());
                insert.setLong(i++, a.catalogRevision());
                insert.setString(i++, facts.schema());
                insert.setString(i++, facts.table());
                insert.setObject(i++, facts.controlTable());
                insert.setString(i++, t.provider().name());
                insert.setString(i++, t.scopeSha256());
                insert.setString(i++, original.scope().tableRoot());
                insert.setString(i++, uri(r));
                insert.setString(i++, t.objectKey());
                insert.setLong(i++, t.sizeBytes());
                insert.setBytes(i++, r.contentDigest());
                insert.setString(i, fragmentMetadata(r));
                if (insert.executeUpdate() != 1) {
                    throw new IllegalStateException("Original event slot was not reserved");
                }
            }
        }

        private Optional<Recorded> retained(Connection c, Fragment receipt,
                ExactObjectRevision.Target target) throws SQLException {
            try (var read = c.prepareStatement("""
                    SELECT reservation,state,object_version,provider,storage_scope,object_key,bytes,sha256,
                        realtime_event_slot=CAST(? AS jsonb) AS exact_metadata
                    FROM write_commit_reserved_objects WHERE fingerprint=? AND uri=? FOR UPDATE
                    """)) {
                read.setString(1, fragmentMetadata(receipt));
                read.setString(2, original.fingerprint());
                read.setString(3, uri(receipt));
                try (var row = read.executeQuery()) {
                    if (!row.next()) return Optional.empty();
                    if (!row.getBoolean("exact_metadata") || !target.provider().name().equals(row.getString("provider"))
                            || !target.scopeSha256().equals(row.getString("storage_scope"))
                            || !target.objectKey().equals(row.getString("object_key"))
                            || target.sizeBytes() != row.getLong("bytes")
                            || !Arrays.equals(receipt.contentDigest(), row.getBytes("sha256"))) {
                        throw new IllegalStateException(
                                "Retained event object differs from its immutable original slot");
                    }
                    var slot = new Slot(row.getObject("reservation", UUID.class), receipt, target);
                    var version = Optional.ofNullable(row.getString("object_version")).map(target::acknowledged);
                    return Optional.of(new Recorded(slot, CatalogWriteObjectState.valueOf(row.getString("state")),
                            version));
                }
            }
        }

        private Recorded requireSlot(Connection c, Slot slot) throws SQLException {
            requireTarget(slot.original(), slot.target());
            lockOwner(c);
            var recorded = retained(c, slot.original(), slot.target()).orElseThrow();
            if (!recorded.slot().equals(slot)) throw new IllegalStateException("Wrong original event slot");
            return recorded;
        }

        @Override public void start(Slot slot) {
            transaction(c -> {
                requireFacts(c);
                if (requireSlot(c, slot).state() != CatalogWriteObjectState.RESERVED) {
                    throw new IllegalStateException("Original event PUT already started");
                }
                advance(c, slot, CatalogWriteObjectState.STARTED, null);
                return null;
            });
        }

        @Override public void acknowledge(Slot slot, ExactObjectRevision revision) {
            transaction(c -> {
                var current = requireSlot(c, slot);
                requireRevision(slot, revision);
                if (current.revision().filter(revision::equals).isPresent()) return null;
                if (current.state() != CatalogWriteObjectState.STARTED) {
                    throw new IllegalStateException("Original event ACK requires the joined original PUT");
                }
                advance(c, slot, CatalogWriteObjectState.ACKNOWLEDGED, revision.versionId());
                return null;
            });
        }

        @Override public ExactObjectRevision acknowledged(Slot slot) {
            return transaction(c -> requireSlot(c, slot).revision().orElseThrow());
        }

        @Override public CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision revision,
                String observedSha256) {
            return transaction(c -> {
                requireFacts(c);
                var current = requireSlot(c, slot);
                requireRevision(slot, revision);
                if (!current.revision().filter(revision::equals).isPresent()
                        || !Sha256Digests.equalSha256(observedSha256, slot.original().contentSha256())) {
                    throw new IllegalStateException("Independent event observation differs from its original ACK");
                }
                if (current.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
                    advance(c, slot, CatalogWriteObjectState.VERIFIED, revision.versionId());
                } else if (current.state() != CatalogWriteObjectState.VERIFIED) {
                    throw new IllegalStateException("Original event stage is not acknowledged");
                }
                return new CatalogObjectMembership.ExactReceipt(uri(slot.original()), revision, observedSha256);
            });
        }

        private void requireRevision(Slot slot, ExactObjectRevision revision) {
            if (!slot.target().acknowledged(revision.versionId()).equals(revision)) {
                throw new IllegalArgumentException("Provider ACK differs from original event object target");
            }
        }

        private void advance(Connection c, Slot slot, CatalogWriteObjectState state, String version)
                throws SQLException {
            try (var update = c.prepareStatement("""
                    UPDATE write_commit_reserved_objects SET state=?,object_version=?
                        WHERE reservation=? AND fingerprint=?
                    """)) {
                update.setString(1, state.name());
                update.setString(2, version);
                update.setObject(3, slot.id());
                update.setString(4, original.fingerprint());
                if (update.executeUpdate() != 1) throw new IllegalStateException("Original event slot transition lost");
            }
        }

        @Override public void close() { /* Original ledger remains durable for publication and recovery. */ }
    }

    @FunctionalInterface
    private interface Operation<T> {
        T apply(Connection connection) throws SQLException;
    }

    private <T> T transaction(Operation<T> operation) {
        try (var c = connections.open()) {
            c.setAutoCommit(false);
            try {
                T result = operation.apply(c);
                c.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    c.rollback();
                } catch (SQLException rollback) {
                    failure.addSuppressed(rollback);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Original realtime event ledger transaction failed", failure);
        }
    }
}
