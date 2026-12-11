package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.catalog.postgresql.source.exception.RetainedReadFailure;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.persistence.catalog.postgresql.enums.IcebergPublicationOwnerKind;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Optional;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Transaction-local catalog decision. The caller holds the original journal and execution authority. */
final class JdbcIcebergCatalogPublication {
    private static final int MAX_OBJECTS = IcebergCatalogPublication.MAX_MEMBERS;
    private static final int PAGE = 256;
    private static final long MAX_IDENTITY_BYTES = 64L * 1024 * 1024;
    private static final Set<String> JDBC_PROPERTIES = Set.of("jdbc.user", "jdbc.password",
            "jdbc.currentSchema", "jdbc.schema-version", "jdbc.init-catalog-tables");

    private JdbcIcebergCatalogPublication() {}

    record Member(UUID reservation, String fingerprint, Receipt receipt) {}

    /** Common immutable publication proof. Only an ordinary write has a native DML finalization. */
    record Accepted(String fingerprint, String baseUri, String uri, UUID metadataSlot, long snapshot,
            long sequence, long count, String membershipDigest, IcebergPublicationOwnerKind ownerKind) {
        NativeWriteFinalization writeOutcome() {
            if (ownerKind != IcebergPublicationOwnerKind.WRITE) {
                throw new IllegalStateException("Iceberg maintenance publication is not an ordinary write receipt");
            }
            return new NativeWriteFinalization(NativeWriteCommitOutcome.COMMITTED, snapshot,
                    HexFormat.of().parseHex(membershipDigest));
        }
    }

    record WriteInput(String schema, String parent, Member base, Map<String, Member> inventory, Accepted accepted) {
        WriteInput {
            inventory = Map.copyOf(inventory);
        }

        Map<String, Receipt> receipts() {
            return retainedReceipts(inventory);
        }
    }

    record Prepared(String schema, String parent, Member base, Member next, Map<String, Member> inventory,
            NativeWriteFinalization replay) {
        Prepared {
            inventory = Map.copyOf(inventory);
        }

        Map<String, Receipt> receipts() {
            return retainedReceipts(inventory);
        }
    }

    private static Map<String, Receipt> retainedReceipts(Map<String, Member> inventory) {
        var result = new HashMap<String, Receipt>();
        inventory.forEach((uri, member) -> result.put(uri, member.receipt()));
        return Map.copyOf(result);
    }

    /** Original exact verified inventory; stage result descriptors must not become table members. */
    record CompactionInput(IcebergCatalogPublication.Retained parent, String settlementSha256,
            Map<String, Member> inventory, Set<String> resultUris, Set<String> dataUris) {
        CompactionInput {
            inventory = Map.copyOf(inventory);
            resultUris = Set.copyOf(resultUris);
            dataUris = Set.copyOf(dataUris);
        }
        Map<String, Receipt> receipts() { return retainedReceipts(inventory); }
    }

    static CompactionInput compactionInput(Connection c, IcebergCompactionAdmission.PublicationInput input,
            JdbcIcebergRetainedSnapshots.AcceptedParent selected, CompactionMaintenance.SettlementSource settlements,
            boolean requireVerifiedMetadata) throws SQLException {
        var reference = input.original().admission();
        var parentHeader = reference.parent();
        var plan = reference.plan();
        var accepted = selected.accepted();
        var parents = new Inventory(parentHeader.plan());
        loadRetained(c, parentHeader.plan(), accepted, parents);
        var parent = new IcebergCatalogPublication.Retained(parentHeader.plan(), parentHeader.metadataUri(),
                parentHeader.snapshot(), parentHeader.sequence(), parentHeader.digest(), parents.receipts());
        reference.materialize(parent);
        var inventory = new Inventory(plan);
        parents.rows.values().forEach(inventory::add);
        var results = new HashSet<String>();
        var outputs = new HashSet<String>();
        var scope = plan.scope();
        String seal = JdbcCompactionSettlement.requireComplete(c, input.plan(), settlements,
                Optional.of(new JdbcCompactionSettlement.Physical(scope,
                        id -> IcebergCompactionAdmission.stageResultUri(scope.tableRoot(), id),
                        IcebergCompactionAdmission::isDeleteAwareReference)),
                "Iceberg", "pangrova-iceberg-compaction-physical-settlement-v1", verified -> {
                    var result = verified.result();
                    results.add(result.object().uri());
                    inventory.add(new Member(result.reservation(), verified.fingerprint(),
                            result.object().toMembershipReceipt(scope)));
                    for (var slot : verified.data()) {
                        outputs.add(slot.object().uri());
                        inventory.add(new Member(slot.reservation(), verified.fingerprint(),
                                slot.object().toMembershipReceipt(scope)));
                    }
                });
        loadOriginal(c, plan, inventory, requireVerifiedMetadata);
        return new CompactionInput(parent, seal, inventory.rows, results, outputs);
    }

    /** An explicit empty original CDC range is retired on the same owner transaction without moving the SDK pointer. */
    static void commitEmptyCdc(Connection c, WriteCommitEntry intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan p, String baseUri) throws SQLException {
        sameCatalog(c, declaration);
        JdbcIcebergCdcWorkerReceipts.requireEmpty(c, intent, p);
        if (intent.publication() != null || accepted(c, p.fingerprint()) != null) {
            throw new IllegalStateException("Empty original CDC cannot own a physical snapshot publication");
        }
        if (intent.state() == WriteCommitState.COMMITTED) return;
        if (intent.state() != WriteCommitState.PENDING) {
            throw new IllegalStateException("Original empty CDC requires its pending journal");
        }
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(p.tenant(),
                new org.pangrova.connector.api.metadata.table.SchemaTableName(p.schema(), p.table()));
        var selected = JdbcIcebergRetainedSnapshots.selectReference(c, p.deployment(), key).orElseThrow();
        var original = selected.parent();
        if (!original.metadataUri().equals(baseUri) || original.snapshot() != p.baseSnapshot()
                || !original.plan().tableUuid().equals(p.tableUuid()) || !original.plan().scope().equals(p.scope())) {
            throw new IllegalStateException("Empty original CDC differs from the current accepted parent");
        }
        requirePointer(c, p, baseUri);
        JdbcWriteCommitJournal.commitOriginalCdcNoChange(c, intent);
    }

    /** Complete an explicit empty ordinary APPEND without transferring or publishing any provider object. */
    static void commitEmptyAppend(Connection c, WriteCommitEntry intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan p, String baseUri) throws SQLException {
        sameCatalog(c, declaration);
        JdbcIcebergWorkerReceipts.requireEmptyAppend(c, intent, p);
        if (intent.publication() != null || accepted(c, p.fingerprint()) != null) {
            throw new IllegalStateException("Zero-row original APPEND cannot have a snapshot publication");
        }
        if (intent.state() == WriteCommitState.COMMITTED) return;
        // The original input acquisition validates the committed CREATE seed or accepted positive parent,
        // exact catalog pointer, original elected V156 receipts and journal state.
        originalWrite(c, intent, declaration, p, baseUri);
        JdbcWriteCommitJournal.commitOriginalAppendNoChange(c, intent);
    }

    /** Original input acquisition before any candidate SDK write; no sealing or visible catalog mutation. */
    static WriteInput originalWrite(Connection c, WriteCommitEntry intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan p, String baseUri) throws SQLException {
        String schema = sameCatalog(c, declaration);
        var accepted = accepted(c, p.fingerprint());
        if (accepted != null) {
            if (!accepted.baseUri().equals(baseUri) || intent.state() != WriteCommitState.COMMITTED
                    || !accepted.writeOutcome().equals(intent.publication())) {
                throw new IllegalStateException("Iceberg replay differs from the exact accepted publication");
            }
            return new WriteInput(schema, null, null, Map.of(), accepted);
        }
        if (intent.state() != WriteCommitState.PENDING || intent.publication() != null
                || intent.copyFile() != null) {
            throw new IllegalStateException("Iceberg exact publication requires its original pending write");
        }

        if (intent.cdcSource() == null) {
            IcebergPublicationOperation.require(intent.writeMode(), p.baseSnapshot());
            JdbcIcebergWorkerReceipts.requireVerified(c, intent, p);
        } else {
            JdbcIcebergCdcWorkerReceipts.requireVerified(c, intent, p);
        }
        var inventory = new Inventory(p);
        loadOriginal(c, p, inventory);
        String parent = null;
        if (p.baseSnapshot() == -1) {
            // The empty initial metadata itself must carry its original durable ACK.
            // A legacy catalog pointer or a current HEAD is not bootstrap authority.
            if (!inventory.rows.containsKey(baseUri)) {
                inventory.add(JdbcIcebergInitialSeedReads.inherited(c, p, baseUri));
            }
        } else {
            parent = retainedParent(c, p, baseUri, inventory);
        }
        var base = inventory.rows.get(baseUri);
        if (base == null) throw new IllegalStateException("Original Iceberg metadata is not retained");
        requirePointer(c, p, baseUri);
        return new WriteInput(schema, parent, base, inventory.rows, null);
    }

    static Prepared prepare(Connection c, WriteCommitEntry intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan p, IcebergCatalogPublication.Request request) throws SQLException {
        var input = originalWrite(c, intent, declaration, p, request.baseMetadataUri());
        if (input.accepted() != null) {
            if (!input.accepted().uri().equals(request.metadataUri())) {
                throw new IllegalStateException("Iceberg replay differs from the exact accepted publication");
            }
            return new Prepared(input.schema(), null, null, null, Map.of(), input.accepted().writeOutcome());
        }
        var next = input.inventory().get(request.metadataUri());
        if (next == null || !Sha256Digests.equalSha256(next.fingerprint(), p.fingerprint())) {
            throw new IllegalStateException("Candidate metadata has no original verified slot");
        }
        seal(c, p);
        return new Prepared(input.schema(), input.parent(), input.base(), next, input.inventory(), null);
    }

    private static void loadOriginal(Connection c, CatalogWriteObjectReservation.Plan p, Inventory inventory)
            throws SQLException {
        loadOriginal(c, p, inventory, true);
    }

    private static void loadOriginal(Connection c, CatalogWriteObjectReservation.Plan p, Inventory inventory,
            boolean requireVerified) throws SQLException {
        UUID after = null;
        while (true) {
            var page = JdbcWriteReservedObjectRows.recoverPage(c, p, after, PAGE);
            if (page.isEmpty()) return;
            for (var record : page) {
                if (record.state() != CatalogWriteObjectState.VERIFIED) {
                    if (requireVerified) {
                        throw new IllegalStateException("Original physical slots have not all drained and verified");
                    }
                    continue;
                }
                var slot = record.slot();
                inventory.add(new Member(slot.id(), p.fingerprint(),
                        slot.verified(record.original().orElseThrow(), slot.sha256())));
            }
            after = page.get(page.size() - 1).slot().id();
        }
    }

    private static String retainedParent(Connection c, CatalogWriteObjectReservation.Plan p, String baseUri,
            Inventory inventory) throws SQLException {
        String fingerprint;
        try (var read = c.prepareStatement("""
                SELECT a.fingerprint FROM iceberg_catalog_publications a
                JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot
                WHERE s.control_table_id=? AND s.uri=? AND a.snapshot_id=?
                """)) {
            read.setObject(1, p.controlTableId());
            read.setString(2, baseUri);
            read.setLong(3, p.baseSnapshot());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("No exact accepted Iceberg parent");
                fingerprint = row.getString(1);
                if (row.next()) throw new IllegalStateException("Ambiguous accepted Iceberg parent");
            }
        }
        var accepted = Objects.requireNonNull(accepted(c, fingerprint));
        loadRetained(c, p, accepted, inventory);
        return fingerprint;
    }

    static void loadRetained(Connection c, CatalogWriteObjectReservation.Plan p, Accepted accepted,
            Inventory inventory) throws SQLException {
        CatalogObjectMembership seal;
        // A forward-only JDBC cursor keeps the result page bounded. SQL's bytea order is the
        // canonical unsigned UTF-8 URI order, independent of the database's text collation.
        try (var read = c.prepareStatement("""
                SELECT s.*, CASE WHEN s.format_table_uuid IS NOT NULL THEN s.format_table_uuid
                     ELSE iceberg_accepted_compaction_data_uuid(s.reservation) END AS retained_format_table_uuid
                FROM iceberg_catalog_publication_members m
                JOIN write_commit_reserved_objects s ON s.reservation=m.reservation
                WHERE m.fingerprint=? ORDER BY convert_to(s.uri,'UTF8') LIMIT ?
                """, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            read.setString(1, accepted.fingerprint());
            read.setInt(2, MAX_OBJECTS + 1);
            read.setFetchSize(PAGE);
            try (var rows = read.executeQuery()) {
                seal = CatalogObjectMembership.retained(p.scope(), new RetainedMemberCursor(rows, p, inventory));
            } catch (RetainedReadFailure failure) {
                var original = (SQLException) failure.getCause();
                for (var suppressed : failure.getSuppressed()) {
                    if (suppressed != original) original.addSuppressed(suppressed);
                }
                throw original;
            }
        }
        if (seal.objectCount(p.scope()) != accepted.count()
                || !Sha256Digests.equalSha256(seal.digest(p.scope()), accepted.membershipDigest())
                || !inventory.rows.containsKey(accepted.uri())) {
            throw new IllegalStateException("Retained Iceberg parent membership differs");
        }
    }

    /** Point projection of an already-authorized original publication; never a new membership or grant. */
    static Map<String, Receipt> projectRetained(Connection c, CatalogWriteObjectReservation.Plan p,
            Accepted accepted, List<CatalogObjectMembership.Required> exact) throws SQLException {
        if (c.getAutoCommit() || exact.isEmpty() || exact.size() > MAX_OBJECTS
                || !p.fingerprint().equals(accepted.fingerprint()) || exact.size() > accepted.count()) {
            throw new IllegalArgumentException("Invalid retained Iceberg point projection");
        }
        var selected = exact.stream().sorted(java.util.Comparator.comparing(CatalogObjectMembership.Required::uri,
                Utf8Order::compareUnsigned)).toList();
        var paths = selected.stream().map(CatalogObjectMembership.Required::uri).toArray(String[]::new);
        var inventory = new Inventory(p);
        var pathArray = c.createArrayOf("text", paths);
        try (var read = c.prepareStatement("""
                SELECT s.*, CASE WHEN s.format_table_uuid IS NOT NULL THEN s.format_table_uuid
                     ELSE iceberg_accepted_compaction_data_uuid(s.reservation) END AS retained_format_table_uuid
                FROM unnest(?::text[]) wanted(uri)
                JOIN write_commit_reserved_objects s ON s.provider=? AND md5(s.uri)=md5(wanted.uri)
                  AND s.uri=wanted.uri
                JOIN iceberg_catalog_publication_members m ON m.reservation=s.reservation AND m.fingerprint=?
                ORDER BY convert_to(s.uri,'UTF8')
                """)) {
            read.setArray(1, pathArray);
            read.setString(2, p.provider().name());
            read.setString(3, accepted.fingerprint());
            try (var rows = read.executeQuery()) {
                while (rows.next()) inventory.add(retainedMember(rows, p));
            }
        } finally {
            pathArray.free();
        }
        var receipts = inventory.receipts();
        var ordered = selected.stream().map(item -> {
            var receipt = receipts.get(item.uri());
            if (receipt == null) throw new IllegalStateException("Missing original Iceberg projected member");
            return receipt;
        }).toList();
        CatalogObjectMembership.verify(p.scope(), selected.iterator(), ordered.iterator());
        return receipts;
    }

    /** Original active SDK pointer must be held on the same transaction; concurrent readers share the lock. */
    static void requireProjectedParentPointer(Connection c, CatalogWriteObjectReservation.Plan p, String metadataUri)
            throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT metadata_location FROM iceberg_tables
                WHERE catalog_name=? AND table_namespace=? AND table_name=?
                AND (iceberg_type='TABLE' OR iceberg_type IS NULL) FOR SHARE
                """)) {
            address(read, p, 1);
            try (var row = read.executeQuery()) {
                if (!row.next() || !metadataUri.equals(row.getString(1)) || row.next()) {
                    throw new IllegalStateException("Original accepted Iceberg parent pointer differs");
                }
            }
        }
    }

    private static final class RetainedMemberCursor implements Iterator<Receipt> {
        private final ResultSet rows;
        private final CatalogWriteObjectReservation.Plan plan;
        private final Inventory inventory;
        private boolean loaded;
        private boolean available;

        RetainedMemberCursor(ResultSet rows, CatalogWriteObjectReservation.Plan plan, Inventory inventory) {
            this.rows = rows;
            this.plan = plan;
            this.inventory = inventory;
        }

        @Override
        public boolean hasNext() {
            if (!loaded) {
                try {
                    available = rows.next();
                    loaded = true;
                } catch (SQLException failure) {
                    throw new RetainedReadFailure(failure);
                }
            }
            return available;
        }

        @Override
        public Receipt next() {
            if (!hasNext()) throw new NoSuchElementException();
            try {
                var member = retainedMember(rows, plan);
                inventory.add(member);
                loaded = false;
                return member.receipt();
            } catch (SQLException failure) {
                throw new RetainedReadFailure(failure);
            }
        }
    }

    private static Member retainedMember(ResultSet row, CatalogWriteObjectReservation.Plan p) throws SQLException {
        if (!"VERIFIED".equals(row.getString("state"))
                || !p.controlTableId().equals(row.getObject("control_table_id", UUID.class))
                || !p.tableUuid().equals(row.getObject("retained_format_table_uuid", UUID.class))
                || !p.deployment().catalog().equals(row.getString("catalog_name"))
                || !p.deployment().incarnation().equals(row.getString("catalog_incarnation"))
                || p.deployment().revision() != row.getLong("catalog_revision")
                || !p.schema().equals(row.getString("schema_name")) || !p.table().equals(row.getString("table_name"))
                || !p.provider().name().equals(row.getString("provider"))
                || !Sha256Digests.equalSha256(p.scope().namespaceId(), row.getString("storage_scope"))
                || !p.scope().tableRoot().equals(row.getString("table_root"))) {
            throw new IllegalStateException("Iceberg parent object belongs to another physical table");
        }
        return new Member(row.getObject("reservation", UUID.class), row.getString("fingerprint"),
                new Receipt(row.getString("storage_scope"), row.getString("uri"),
                        row.getString("object_version"), row.getLong("bytes"), hex(row.getBytes("sha256"))));
    }

    static final class Inventory {
        private final Map<String, Member> rows = new HashMap<>();
        private long bytes;
        private final CatalogWriteObjectReservation.Plan plan;

        Inventory(CatalogWriteObjectReservation.Plan plan) { this.plan = plan; }

        Map<String, Receipt> receipts() { return retainedReceipts(rows); }

        void add(Member m) {
            var r = m.receipt();
            int size = r.uri().getBytes(StandardCharsets.UTF_8).length
                    + r.version().getBytes(StandardCharsets.UTF_8).length + 128;
            if (rows.size() >= MAX_OBJECTS || size > MAX_IDENTITY_BYTES - bytes
                    || rows.putIfAbsent(r.uri(), m) != null) {
                throw new IllegalStateException("Iceberg publication inventory exceeded bounds or repeated an object");
            }
            // All provider route attributes are rechecked before this row enters the inventory.
            CatalogObjectMembership.retained(plan.scope(), List.of(r).iterator());
            bytes += size;
        }
    }

    static NativeWriteFinalization publish(Connection c, WriteCommitEntry intent,
            CatalogWriteObjectReservation.Plan p, Prepared prepared, IcebergCatalogPublication.Evidence evidence)
            throws SQLException {
        if (prepared.replay() != null) return prepared.replay();
        var selected = new ArrayList<Member>(evidence.selected().size());
        for (var required : evidence.selected()) {
            var member = prepared.inventory().get(required.uri());
            if (member == null) throw new IllegalStateException("Selected Iceberg member has no durable slot");
            selected.add(member);
        }
        var seal = CatalogObjectMembership.verify(p.scope(), evidence.selected().iterator(),
                selected.stream().map(Member::receipt).iterator());
        if (!selected.contains(prepared.next())
                || !Sha256Digests.equalSha256(seal.digest(p.scope()), evidence.membershipDigest())) {
            throw new IllegalStateException("Iceberg SDK closure differs from durable verified slots");
        }
        var outcome = new NativeWriteFinalization(NativeWriteCommitOutcome.COMMITTED,
                evidence.snapshotId(), HexFormat.of().parseHex(evidence.membershipDigest()));
        insertAccepted(c, p, prepared, evidence, selected);
        compareAndSet(c, p, prepared);
        JdbcWriteCommitJournal.commitPublication(c, intent, outcome);
        return outcome;
    }

    /** The original run owns the final metadata and its original independently settled data members. */
    static IcebergCompactionTerminalEvidence publishCompaction(Connection c,
            IcebergCompactionAdmission.PublicationInput original, CompactionInput input, String schema,
            IcebergCompactionAdmission.FinalCandidate verified) throws SQLException {
        var p = original.original().admission().plan();
        var evidence = verified.evidence();
        var request = verified.request();
        var terminal = verified.terminal();
        if (!request.baseMetadataUri().equals(input.parent().metadataUri())
                || !input.settlementSha256().equals(verified.settlementSha256())
                || !IcebergCompactionTerminalEvidence.fromCandidate(
                        original.original().admission().materialize(input.parent()), evidence, terminal.versionAfter())
                        .equals(terminal)) {
            throw new IllegalStateException("Iceberg final publication differs from its original admitted proof");
        }
        var base = input.inventory().get(request.baseMetadataUri());
        var next = input.inventory().get(request.metadataUri());
        if (base == null || next == null || !p.fingerprint().equals(next.fingerprint())) {
            throw new IllegalStateException("Iceberg final SDK metadata has no exact original verified slot");
        }
        var selected = new ArrayList<Member>(evidence.selected().size());
        var paths = new HashSet<String>();
        for (var required : evidence.selected()) {
            var member = input.inventory().get(required.uri());
            if (member == null || input.resultUris().contains(required.uri()) || !paths.add(required.uri())) {
                throw new IllegalStateException("Iceberg closure differs from its exact original verified SDK slots");
            }
            selected.add(member);
        }
        var seal = CatalogObjectMembership.verify(p.scope(), evidence.selected().iterator(),
                selected.stream().map(Member::receipt).iterator());
        if (!selected.contains(next) || !paths.containsAll(input.dataUris())
                || !Sha256Digests.equalSha256(seal.digest(p.scope()), evidence.membershipDigest())) {
            throw new IllegalStateException("Iceberg final closure differs from its complete verified settlement");
        }
        var prepared = new Prepared(schema, input.parent().plan().fingerprint(), base, next, input.inventory(), null);
        insertAccepted(c, p, prepared, evidence, selected);
        compareAndSet(c, p, prepared);
        var details = new HashMap<>(terminal.terminalDetails());
        details.put("iceberg_compaction_physical_settlement_sha256", verified.settlementSha256());
        try (var update = c.prepareStatement("""
                UPDATE table_control_maintenance_run SET state='SUCCEEDED',version_after=?,
                    finished_at=clock_timestamp(),details=details||CAST(? AS jsonb)
                WHERE run_id=? AND state='RUNNING' AND version_before=?
                """)) {
            update.setString(1, terminal.versionAfter());
            update.setString(2, CanonicalJsonMapper.writeValueAsStringUnchecked(details));
            update.setObject(3, original.plan().run().runId());
            update.setString(4, original.plan().run().versionBefore());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Original Iceberg run was not finalized");
        }
        // Original V246 deferred transaction guard independently confirms exact pointer, members and run.
        return terminal;
    }

    /** Historical observation only: the persisted original complete physical settlement must match exactly. */
    static IcebergCompactionTerminalEvidence replayCompaction(Connection c,
            IcebergCompactionAdmission.PublicationInput input, CompactionMaintenance.SettlementSource settlements,
            IcebergCatalogPublication.Request request) throws SQLException {
        var plan = input.original().admission().plan();
        var accepted = accepted(c, plan.fingerprint());
        if (accepted == null) return null;
        if (accepted.ownerKind() != IcebergPublicationOwnerKind.COMPACTION
                || !request.equals(new IcebergCatalogPublication.Request(accepted.baseUri(), accepted.uri()))) {
            throw new IllegalStateException("Iceberg compaction replay differs from its exact accepted publication");
        }
        var source = input.request();
        var scope = plan.scope();
        String seal = JdbcCompactionSettlement.requireComplete(c, input.plan(), settlements,
                Optional.of(new JdbcCompactionSettlement.Physical(scope,
                        id -> IcebergCompactionAdmission.stageResultUri(scope.tableRoot(), id),
                        IcebergCompactionAdmission::isDeleteAwareReference)),
                "Iceberg", "pangrova-iceberg-compaction-physical-settlement-v1");
        try (var query = c.prepareStatement("""
                SELECT version_after FROM table_control_maintenance_run
                WHERE run_id=? AND state='SUCCEEDED' AND version_before=?
                    AND details->>'compaction_catalog_sha256'=? AND details->>'compaction_table_sha256'=?
                    AND details->>'compaction_security_sha256'=? AND details->>'compaction_deadline_ms'=?
                    AND details->>'iceberg_compaction_physical_settlement_sha256'=?
                """)) {
            query.setObject(1, input.plan().run().runId());
            query.setString(2, input.plan().run().versionBefore());
            query.setString(3, source.catalogSha256());
            query.setString(4, source.tableSha256());
            query.setString(5, source.securitySha256());
            query.setString(6, Long.toString(source.deadlineEpochMs()));
            query.setString(7, seal);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Iceberg original accepted terminal differs");
                return new IcebergCompactionTerminalEvidence(input.plan().run().runId(), plan.fingerprint(),
                        input.original().admission().parent().plan().fingerprint(), accepted.snapshot(),
                        accepted.sequence(), accepted.membershipDigest(), row.getString(1));
            }
        }
    }

    private static void insertAccepted(Connection c, CatalogWriteObjectReservation.Plan p, Prepared prepared,
            IcebergCatalogPublication.Evidence evidence, List<Member> selected) throws SQLException {
        try (var insert = c.prepareStatement("""
                INSERT INTO iceberg_catalog_publications
                (fingerprint,catalog_schema,parent_fingerprint,base_slot,metadata_slot,snapshot_id,sequence_number,
                 membership_sha256,member_count) VALUES(?,?,?,?,?,?,?,?,?)
                """)) {
            insert.setString(1, p.fingerprint());
            insert.setString(2, prepared.schema());
            insert.setString(3, prepared.parent());
            insert.setObject(4, prepared.base().reservation());
            insert.setObject(5, prepared.next().reservation());
            insert.setLong(6, evidence.snapshotId());
            insert.setLong(7, evidence.sequence());
            insert.setBytes(8, HexFormat.of().parseHex(evidence.membershipDigest()));
            insert.setLong(9, selected.size());
            if (insert.executeUpdate() != 1) throw new IllegalStateException("Iceberg accepted closure not retained");
        }
        try (var insert = c.prepareStatement(
                "INSERT INTO iceberg_catalog_publication_members(fingerprint,reservation) VALUES(?,?)")) {
            int pending = 0;
            for (var member : selected) {
                insert.setString(1, p.fingerprint());
                insert.setObject(2, member.reservation());
                insert.addBatch();
                if (++pending == PAGE) {
                    insert.executeBatch();
                    pending = 0;
                }
            }
            if (pending != 0) insert.executeBatch();
        }
    }

    static Accepted accepted(Connection c, String fingerprint) throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT a.*,b.uri AS base_uri,n.uri,o.write_fingerprint IS NOT NULL AS ordinary_write,
                  CASE WHEN o.write_fingerprint IS NOT NULL THEN
                    (r.state='COMMITTED' AND r.published_version=a.snapshot_id
                     AND r.manifest_sha256=a.membership_sha256)
                  ELSE iceberg_compaction_terminal_matches(a,mr) END AS committed
                FROM iceberg_catalog_publications a
                JOIN write_commit_reserved_objects b ON b.reservation=a.base_slot
                JOIN write_commit_reserved_objects n ON n.reservation=a.metadata_slot
                JOIN iceberg_object_owners o ON o.fingerprint=a.fingerprint
                LEFT JOIN write_commit_receipts r ON r.commit_fingerprint=o.write_fingerprint
                LEFT JOIN iceberg_compaction_admissions m ON m.fingerprint=o.compaction_fingerprint
                LEFT JOIN table_control_maintenance_run mr ON mr.run_id=m.run_id
                WHERE a.fingerprint=?
                """)) {
            read.setString(1, fingerprint);
            try (var row = read.executeQuery()) {
                if (!row.next()) return null;
                if (!row.getBoolean("committed")) {
                    throw new IllegalStateException("Iceberg accepted pointer and original terminal receipt disagree");
                }
                return new Accepted(fingerprint, row.getString("base_uri"), row.getString("uri"),
                        row.getObject("metadata_slot", UUID.class), row.getLong("snapshot_id"),
                        row.getLong("sequence_number"), row.getLong("member_count"),
                        hex(row.getBytes("membership_sha256")),
                        row.getBoolean("ordinary_write") ? IcebergPublicationOwnerKind.WRITE
                                : IcebergPublicationOwnerKind.COMPACTION);
            }
        }
    }

    private static void seal(Connection c, CatalogWriteObjectReservation.Plan p) throws SQLException {
        try (var update = c.prepareStatement("""
                UPDATE write_commit_journal SET publication_started=true WHERE query_id=? AND commit_fingerprint=?
                AND state='PENDING' AND published_version IS NULL AND manifest_sha256 IS NULL
                """)) {
            update.setString(1, p.executionId());
            update.setString(2, p.fingerprint());
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Iceberg physical admission was not sealed");
            }
        }
    }

    /** SDK V1 same-database catalog only; arbitrary external JDBC or search-path overrides are not atomic. */
    static String sameCatalog(Connection c, SourceCatalogDeclaration declaration) throws SQLException {
        var properties = declaration.properties();
        String declared = properties.get("uri");
        String live = c.getMetaData().getURL();
        String schema = c.getSchema();
        if (declared == null || !declared.matches("jdbc:postgresql://[a-zA-Z0-9.-]+:[0-9]+/[a-zA-Z0-9_-]+")
                || schema == null || !schema.matches("[a-z_][a-z0-9_]{0,62}")
                // PGSimpleDataSource reports many driver defaults in its URL. The literal single-host
                // database address must match; the actual connected schema is independently checked.
                || !declared.equals(live.split("\\?", 2)[0])
                || !declared.substring(declared.lastIndexOf('/') + 1).equals(c.getCatalog())
                || !schema.equals(properties.get("jdbc.currentSchema"))
                || !"V1".equals(properties.get("jdbc.schema-version"))
                || properties.keySet().stream().anyMatch(k -> k.startsWith("jdbc.") && !JDBC_PROPERTIES.contains(k))) {
            throw new IllegalArgumentException("Iceberg exact publication requires a qualified same-PG SDK V1 route");
        }
        // Match the exact permanent SDK relation in the configured schema before any unqualified SDK SQL.
        // A shadow relation or catalog view must not stand in for the SDK's actual pointer table.
        try (var read = c.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_class
                WHERE oid=pg_catalog.to_regclass('iceberg_tables')
                  AND oid=pg_catalog.to_regclass(pg_catalog.format('%I.iceberg_tables',CAST(? AS text)))
                  AND relkind='r' AND relpersistence='p')
                """)) {
            read.setString(1, schema);
            try (var row = read.executeQuery()) {
                if (!row.next() || !row.getBoolean(1)) {
                    throw new IllegalArgumentException("Iceberg SDK pointer relation is outside its configured schema");
                }
            }
        }
        return schema;
    }

    private static void requirePointer(Connection c, CatalogWriteObjectReservation.Plan p, String baseUri)
            throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT metadata_location FROM iceberg_tables
                WHERE catalog_name=? AND table_namespace=? AND table_name=?
                AND (iceberg_type='TABLE' OR iceberg_type IS NULL) FOR UPDATE
                """)) {
            address(read, p, 1);
            try (var row = read.executeQuery()) {
                if (!row.next() || !baseUri.equals(row.getString(1)) || row.next()) {
                    throw new IllegalStateException("Stale Iceberg SDK catalog pointer");
                }
            }
        }
    }

    private static void compareAndSet(Connection c, CatalogWriteObjectReservation.Plan p, Prepared prepared)
            throws SQLException {
        // Matches the pinned SDK JdbcUtil V1_DO_COMMIT_TABLE_SQL without a separate autocommit connection.
        try (var update = c.prepareStatement("""
                UPDATE iceberg_tables SET metadata_location=?,previous_metadata_location=?
                WHERE catalog_name=? AND table_namespace=? AND table_name=? AND metadata_location=?
                AND (iceberg_type='TABLE' OR iceberg_type IS NULL)
                """)) {
            update.setString(1, prepared.next().receipt().uri());
            update.setString(2, prepared.base().receipt().uri());
            address(update, p, 3);
            update.setString(6, prepared.base().receipt().uri());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Stale Iceberg SDK catalog pointer");
        }
    }

    private static void address(java.sql.PreparedStatement statement, CatalogWriteObjectReservation.Plan p, int i)
            throws SQLException {
        statement.setString(i, p.deployment().catalog());
        statement.setString(i + 1, p.schema());
        statement.setString(i + 2, p.table());
    }

    private static String hex(byte[] value) { return HexFormat.of().formatHex(value); }
}
