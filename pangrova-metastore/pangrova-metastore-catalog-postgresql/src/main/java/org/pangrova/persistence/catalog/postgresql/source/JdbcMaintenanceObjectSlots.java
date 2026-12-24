package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceIndexedFinalObjects;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Recorded;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Slot;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Format-neutral existing physical receipt rows, opened only by the original catalog host. */
final class JdbcMaintenanceObjectSlots implements LanceIndexedFinalObjects {
    private final Owner owner;

    private record Owner(String fingerprint, UUID runId, SourceTableKey key, SourceCatalogDeployment deployment,
            UUID controlTable, UUID workerIssuance, String publication, int fileLimit, long byteLimit,
            Set<String> exactUris, long fileBytes, long indexedByteBudget) {
        static Owner stage(CompactionStageRequest request) {
            var plan = request.attempt().plan();
            return new Owner(request.attemptSha256(), plan.run().runId(), request.key(), request.deployment(),
                    plan.run().tableId(), request.attempt().attemptId(), null, plan.budget().maxOutputFilesPerGroup(),
                    plan.budget().maxOutputBytesPerGroup(), Set.of(), Long.MAX_VALUE, 0);
        }

        static Owner publication(LanceCompactionAuthority.Admission admission,
                SourcePublicationReservation reservation) {
            var plan = admission.plan();
            var base = reservation.base();
            long bound = LanceCompactionAuthority.MAX_FINAL_METADATA_BYTES;
            return new Owner(reservation.fingerprint(), plan.run().runId(), base.key(),
                    admission.source().reference().deployment(), plan.run().tableId(), null, reservation.fingerprint(),
                    2, Math.min(Math.multiplyExact(2, bound), plan.budget().maxWorkingSetBytesPerGroup()),
                    Set.of(base.datasetUri() + "/" + reservation.manifestRelativePath(),
                            base.datasetUri() + "/" + LanceCompactionAuthority.transactionRelativePath(reservation)),
                    bound, plan.budget().maxWorkingSetBytesPerGroup());
        }
    }

    private final CatalogObjectMembership.Scope scope;
    private final StorageType provider;
    private final Transactions transactions;

    interface Transactions {
        <T> T run(Operation<T> operation);
    }

    @FunctionalInterface
    interface Operation<T> {
        T run(Connection connection) throws SQLException;
    }

    JdbcMaintenanceObjectSlots(CompactionStageRequest request, CatalogObjectMembership.Scope scope,
            Transactions transactions) {
        this(Owner.stage(request), request.attempt().plan().table().location(), scope, transactions);
    }

    JdbcMaintenanceObjectSlots(LanceCompactionAuthority.Admission admission, SourcePublicationReservation reservation,
            CatalogObjectMembership.Scope scope, Transactions transactions) {
        this(Owner.publication(admission, reservation), admission.plan().table().location(), scope, transactions);
    }

    private JdbcMaintenanceObjectSlots(Owner owner, String root, CatalogObjectMembership.Scope scope,
            Transactions transactions) {
        this.owner = Objects.requireNonNull(owner);
        this.scope = Objects.requireNonNull(scope);
        this.transactions = Objects.requireNonNull(transactions);
        provider = StorageType.valueOf(URI.create(scope.tableRoot()).getScheme().toUpperCase(Locale.ROOT));
        if (!scope.tableRoot().equals(root) || !Sha256Digests.isSha256Hex(scope.namespaceId())) {
            throw new IllegalArgumentException("Maintenance object slots require the original exact scope");
        }
    }

    static void requireOriginalIssuance(Connection c, CompactionStageRequest request) throws SQLException {
        try (var check = c.prepareStatement("SELECT require_live_maintenance_object_stage(?,?)")) {
            check.setObject(1, request.attempt().attemptId());
            check.setString(2, request.attemptSha256());
            check.execute();
        }
        try (var check = c.prepareStatement("""
                SELECT canonical_request FROM compaction_group_worker_issuances
                WHERE issuance_event_id=? AND run_id=? AND page_ordinal=? AND group_ordinal=?
                  AND extract(epoch FROM clock_timestamp())*1000<?
                """)) {
            check.setObject(1, request.attempt().attemptId());
            check.setObject(2, request.attempt().plan().run().runId());
            check.setLong(3, request.pageOrdinal());
            check.setLong(4, request.attempt().group().ordinal());
            check.setLong(5, request.deadlineEpochMs());
            try (var rows = check.executeQuery()) {
                if (!rows.next() || !request.matchesCanonicalBytes(rows.getBytes(1))) {
                    throw new IllegalStateException("Maintenance object slots differ from the original issued request");
                }
            }
        }
    }

    @Override
    public void requireActive() {
        transactions.run(c -> null);
    }

    @Override
    public List<Recorded> reserveAll(List<Output> outputs) {
        return reserve(requireInventory(outputs), null);
    }

    /** Only an exact original indexed producer may reserve its frozen metadata and index outputs together. */
    @Override
    public List<Recorded> reserveIndexedAll(LanceCompactionIndexCandidate.CompleteInventory proposal) {
        var index = proposal.index();
        var identity = index.finalIdentity();
        if (owner.publication() == null || provider != StorageType.S3
                || !Sha256Digests.equalSha256(identity.intentSha256(), owner.fingerprint())
                || !Sha256Digests.equalSha256(identity.scopeSha256(), scope.namespaceId())
                || !identity.root().equals(scope.tableRoot())
                || !owner.exactUris().equals(Set.of(identity.manifestUri(), identity.transactionUri()))) {
            throw new IllegalArgumentException("Indexed reservation does not belong to the original maintenance owner");
        }
        long remaining = owner.indexedByteBudget();
        for (var output : proposal.outputs()) {
            target(output);
            if (output.bytes() > remaining) {
                throw new IllegalArgumentException("Indexed finalization exceeds its original working-set grant");
            }
            remaining -= output.bytes();
        }
        var roster = new LanceCompactionFinalJoin.RemappedIndex(
                index.successor(), index.original().fieldId(), index.members());
        return reserve(proposal.outputs(), CompactionStageFrames.value(roster).toString());
    }

    @Override
    public List<Recorded> reopenIndexedFinalOutputs() {
        if (owner.publication() == null || provider != StorageType.S3) {
            throw new IllegalStateException("Only its original S3 publication may reopen indexed outputs");
        }
        return transactions.run(c -> {
            try (var query = c.prepareStatement("""
                    SELECT lance_maintenance_index_roster IS NOT NULL
                    FROM iceberg_object_owners WHERE fingerprint=? FOR SHARE
                    """)) {
                query.setString(1, owner.fingerprint());
                try (var row = query.executeQuery()) {
                    if (!row.next()) return List.of();
                    if (!row.getBoolean(1)) {
                        throw new IllegalStateException("Original Lance publication has an ordinary output roster");
                    }
                }
            }
            return readAll(c);
        });
    }

    private List<Recorded> reserve(List<Output> original, String indexedRoster) {
        return transactions.run(c -> {
            enrollOwner(c, indexedRoster);
            var prior = readAll(c);
            if (!prior.isEmpty()) {
                if (!prior.stream().map(r -> r.slot().output()).toList().equals(original)) {
                    throw new IllegalStateException("Original maintenance physical inventory differs on replay");
                }
                return prior;
            }
            var slots = original.stream().map(out -> slot(UUID.randomUUID(), out)).toList();
            insertAll(c, slots);
            return readAll(c);
        });
    }

    /** The original final owner may reopen its bounded recorded roster without enrolling or reserving anything. */
    List<Recorded> reopenOriginalFinalOutputs() {
        if (owner.exactUris().isEmpty()) {
            throw new IllegalStateException("Only the original final publication may reopen its output roster");
        }
        return transactions.run(c -> {
            var original = readAll(c);
            if (!original.isEmpty()) requireInventory(original.stream().map(row -> row.slot().output()).toList());
            return original;
        });
    }

    private List<Output> requireInventory(List<Output> outputs) {
        outputs = List.copyOf(outputs);
        if (outputs.isEmpty() || outputs.size() > owner.fileLimit()) {
            throw new IllegalArgumentException("Maintenance output requires a bounded nonempty inventory");
        }
        var distinct = new HashSet<String>();
        long bytes = 0;
        for (var out : outputs) {
            target(out);
            if (!owner.exactUris().isEmpty() && (out.bytes() == 0 || out.bytes() > owner.fileBytes())) {
                throw new IllegalArgumentException("Final metadata exceeds its original bounded file grant");
            }
            if (!distinct.add(out.uri())) throw new IllegalArgumentException("Duplicate maintenance output object");
            bytes = Math.addExact(bytes, out.bytes());
        }
        if (!owner.exactUris().isEmpty() && !distinct.equals(owner.exactUris())) {
            throw new IllegalArgumentException(
                    "Final metadata inventory differs from its original manifest and transaction");
        }
        if (bytes > owner.byteLimit()) {
            throw new IllegalArgumentException("Maintenance output exceeds its original grant");
        }
        return outputs.stream().sorted(Comparator.comparing(Output::uri,
                (left, right) -> Arrays.compareUnsigned(left.getBytes(StandardCharsets.UTF_8),
                        right.getBytes(StandardCharsets.UTF_8)))).toList();
    }

    private ExactObjectRevision.Target target(Output out) {
        StorageObjectScope.object(provider.name().toLowerCase(Locale.ROOT), scope.tableRoot(), out.uri());
        return new ExactObjectRevision.Target(provider, scope.namespaceId(),
                URI.create(out.uri()).getRawPath().substring(1), out.bytes());
    }

    private Slot slot(UUID id, Output output) {
        return new Slot(id, owner.fingerprint(), output, target(output));
    }

    private void enrollOwner(Connection c, String indexedRoster) throws SQLException {
        try (var insert = c.prepareStatement("""
                INSERT INTO iceberg_object_owners(fingerprint,maintenance_issuance_event,maintenance_scope_sha256,
                    maintenance_publication_fingerprint,lance_maintenance_index_roster)
                VALUES(?,?,?,?,CAST(? AS jsonb)) ON CONFLICT(fingerprint) DO NOTHING
                """)) {
            insert.setString(1, owner.fingerprint());
            insert.setObject(2, owner.workerIssuance());
            insert.setString(3, scope.namespaceId());
            insert.setString(4, owner.publication());
            insert.setString(5, indexedRoster);
            insert.executeUpdate();
        }
        try (var query = c.prepareStatement("""
                SELECT maintenance_issuance_event,maintenance_scope_sha256,maintenance_publication_fingerprint,
                    lance_maintenance_index_roster IS NOT DISTINCT FROM CAST(? AS jsonb) AS original_roster
                FROM iceberg_object_owners WHERE fingerprint=? FOR UPDATE
                """)) {
            query.setString(1, indexedRoster);
            query.setString(2, owner.fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next() || !Objects.equals(owner.workerIssuance(), row.getObject(1, UUID.class))
                        || !scope.namespaceId().equals(row.getString(2))
                        || !Objects.equals(owner.publication(), row.getString(3))
                        || !row.getBoolean("original_roster")) {
                    throw new IllegalStateException("Original maintenance physical owner differs");
                }
            }
        }
    }

    private void insertAll(Connection c, List<Slot> slots) throws SQLException {
        var packs = slots.stream().filter(slot -> PackRegistration.reservedExtentPath(
                        slot.target().provider().name(), slot.target().objectKey()))
                .map(slot -> new PackRegistration(slot.target().provider().name(),
                        slot.target().objectKey(), null)).toList();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, packs);
        // One bounded immutable inventory: no growing JSON, no repeated per-object count scans.
        try (var insert = c.prepareStatement("""
                INSERT INTO write_commit_reserved_objects
                (reservation,fingerprint,execution_id,tenant_id,catalog_name,catalog_incarnation,catalog_revision,
                 schema_name,table_name,control_table_id,format_table_uuid,base_snapshot,provider,storage_scope,
                 table_root,uri,object_key,bytes,sha256)
                SELECT o.id,?,?,?,?,?,?,?,?,?,NULL,NULL,?,?,?,o.uri,o.key,o.bytes,decode(o.sha256,'hex')
                FROM unnest(?::uuid[],?::text[],?::text[],?::bigint[],?::text[]) AS o(id,uri,key,bytes,sha256)
                """)) {
            var d = owner.deployment();
            var key = owner.key();
            int p = 1;
            insert.setString(p++, owner.fingerprint());
            insert.setString(p++, owner.runId().toString());
            insert.setString(p++, key.tenant());
            insert.setString(p++, d.catalog());
            insert.setString(p++, d.incarnation());
            insert.setLong(p++, d.revision());
            insert.setString(p++, key.table().schema());
            insert.setString(p++, key.table().table());
            insert.setObject(p++, owner.controlTable());
            insert.setString(p++, provider.name());
            insert.setString(p++, scope.namespaceId());
            insert.setString(p++, scope.tableRoot());
            // Each allocated array is closed even when a later allocation or insert fails.
            try (var ids = new SqlArray(c.createArrayOf("uuid", slots.stream().map(Slot::id).toArray(UUID[]::new)));
                    var uris = new SqlArray(c.createArrayOf("text",
                            slots.stream().map(s -> s.output().uri()).toArray(String[]::new)));
                    var keys = new SqlArray(c.createArrayOf("text",
                            slots.stream().map(s -> s.target().objectKey()).toArray(String[]::new)));
                    var sizes = new SqlArray(c.createArrayOf("bigint",
                            slots.stream().map(s -> s.output().bytes()).toArray(Long[]::new)));
                    var hashes = new SqlArray(c.createArrayOf("text",
                            slots.stream().map(s -> s.output().sha256()).toArray(String[]::new)))) {
                insert.setArray(p++, ids.value());
                insert.setArray(p++, uris.value());
                insert.setArray(p++, keys.value());
                insert.setArray(p++, sizes.value());
                insert.setArray(p, hashes.value());
                if (insert.executeUpdate() != slots.size()) {
                    throw new IllegalStateException("Original maintenance inventory was not fully reserved");
                }
            }
        }
    }

    private record SqlArray(java.sql.Array value) implements AutoCloseable {
        @Override
        public void close() throws SQLException {
            value.free();
        }
    }

    private List<Recorded> readAll(Connection c) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT reservation,uri,object_key,bytes,sha256,state,object_version
                FROM write_commit_reserved_objects WHERE fingerprint=? ORDER BY uri COLLATE "C"
                """)) {
            query.setString(1, owner.fingerprint());
            try (var rows = query.executeQuery()) {
                var original = new ArrayList<Recorded>();
                while (rows.next()) original.add(row(rows));
                return List.copyOf(original);
            }
        }
    }

    private Recorded read(Connection c, Slot expected) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT reservation,uri,object_key,bytes,sha256,state,object_version
                FROM write_commit_reserved_objects WHERE fingerprint=? AND reservation=? FOR UPDATE
                """)) {
            query.setString(1, owner.fingerprint());
            query.setObject(2, expected.id());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original maintenance slot is absent");
                var actual = row(rows);
                if (!actual.slot().equals(expected)) {
                    throw new IllegalStateException("Original maintenance slot differs");
                }
                return actual;
            }
        }
    }

    private Recorded row(ResultSet rows) throws SQLException {
        var output = new Output(rows.getString("uri"), rows.getLong("bytes"),
                HexFormat.of().formatHex(rows.getBytes("sha256")));
        var slot = slot(rows.getObject("reservation", UUID.class), output);
        if (!slot.target().objectKey().equals(rows.getString("object_key"))) {
            throw new IllegalStateException("Original maintenance slot target differs");
        }
        var revision = Optional.ofNullable(rows.getString("object_version")).map(slot.target()::acknowledged);
        return new Recorded(slot, CatalogWriteObjectState.valueOf(rows.getString("state")), revision);
    }

    @Override
    public void start(Slot slot) {
        transactions.run(c -> {
            var recorded = read(c, slot);
            if (recorded.state() != CatalogWriteObjectState.RESERVED) {
                throw new IllegalStateException("Original maintenance object already started");
            }
            transition(c, slot, CatalogWriteObjectState.STARTED, null);
            return null;
        });
    }

    @Override
    public void acknowledge(Slot slot, ExactObjectRevision original) {
        slot.requireRevision(original);
        JdbcObjectAcknowledgement.record(written -> transactions.run(c -> {
            var recorded = read(c, slot);
            if (recorded.revision().isPresent()) {
                requireSameRevision(recorded, original);
            } else {
                if (recorded.state() != CatalogWriteObjectState.STARTED) {
                    throw new IllegalStateException("Original maintenance object never started");
                }
                transition(c, slot, CatalogWriteObjectState.ACKNOWLEDGED, original.versionId());
            }
            written.accept(original);
            return null;
        }), () -> acknowledged(slot));
    }

    @Override
    public ExactObjectRevision acknowledged(Slot slot) {
        return transactions.run(c -> read(c, slot).revision().orElseThrow());
    }

    @Override
    public CatalogObjectMembership.ExactReceipt confirm(Slot slot, ExactObjectRevision original, String digest) {
        slot.requireRevision(original);
        if (!Sha256Digests.equalSha256(slot.output().sha256(), digest)) {
            throw new IllegalArgumentException("Observed maintenance bytes differ from the reserved output");
        }
        return transactions.run(c -> {
            var recorded = read(c, slot);
            requireSameRevision(recorded, original);
            if (recorded.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
                transition(c, slot, CatalogWriteObjectState.VERIFIED, original.versionId());
            }
            var receipt = new CatalogObjectMembership.ExactReceipt(slot.output().uri(), original, digest);
            receipt.toMembershipReceipt(scope);
            return receipt;
        });
    }

    @Override
    public List<CatalogObjectMembership.ExactReceipt> verifiedOutputs() {
        return transactions.run(c -> {
            var rows = readAll(c);
            if (rows.isEmpty()) throw new IllegalStateException("Original maintenance physical inventory is absent");
            var receipts = new ArrayList<CatalogObjectMembership.ExactReceipt>(rows.size());
            for (var row : rows) {
                if (row.state() != CatalogWriteObjectState.VERIFIED) {
                    throw new IllegalStateException("Original maintenance physical inventory is not fully verified");
                }
                var receipt = new CatalogObjectMembership.ExactReceipt(row.slot().output().uri(),
                        row.revision().orElseThrow(), row.slot().output().sha256());
                receipt.toMembershipReceipt(scope);
                receipts.add(receipt);
            }
            return List.copyOf(receipts);
        });
    }

    private static void requireSameRevision(Recorded recorded, ExactObjectRevision original) {
        if (recorded.revision().filter(original::equals).isEmpty()) {
            throw new IllegalStateException("Original maintenance acknowledgement differs");
        }
    }

    private static void transition(Connection c, Slot slot, CatalogWriteObjectState state, String version)
            throws SQLException {
        try (var update = c.prepareStatement("""
                UPDATE write_commit_reserved_objects SET state=?,object_version=?
                WHERE reservation=? AND fingerprint=?
                """)) {
            update.setString(1, state.name());
            update.setString(2, version);
            update.setObject(3, slot.id());
            update.setString(4, slot.originalAttemptSha256());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Original maintenance slot disappeared");
        }
    }
}
