package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole;
import org.pangrova.protocol.catalog.enums.PaimonStagedObjectKind;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.catalog.PaimonStageExchange;
import org.pangrova.protocol.catalog.PaimonStageOutputCommitment;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonCompactionStageRequest;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.ResultSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** One existing physical Worker issuance, with V183 reservation transitions and V256 output agreement. */
final class JdbcPaimonCompactionStageReservations implements PaimonCompactionAuthority.StageReservations {
    private final JdbcPaimonCompactionAuthority authority;
    private final PaimonCompactionAuthority.Recorded recorded;
    private final PaimonCompactionStageRequest request;
    private final PaimonStagedObject.Plan plan;

    JdbcPaimonCompactionStageReservations(JdbcPaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, PaimonCompactionStageRequest request) {
        this.authority = authority;
        this.recorded = recorded;
        this.request = request;
        var source = recorded.admission().publication();
        plan = new PaimonStagedObject.Plan(source.root(), source.revision(), source.snapshot(),
                recorded.admission().fingerprint());
    }

    @Override public PaimonCompactionAuthority.Recorded recorded() { return recorded; }

    @Override public CompactionStage.Attempt attempt() { return request.attempt(); }

    private UUID event() { return attempt().attemptId(); }

    private <T> T transaction(JdbcPaimonCompactionAuthority.StageOperation<T> operation) {
        return authority.stageTransaction(recorded, request, operation);
    }

    @Override public void requireActive() {
        transaction(c -> null);
    }

    @Override public List<CatalogObjectMembership.Receipt> originalMembers(long start, int limit) {
        var source = recorded.admission().publication();
        if (start < 0 || start > source.memberCount() || limit < 1
                || limit > PaimonCompactionAuthority.MAX_ORIGINAL_MEMBERS_PER_PAGE) {
            throw new IllegalArgumentException("Invalid Paimon Worker source membership page");
        }
        // The exact task, its deadline, live run and original source are checked in this same transaction.
        return transaction(c -> JdbcPaimonAcceptedRequests.members(c, source, start, limit));
    }

    @Override public java.util.Optional<CatalogObjectMembership.Receipt> originalMember(String uri) {
        Objects.requireNonNull(uri);
        var publication = recorded.admission().publication();
        return transaction(c -> JdbcPaimonAcceptedRequests.memberByUri(c, publication, uri));
    }

    @Override public void beginStage() {
        transaction(c -> {
            try (var insert = c.prepareStatement("""
                    INSERT INTO paimon_compaction_stage_executions(issuance_event,fingerprint)
                    VALUES(?,?) ON CONFLICT(issuance_event) DO NOTHING
                    """)) {
                insert.setObject(1, event());
                insert.setString(2, plan.fingerprint());
                if (insert.executeUpdate() != 1) {
                    throw new IllegalStateException("Original Paimon Worker stage already started");
                }
            }
            return null;
        });
    }

    @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan expected, String uri, long bytes, String digest) {
        if (!plan.equals(expected)) throw new IllegalArgumentException("Paimon object belongs to another stage plan");
        var group = attempt().group();
        if (PaimonLookupMorCompactionReference.fromOriginalGroup(group).isPresent()) {
            throw new IllegalArgumentException("LOOKUP output cannot reserve an ordinary stage slot");
        }
        var mow = PaimonMowCompactionReference.fromOriginalGroup(group);
        if (mow.isPresent()) {
            requireMowGroup();
            if (!mow.orElseThrow().ownsDataOutput(plan, uri)) {
                throw new IllegalArgumentException("MOW data output differs from its original fixed bucket");
            }
            return transaction(c -> {
                requireStageOutputBudget(c, bytes, false);
                return JdbcPaimonStagedObjects.reserve(c, plan, uri, bytes, digest, event());
            });
        }
        return transaction(c -> JdbcPaimonStagedObjects.reserve(c, plan, uri, bytes, digest, event()));
    }

    @Override public PaimonStagedObject reserveMowIndex(PaimonStagedObject.Plan expected, String uri, long bytes,
            String digest) {
        if (!plan.equals(expected)) throw new IllegalArgumentException("MOW index has another original plan");
        requireMowGroup();
        if (!PaimonStagedObject.isMowIndexUri(plan, uri)) {
            throw new IllegalArgumentException("MOW index output differs from its original official layout");
        }
        // The original stage transaction verifies the exact registered Worker request and live lease.
        return transaction(c -> {
            requireStageOutputBudget(c, bytes, true);
            return JdbcPaimonStagedObjects.reserveMowIndex(c, plan, uri, bytes, digest, event());
        });
    }

    @Override public PaimonStagedObject reserveLookupOutput(PaimonStagedObject.Plan outputPlan, String uri, long bytes,
            String sha256, PaimonLookupOutputRole role) {
        var output = new PaimonStageExchange.LookupReserve(
                new PaimonStageExchange.Reserve(outputPlan, uri, bytes, sha256), role);
        var object = output.object();
        var group = PaimonLookupMorCompactionReference.fromOriginalGroup(attempt().group()).orElseThrow(
                () -> new IllegalArgumentException("Original task is not the separately planned LOOKUP group"));
        if (!plan.equals(object.plan()) || !group.ownsOutput(plan, object.uri(), output.role())) {
            throw new IllegalArgumentException("LOOKUP reservation differs from the original durable typed group");
        }
        return transaction(c -> {
            requireStageOutputBudget(c, object.bytes(),
                    output.role() == PaimonLookupOutputRole.DELETION_VECTOR);
            return JdbcPaimonStagedObjects.reserveLookup(c, output, event());
        });
    }

    private void requireStageOutputBudget(Connection c, long bytes, boolean index) throws SQLException {
        var budget = attempt().plan().budget();
        if (bytes <= 0 || bytes > budget.maxOutputBytesPerGroup()) {
            throw new IllegalArgumentException("Paimon output exceeds its original stage byte limit");
        }
        try (var lock = c.prepareStatement("""
                SELECT 1 FROM paimon_compaction_stage_executions
                WHERE issuance_event=? AND fingerprint=? AND sealed_at IS NULL FOR UPDATE
                """)) {
            lock.setObject(1, event());
            lock.setString(2, plan.fingerprint());
            try (var rows = lock.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original Paimon stage is absent or sealed");
            }
        }
        try (var slots = c.prepareStatement("""
                SELECT count(*) AS objects,coalesce(sum(bytes),0) AS bytes,
                    count(*) FILTER (WHERE starts_with(uri,?)) AS index_objects
                FROM paimon_reserved_append_objects WHERE compaction_issuance_event=?
                """)) {
            slots.setString(1, plan.root().scope().tableRoot() + "/index/");
            slots.setObject(2, event());
            try (var rows = slots.executeQuery()) {
                if (!rows.next() || rows.getLong("objects") >= budget.maxOutputFilesPerGroup()
                        || rows.getLong("bytes") > budget.maxOutputBytesPerGroup() - bytes
                        || index && rows.getLong("index_objects") != 0) {
                    throw new IllegalStateException("Paimon output exceeds its original physical reservation set");
                }
            }
        }
    }

    private void requireMowGroup() {
        var group = PaimonMowCompactionReference.fromOriginalGroup(attempt().group()).orElseThrow(
                () -> new IllegalArgumentException("Original task is not the separately planned MOW group"));
        if (group.snapshot() != recorded.admission().publication().snapshot()) {
            throw new IllegalArgumentException("MOW index stage differs from its original snapshot");
        }
    }

    @Override public void start(PaimonStagedObject slot) {
        transaction(c -> {
            requireSlot(c, slot);
            JdbcPaimonStagedObjects.start(c, slot);
            return null;
        });
    }

    @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
        var acknowledged = new AtomicBoolean();
        JdbcPaimonCommitAcknowledgement.confirm(() -> transaction(c -> {
            requireSlot(c, slot);
            JdbcPaimonStagedObjects.acknowledge(c, slot, revision);
            acknowledged.set(true);
            return Boolean.TRUE;
        }), () -> acknowledged.get() && revision.equals(observed(slot))
                ? Optional.of(Boolean.TRUE) : Optional.empty());
    }

    @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
        return transaction(c -> {
            requireSlot(c, slot);
            return JdbcPaimonStagedObjects.observed(c, slot);
        });
    }

    @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision revision,
            String digest) {
        return transaction(c -> {
            requireSlot(c, slot);
            return JdbcPaimonStagedObjects.verify(c, slot, revision, digest);
        });
    }

    private void requireSlot(Connection c, PaimonStagedObject slot) throws SQLException {
        if (!plan.equals(slot.plan())) throw new IllegalArgumentException("Paimon reservation has another owner plan");
        var lookup = PaimonLookupMorCompactionReference.fromOriginalGroup(attempt().group());
        var role = PaimonLookupOutputRole.fromSlot(slot.kind());
        if (lookup.isPresent() != role.isPresent()
                || (lookup.isPresent() && !lookup.orElseThrow().ownsOutput(plan, slot.uri(), role.orElseThrow()))) {
            throw new IllegalArgumentException("Paimon reservation differs from its original LOOKUP output role");
        }
        if (slot.kind() == PaimonStagedObjectKind.MOW_DELETION_VECTOR) requireMowGroup();
        try (var select = c.prepareStatement("""
                SELECT 1 FROM paimon_reserved_append_objects
                WHERE reservation=? AND compaction_issuance_event=? AND fingerprint=? FOR UPDATE
                """)) {
            select.setObject(1, slot.reservation());
            select.setObject(2, event());
            select.setString(3, plan.fingerprint());
            try (var rows = select.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Paimon reservation has another physical stage owner");
                }
            }
        }
    }

    @Override public void sealOutputs(CompactionStage.Receipt receipt, PaimonStageOutputCommitment outputs) {
        var budget = attempt().plan().budget();
        if (!receipt.identity().equals(attempt().identity())
                || receipt.outputFiles() > budget.maxOutputFilesPerGroup()
                || receipt.outputBytes() > budget.maxOutputBytesPerGroup()
                || receipt.outputBytes() != outputs.bytes() || receipt.outputFiles() > outputs.objectCount()
                || !Sha256Digests.equalSha256(receipt.outputInventorySha256(),
                        Sha256Digests.sha256Hex(receipt.receiptReference()))) {
            throw new IllegalArgumentException("Paimon SDK stage receipt differs from its admitted output");
        }
        var updated = new AtomicBoolean();
        JdbcPaimonCommitAcknowledgement.confirm(() -> transaction(c -> {
            retainOutputSeal(c, receipt, outputs);
            updated.set(true);
            return Boolean.TRUE;
        }), () -> updated.get() ? transaction(c -> observeOutputSeal(c, receipt, outputs)) : Optional.empty());
    }

    private void retainOutputSeal(Connection c, CompactionStage.Receipt receipt, PaimonStageOutputCommitment outputs)
            throws SQLException {
        var scope = plan.root().scope();
        // Serialize seal against all V183 mutations on the same physical execution.
        try (var lock = c.prepareStatement("""
                SELECT 1 FROM paimon_compaction_stage_executions
                WHERE issuance_event=? AND fingerprint=? AND sealed_at IS NULL FOR UPDATE
                """)) {
            lock.setObject(1, event());
            lock.setString(2, plan.fingerprint());
            try (var rows = lock.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Paimon original stage is absent or sealed");
            }
        }
        PaimonStageOutputCommitment actual;
        try (var select = c.prepareStatement("""
                SELECT uri,object_version,bytes,sha256,state,storage_scope
                FROM paimon_reserved_append_objects WHERE compaction_issuance_event=?
                ORDER BY convert_to(uri,'UTF8')
                """)) {
            select.setObject(1, event());
            select.setFetchSize(256);
            try (var rows = select.executeQuery()) {
                actual = PaimonStageOutputCommitment.retained(scope, new VerifiedRows(rows));
            }
        }
        if (!actual.equals(outputs)) {
            throw new IllegalStateException("Paimon selected outputs differ from original verified reservations");
        }
        try (var update = c.prepareStatement("""
                UPDATE paimon_compaction_stage_executions
                SET sealed_at=clock_timestamp(),output_inventory_sha256=?,output_membership_sha256=?,
                    receipt_reference=?,output_object_count=?,output_file_count=?,output_bytes=?
                WHERE issuance_event=? AND fingerprint=? AND sealed_at IS NULL
                """)) {
            update.setString(1, receipt.outputInventorySha256());
            update.setString(2, actual.membershipSha256());
            update.setString(3, receipt.receiptReference());
            update.setInt(4, actual.objectCount());
            update.setInt(5, receipt.outputFiles());
            update.setLong(6, receipt.outputBytes());
            update.setObject(7, event());
            update.setString(8, plan.fingerprint());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Paimon original stage seal was lost");
        }
    }

    /** The same live issuance may confirm its exact V256 seal without writing again. */
    private Optional<Boolean> observeOutputSeal(Connection c, CompactionStage.Receipt receipt,
            PaimonStageOutputCommitment outputs) throws SQLException {
        // V256 makes both this first seal and its verified reservations immutable.
        try (var select = c.prepareStatement("""
                SELECT 1 FROM paimon_compaction_stage_executions
                WHERE issuance_event=? AND fingerprint=? AND sealed_at IS NOT NULL
                    AND receipt_reference=? AND output_inventory_sha256=? AND output_membership_sha256=?
                    AND output_object_count=? AND output_file_count=? AND output_bytes=?
                """)) {
            select.setObject(1, event());
            select.setString(2, plan.fingerprint());
            select.setString(3, receipt.receiptReference());
            select.setString(4, receipt.outputInventorySha256());
            select.setString(5, outputs.membershipSha256());
            select.setInt(6, outputs.objectCount());
            select.setInt(7, receipt.outputFiles());
            select.setLong(8, outputs.bytes());
            try (var rows = select.executeQuery()) {
                return rows.next() ? Optional.of(Boolean.TRUE) : Optional.empty();
            }
        }
    }

    private static final class VerifiedRows implements Iterator<CatalogObjectMembership.Receipt> {
        private final ResultSet rows;
        private boolean loaded;
        private boolean available;

        private VerifiedRows(ResultSet rows) {
            this.rows = rows;
        }

        @Override public boolean hasNext() {
            if (!loaded) {
                try {
                    available = rows.next();
                    loaded = true;
                } catch (SQLException failure) {
                    throw new IllegalStateException("Cannot stream original Paimon stage reservations", failure);
                }
            }
            return available;
        }

        @Override public CatalogObjectMembership.Receipt next() {
            if (!hasNext()) throw new NoSuchElementException();
            loaded = false;
            try {
                if (!"VERIFIED".equals(rows.getString("state"))) {
                    throw new IllegalStateException("Paimon stage contains an unverified output");
                }
                return new CatalogObjectMembership.Receipt(rows.getString("storage_scope"),
                        rows.getString("uri"), rows.getString("object_version"), rows.getLong("bytes"),
                        HexFormat.of().formatHex(rows.getBytes("sha256")));
            } catch (SQLException failure) {
                throw new IllegalStateException("Cannot read original Paimon stage reservation", failure);
            }
        }
    }

}
