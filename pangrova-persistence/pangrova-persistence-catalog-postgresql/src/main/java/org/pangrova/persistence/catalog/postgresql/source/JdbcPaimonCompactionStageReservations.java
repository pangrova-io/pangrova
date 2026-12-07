package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** One existing physical Worker issuance, with V183 reservation transitions and V256 output agreement. */
final class JdbcPaimonCompactionStageReservations implements PaimonCompactionAuthority.StageReservations {
    private final JdbcPaimonCompactionAuthority authority;
    private final PaimonCompactionAuthority.Recorded recorded;
    private final TaskRequest request;
    private final CompactionStageCodec.Work work;
    private final PaimonStagedObject.Plan plan;

    JdbcPaimonCompactionStageReservations(JdbcPaimonCompactionAuthority authority,
            PaimonCompactionAuthority.Recorded recorded, TaskRequest request, CompactionStageCodec.Work work) {
        this.authority = authority;
        this.recorded = recorded;
        this.request = request;
        this.work = work;
        var source = recorded.admission().publication();
        plan = new PaimonStagedObject.Plan(source.root(), source.revision(), source.snapshot(),
                recorded.admission().fingerprint());
    }

    @Override public PaimonCompactionAuthority.Recorded recorded() { return recorded; }

    @Override public CompactionStage.Attempt attempt() { return work.attempt(); }

    private UUID event() { return attempt().attemptId(); }

    private <T> T transaction(JdbcPaimonCompactionAuthority.StageOperation<T> operation) {
        return authority.stageTransaction(recorded, request, work, operation);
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
        return transaction(c -> JdbcPaimonStagedObjects.reserve(c, plan, uri, bytes, digest, event()));
    }

    @Override public void start(PaimonStagedObject slot) {
        transaction(c -> {
            requireSlot(c, slot);
            JdbcPaimonStagedObjects.start(c, slot);
            return null;
        });
    }

    @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
        transaction(c -> {
            requireSlot(c, slot);
            JdbcPaimonStagedObjects.acknowledge(c, slot, revision);
            return null;
        });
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

    @Override public void sealOutputs(CompactionStage.Receipt receipt, List<CatalogObjectMembership.ExactReceipt> outputs) {
        var budget = attempt().plan().budget();
        if (!receipt.identity().equals(attempt().identity())
                || receipt.outputFiles() > budget.maxOutputFilesPerGroup()
                || receipt.outputBytes() > budget.maxOutputBytesPerGroup()
                || outputs.size() > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS
                || !Sha256Digests.equalSha256(receipt.outputInventorySha256(),
                        Sha256Digests.sha256Hex(receipt.receiptReference()))) {
            throw new IllegalArgumentException("Paimon SDK stage receipt differs from its admitted output");
        }
        var scope = plan.root().scope();
        long identityBytes = 0;
        for (var member : outputs) {
            identityBytes = Math.addExact(identityBytes,
                    (long) member.uri().getBytes(StandardCharsets.UTF_8).length
                            + member.revision().objectKey().getBytes(StandardCharsets.UTF_8).length
                            + member.revision().versionId().getBytes(StandardCharsets.UTF_8).length + 128);
            if (identityBytes > PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES) {
                throw new IllegalArgumentException("Paimon stage receipts exceed the admitted metadata budget");
            }
        }
        var expected = outputs.stream().map(row -> row.toMembershipReceipt(scope))
                .sorted((a, b) -> Arrays.compareUnsigned(a.uri().getBytes(StandardCharsets.UTF_8),
                        b.uri().getBytes(StandardCharsets.UTF_8))).toList();
        var membership = CatalogObjectMembership.retained(scope, expected.iterator());
        long bytes = 0;
        for (var member : expected) bytes = Math.addExact(bytes, member.bytes());
        if (bytes != receipt.outputBytes() || receipt.outputFiles() > expected.size()) {
            throw new IllegalArgumentException("Paimon SDK receipt differs from its selected physical output");
        }
        transaction(c -> {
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
            var actual = new ArrayList<CatalogObjectMembership.Receipt>();
            try (var select = c.prepareStatement("""
                    SELECT uri,object_version,bytes,sha256,state,storage_scope
                    FROM paimon_reserved_append_objects WHERE compaction_issuance_event=?
                    ORDER BY convert_to(uri,'UTF8')
                    """)) {
                select.setObject(1, event());
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        if (actual.size() >= expected.size() || !"VERIFIED".equals(rows.getString("state"))) {
                            throw new IllegalStateException("Paimon stage contains an unverified or unselected output");
                        }
                        actual.add(new CatalogObjectMembership.Receipt(rows.getString("storage_scope"),
                                rows.getString("uri"), rows.getString("object_version"), rows.getLong("bytes"),
                                HexFormat.of().formatHex(rows.getBytes("sha256"))));
                    }
                }
            }
            if (!actual.equals(expected)) {
                throw new IllegalStateException("Paimon selected outputs differ from original verified reservations");
            }
            try (var update = c.prepareStatement("""
                    UPDATE paimon_compaction_stage_executions
                    SET sealed_at=clock_timestamp(),output_inventory_sha256=?,output_membership_sha256=?,
                        receipt_reference=?,output_object_count=?,output_file_count=?,output_bytes=?
                    WHERE issuance_event=? AND fingerprint=? AND sealed_at IS NULL
                    """)) {
                update.setString(1, receipt.outputInventorySha256());
                update.setString(2, membership.digest(scope));
                update.setString(3, receipt.receiptReference());
                update.setInt(4, expected.size());
                update.setInt(5, receipt.outputFiles());
                update.setLong(6, receipt.outputBytes());
                update.setObject(7, event());
                update.setString(8, plan.fingerprint());
                if (update.executeUpdate() != 1) throw new IllegalStateException("Paimon original stage seal was lost");
            }
            return null;
        });
    }
}
