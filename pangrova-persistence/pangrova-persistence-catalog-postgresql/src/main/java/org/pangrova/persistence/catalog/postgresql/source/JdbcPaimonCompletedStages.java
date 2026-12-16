package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.enums.PaimonStagedObjectKind;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionPublicationMetrics;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonCompactionStageRequest;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Bounded retained original V256 output pages. No Worker reassignment, physical write or drain creation. */
final class JdbcPaimonCompletedStages implements PaimonCompactionAuthority.CompletedStages {
    private final JdbcPaimonCompactionAuthority authority;
    private final PaimonCompactionAuthority.Recorded recorded;
    private final PaimonStagedObject.Plan plan;
    private final UUID run;
    private final org.pangrova.protocol.catalog.PaimonHostCompactionAuthority.PublicationRecoveryGrant recovery;

    JdbcPaimonCompletedStages(JdbcPaimonCompactionAuthority authority, PaimonCompactionAuthority.Recorded recorded) {
        this(authority, recorded, null);
    }

    JdbcPaimonCompletedStages(JdbcPaimonCompactionAuthority authority, PaimonCompactionAuthority.Recorded recorded,
            org.pangrova.protocol.catalog.PaimonHostCompactionAuthority.PublicationRecoveryGrant recovery) {
        this.authority = authority;
        this.recorded = recorded;
        this.recovery = recovery;
        var owner = recorded.admission();
        var source = owner.publication();
        plan = new PaimonStagedObject.Plan(source.root(), source.revision(), source.snapshot(), owner.fingerprint());
        run = owner.run().runId();
    }

    static void requireCompleted(Connection c, PaimonCompactionAuthority.Recorded recorded) throws SQLException {
        try (var check = c.prepareStatement("""
                SELECT paimon_compaction_worker_completion(a) AND NOT EXISTS (
                    SELECT 1 FROM compaction_group_attempts g
                    LEFT JOIN paimon_compaction_stage_executions s ON s.issuance_event=g.attempt_id
                    WHERE g.run_id=a.run_id AND (s.sealed_at IS NULL OR s.fingerprint<>a.fingerprint))
                FROM paimon_compaction_admissions a WHERE a.fingerprint=? AND a.run_id=?
                """)) {
            check.setString(1, recorded.admission().fingerprint());
            check.setObject(2, recorded.admission().run().runId());
            try (var rows = check.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1)) {
                    throw new IllegalStateException(
                            "Paimon compaction requires its full original sealed and drained page chain");
                }
            }
        }
    }

    /**
     * Read the sealed physical group counts only after the exact SDK candidate has been prepared.
     * Paimon verifies the original SDK plan, every removed/produced descriptor and the complete
     * candidate manifest delta before retaining that preparation. Consequently these counts
     * describe the publication only in that original terminal transaction, not a general estimate.
     */
    static CompactionPublicationMetrics publicationMetrics(Connection c, PaimonCompactionAuthority.Recorded recorded)
            throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT count(*) AS measured_groups,
                       sum((member->>'inputFiles')::bigint) AS replaced,
                       sum(s.output_file_count) AS published,
                       (SELECT sum(group_count) FROM compaction_pages WHERE run_id=?) AS admitted_groups
                FROM compaction_pages p
                CROSS JOIN LATERAL jsonb_array_elements(p.page_content->'groups') AS members(member)
                JOIN compaction_group_attempts g ON g.run_id=p.run_id AND g.page_ordinal=p.page_ordinal
                    AND g.group_ordinal=(member->>'ordinal')::bigint
                JOIN compaction_group_worker_issuances i ON i.run_id=g.run_id AND i.page_ordinal=g.page_ordinal
                    AND i.group_ordinal=g.group_ordinal AND i.issuance_event_id=g.attempt_id
                JOIN paimon_compaction_stage_executions s ON s.issuance_event=i.issuance_event_id
                WHERE p.run_id=? AND s.fingerprint=? AND p.settled_at IS NOT NULL
                    AND g.settled_at IS NOT NULL AND i.drained_at IS NOT NULL AND s.sealed_at IS NOT NULL
                    AND (s.receipt_reference,s.output_inventory_sha256,s.output_file_count,s.output_bytes)
                        =(g.receipt_reference,g.output_inventory_sha256::text,g.output_file_count,g.output_bytes)
                """)) {
            UUID id = recorded.admission().run().runId();
            query.setObject(1, id);
            query.setObject(2, id);
            query.setString(3, recorded.admission().fingerprint());
            try (var result = query.executeQuery()) {
                if (!result.next()) throw mismatch();
                long groups = result.getLong("measured_groups");
                long replaced = result.getLong("replaced");
                long published = result.getLong("published");
                if (groups <= 0 || groups != result.getLong("admitted_groups")
                        || replaced <= 0 || published <= 0) throw mismatch();
                return new CompactionPublicationMetrics(replaced, published);
            }
        }
    }

    @Override public PaimonCompactionAuthority.Recorded recorded() { return recorded; }

    @Override public void requireActive() { transaction(c -> null); }

    private <T> T transaction(JdbcPaimonCompactionAuthority.StageOperation<T> operation) {
        return recovery == null ? authority.currentTransaction(recorded, operation)
                : authority.recoveryPreparationTransaction(recorded, recovery, operation);
    }

    @Override public PaimonCompactionAuthority.CompletedPage page(CompactionPlanPage expected) {
        if (expected.groups().isEmpty() || !expected.cursor().plan().run().equals(recorded.admission().run())) {
            throw new IllegalArgumentException("Expected a nonempty original Paimon compaction page");
        }
        return transaction(c -> {
            var attempts = new ArrayList<CompactionStage.Attempt>();
            var receipts = new ArrayList<CompactionStage.Receipt>();
            try (var select = c.prepareStatement("""
                    SELECT p.group_count,p.plan_fingerprint,p.page_content->'cursor'->>'token' AS cursor_token,
                        (p.page_content->'next'->>'ordinal')::bigint AS next_ordinal,
                        p.page_content->'next'->>'token' AS next_token,
                        g.attempt_id,g.group_ordinal,i.canonical_request,
                        s.receipt_reference,s.output_inventory_sha256,s.output_file_count,s.output_bytes
                    FROM compaction_pages p JOIN compaction_group_attempts g USING(run_id,page_ordinal)
                      JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal,group_ordinal)
                      JOIN paimon_compaction_stage_executions s ON s.issuance_event=i.issuance_event_id
                    WHERE p.run_id=? AND p.page_ordinal=? AND p.settled_at IS NOT NULL
                      AND g.settled_at IS NOT NULL AND i.drained_at IS NOT NULL AND s.sealed_at IS NOT NULL
                      AND s.fingerprint=? AND i.issuance_event_id=g.attempt_id
                      AND (s.receipt_reference,s.output_inventory_sha256,s.output_file_count,s.output_bytes)
                          =(g.receipt_reference,g.output_inventory_sha256::text,g.output_file_count,g.output_bytes)
                    ORDER BY g.group_ordinal
                    """)) {
                select.setObject(1, run);
                select.setLong(2, expected.cursor().ordinal());
                select.setString(3, plan.fingerprint());
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        if (attempts.size() >= expected.groups().size() || !samePage(expected, rows)) throw mismatch();
                        var work = work(rows);
                        var attempt = work.attempt();
                        if (work.pageOrdinal() != expected.cursor().ordinal()
                                || !attempt.plan().equals(expected.cursor().plan())
                                || !attempt.group().equals(expected.groups().get(attempts.size()))
                                || !attempt.attemptId().equals(rows.getObject("attempt_id", UUID.class))
                                || attempt.group().ordinal() != rows.getLong("group_ordinal")) throw mismatch();
                        attempts.add(attempt);
                        receipts.add(receipt(rows, attempt));
                    }
                }
            }
            return new PaimonCompactionAuthority.CompletedPage(expected, attempts, receipts);
        });
    }

    @Override public List<PaimonCompactionAuthority.CompletedObject> outputs(CompactionStage.Attempt attempt,
            CompactionStage.Receipt receipt) {
        if (!attempt.plan().run().equals(recorded.admission().run())
                || !attempt.identity().equals(receipt.identity())) {
            throw mismatch();
        }
        return transaction(c -> {
            var inventory = originalInventory(c, attempt, receipt);
            var lookup = PaimonLookupMorCompactionReference.fromOriginalGroup(attempt.group());
            String digest = inventory.digest();
            int count = inventory.count();
            var result = new ArrayList<PaimonCompactionAuthority.CompletedObject>(count);
            var members = new ArrayList<CatalogObjectMembership.Receipt>(count);
            long bytes = 0;
            long identityBytes = 0;
            try (var select = c.prepareStatement("""
                    SELECT reservation,uri,object_key,object_version,storage_scope,bytes,sha256,state,provider
                    FROM paimon_reserved_append_objects WHERE compaction_issuance_event=? AND fingerprint=?
                    ORDER BY convert_to(uri,'UTF8')
                    """)) {
                select.setObject(1, attempt.attemptId());
                select.setString(2, plan.fingerprint());
                try (var rows = select.executeQuery()) {
                    while (rows.next()) {
                        if (result.size() >= count || !"VERIFIED".equals(rows.getString("state"))) throw mismatch();
                        var uri = rows.getString("uri");
                        var kind = PaimonStagedObjectKind.ORDINARY;
                        if (lookup.isPresent()) {
                            kind = lookup.orElseThrow().outputRole(plan, uri)
                                    .orElseThrow(JdbcPaimonCompletedStages::mismatch).slot();
                        } else if (PaimonStagedObject.isMowIndexUri(plan, uri)) {
                            var group = PaimonMowCompactionReference.fromOriginalGroup(attempt.group()).orElseThrow(
                                    () -> new IllegalStateException("Original completed stage has no MOW index role"));
                            if (group.snapshot() != recorded.admission().publication().snapshot()) throw mismatch();
                            kind = PaimonStagedObjectKind.MOW_DELETION_VECTOR;
                        }
                        var row = new PaimonStagedObject(rows.getObject("reservation", UUID.class), plan,
                                uri, rows.getLong("bytes"), HexFormat.of().formatHex(rows.getBytes("sha256")), kind);
                        if (!row.objectKey().equals(rows.getString("object_key"))
                                || !row.scope().equals(rows.getString("storage_scope"))
                                || !row.provider().name().equals(rows.getString("provider"))) throw mismatch();
                        var version = new ExactObjectRevision(row.provider(), row.scope(), row.objectKey(),
                                rows.getString("object_version"), row.bytes());
                        identityBytes += (long) row.uri().getBytes(StandardCharsets.UTF_8).length
                                + row.objectKey().getBytes(StandardCharsets.UTF_8).length
                                + version.versionId().getBytes(StandardCharsets.UTF_8).length + 128;
                        if (identityBytes > PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES) throw mismatch();
                        var exact = new CatalogObjectMembership.ExactReceipt(row.uri(), version, row.sha256());
                        result.add(new PaimonCompactionAuthority.CompletedObject(row, exact));
                        members.add(exact.toMembershipReceipt(plan.root().scope()));
                        bytes = Math.addExact(bytes, row.bytes());
                    }
                }
            }
            if (result.size() != count || bytes != receipt.outputBytes()
                    || !Sha256Digests.equalSha256(digest, CatalogObjectMembership.retained(plan.root().scope(),
                            members.iterator()).digest(plan.root().scope()))) {
                throw mismatch();
            }
            return List.copyOf(result);
        });
    }

    private record OriginalInventory(String digest, int count) {}

    private OriginalInventory originalInventory(Connection c, CompactionStage.Attempt attempt,
            CompactionStage.Receipt receipt) throws SQLException {
        String digest;
        int count;
        try (var select = c.prepareStatement("""
                SELECT i.canonical_request,s.receipt_reference,s.output_inventory_sha256,s.output_file_count,
                    s.output_bytes,s.output_object_count,s.output_membership_sha256
                FROM compaction_group_worker_issuances i
                JOIN compaction_group_attempts g USING(run_id,page_ordinal,group_ordinal)
                  JOIN compaction_pages p USING(run_id,page_ordinal)
                  JOIN paimon_compaction_stage_executions s ON s.issuance_event=i.issuance_event_id
                WHERE i.issuance_event_id=? AND i.run_id=? AND s.fingerprint=? AND s.sealed_at IS NOT NULL
                  AND i.drained_at IS NOT NULL AND g.settled_at IS NOT NULL AND p.settled_at IS NOT NULL
                  AND i.issuance_event_id=g.attempt_id
                  AND (s.receipt_reference,s.output_inventory_sha256,s.output_file_count,s.output_bytes)
                      =(g.receipt_reference,g.output_inventory_sha256::text,g.output_file_count,g.output_bytes)
                """)) {
            select.setObject(1, attempt.attemptId());
            select.setObject(2, run);
            select.setString(3, plan.fingerprint());
            try (var rows = select.executeQuery()) {
                if (!rows.next() || !work(rows).attempt().equals(attempt)
                        || !receipt(rows, attempt).equals(receipt)) {
                    throw mismatch();
                }
                digest = rows.getString("output_membership_sha256");
                count = rows.getInt("output_object_count");
                if (count < 0 || count > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) throw mismatch();
            }
        }
        return new OriginalInventory(digest, count);
    }

    private static boolean samePage(CompactionPlanPage expected, ResultSet rows) throws SQLException {
        return rows.getInt("group_count") == expected.groups().size()
                && expected.cursor().plan().fingerprint().equals(rows.getString("plan_fingerprint"))
                && Objects.equals(expected.cursor().token().orElse(null), rows.getString("cursor_token"))
                && Objects.equals(expected.next().map(CompactionPlanPage.Cursor::ordinal).orElse(null),
                        rows.getObject("next_ordinal", Long.class))
                && Objects.equals(expected.next().flatMap(CompactionPlanPage.Cursor::token).orElse(null),
                        rows.getString("next_token"));
    }

    private static PaimonCompactionStageRequest.RetainedAttempt work(ResultSet rows) throws SQLException {
        return PaimonCompactionStageRequest.retainedAttempt(rows.getBytes("canonical_request"));
    }

    private static CompactionStage.Receipt receipt(ResultSet rows, CompactionStage.Attempt attempt)
            throws SQLException {
        var result = new CompactionStage.Receipt(attempt.identity(), rows.getString("output_inventory_sha256"),
                rows.getString("receipt_reference"), rows.getInt("output_file_count"), rows.getLong("output_bytes"));
        if (!Sha256Digests.equalSha256(result.outputInventorySha256(),
                Sha256Digests.sha256Hex(result.receiptReference()))) {
            throw mismatch();
        }
        return result;
    }

    private static IllegalStateException mismatch() {
        return new IllegalStateException(
                "Paimon completed physical evidence differs from its original page or receipt");
    }
}
