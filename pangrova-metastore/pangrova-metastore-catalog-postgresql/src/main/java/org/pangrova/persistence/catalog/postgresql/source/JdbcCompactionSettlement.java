package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Consumer;

/** Verifies the complete existing Worker settlement while the original catalog run remains fenced.
 * No second settlement ledger and no authority inferred from provider directory contents. */
final class JdbcCompactionSettlement {
    private JdbcCompactionSettlement() {}

    record Physical(CatalogObjectMembership.Scope scope, Function<UUID, String> resultUri,
            java.util.function.Predicate<CompactionPlan.Group> resultOnly) {
        Physical(CatalogObjectMembership.Scope scope, Function<UUID, String> resultUri) {
            this(scope, resultUri, ignored -> false);
        }

        Physical {
            Objects.requireNonNull(scope);
            Objects.requireNonNull(resultUri);
            Objects.requireNonNull(resultOnly);
        }
    }

    /** Visit the caller's bounded sequence before taking any catalog, anchor or lease locks.
     * Its checkpoints may renew the same lease on another connection. Only the seal crosses
     * into the transaction, where the original rows and physical evidence are checked again. */
    record Expected(String sha256, long pages) {}

    static Expected capture(CompactionPlan plan, CompactionMaintenance.SettlementSource source, String domain) {
        var sequence = new Sequence(plan, domain);
        Objects.requireNonNull(source).visit(sequence::accept);
        return sequence.finish();
    }

    static String requireComplete(Connection connection, CompactionPlan plan,
            Expected expected, Optional<Physical> physical, String format, String domain) throws SQLException {
        return requireComplete(connection, plan, expected, physical, format, domain, ignored -> {});
    }

    static String requireComplete(Connection connection, CompactionPlan plan,
            Expected expected, Optional<Physical> physical, String format, String domain,
            Consumer<JdbcSettledMaintenanceStageObjects.Verified> verified) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException(format + " compaction settlement requires its catalog transaction");
        }
        var replay = new Replay(connection, plan, physical, format, verified);
        var actual = new Sequence(plan, domain);
        for (long ordinal = 0; ordinal < expected.pages(); ordinal++) {
            var page = replay.requirePage(ordinal);
            actual.accept(new CompactionMaintenance.Settlement(page, replay.requireAttempts(page)));
        }
        replay.requireLength(expected.pages());
        var checked = actual.finish();
        if (!expected.equals(checked)) {
            throw new IllegalStateException(format + " compaction output differs from original receipt");
        }
        return checked.sha256();
    }

    static CompactionMaintenance.Settlement reopenPage(Connection c, CompactionPlan plan, long ordinal)
            throws SQLException {
        var replay = new Replay(c, plan, Optional.empty(), "Iceberg", ignored -> {});
        var page = replay.requirePage(ordinal);
        if (!plan.equals(page.cursor().plan())) throw new IllegalStateException("Original compaction plan differs");
        return new CompactionMaintenance.Settlement(page, replay.requireAttempts(page));
    }

    private static final class Sequence {
        private final CompactionPlan plan;
        private final MessageDigest digest = Sha256Digests.sha256();
        private Optional<CompactionPlanPage.Cursor> next;
        private long pages;
        private long groups;

        Sequence(CompactionPlan plan, String domain) {
            this.plan = plan;
            next = Optional.of(CompactionPlanPage.Cursor.start(plan));
            frame(domain, plan.identity().admissionSha256());
        }

        void accept(CompactionMaintenance.Settlement settlement) {
            var page = settlement.page();
            if (next.isEmpty() || !next.orElseThrow().equals(page.cursor())
                    || settlement.receipts().size() != page.groups().size()) {
                throw new IllegalStateException("Compaction differs from its original ordered page chain");
            }
            frame(CompactionPlanPageCodec.toJson(page));
            for (int index = 0; index < page.groups().size(); index++) {
                var receipt = settlement.receipts().get(index);
                var attempt = CompactionPlanPageCodec.reconstructAttempt(plan, page.groups().get(index),
                        receipt.identity().attemptId());
                if (!attempt.identity().equals(receipt.identity())) {
                    throw new IllegalStateException("Compaction receipt belongs to another group or plan");
                }
                frame(attempt.attemptId().toString(), receipt.outputInventorySha256(),
                        receipt.receiptReference(), Integer.toString(receipt.outputFiles()),
                        Long.toString(receipt.outputBytes()));
            }
            pages = Math.incrementExact(pages);
            groups = Math.addExact(groups, page.groups().size());
            next = page.next();
        }

        Expected finish() {
            if (next.isPresent() || pages == 0 || groups == 0) {
                throw new IllegalStateException("Rewrite requires a complete nonempty original settlement");
            }
            frame(Long.toString(pages), Long.toString(groups));
            return new Expected(HexFormat.of().formatHex(digest.digest()), pages);
        }

        private void frame(String... values) {
            for (String value : values) Sha256Digests.updateUtf8Frame(digest, value);
        }
    }

    private record Replay(Connection connection, CompactionPlan plan, Optional<Physical> physical,
            String format, Consumer<JdbcSettledMaintenanceStageObjects.Verified> verified) {
        private CompactionPlanPage requirePage(long ordinal) throws SQLException {
            try (var query = connection.prepareStatement("""
                    SELECT plan_fingerprint,page_content::text,group_count,settled_at
                    FROM compaction_pages WHERE run_id=? AND page_ordinal=?
                    """)) {
                query.setObject(1, plan.run().runId());
                query.setLong(2, ordinal);
                try (var row = query.executeQuery()) {
                    if (!row.next() || !plan.fingerprint().equals(row.getString(1))
                            || row.getObject(4) == null) {
                        throw new IllegalStateException(
                                "Original " + format + " compaction page is not durably settled");
                    }
                    var page = CompactionPlanPageCodec.fromJson(row.getString(2));
                    if (page.cursor().ordinal() != ordinal || page.groups().size() != row.getInt(3)) {
                        throw new IllegalStateException("Original compaction page differs from its durable ordinal");
                    }
                    return page;
                }
            }
        }

        private java.util.List<CompactionStage.Receipt> requireAttempts(CompactionPlanPage page) throws SQLException {
            var receipts = new java.util.ArrayList<CompactionStage.Receipt>(page.groups().size());
            try (var query = connection.prepareStatement("""
                    SELECT group_ordinal,attempt_id,worker_holder,worker_epoch,input_inventory_sha256,input_reference,
                        output_inventory_sha256,receipt_reference,output_file_count,output_bytes,settled_at
                    FROM compaction_group_attempts WHERE run_id=? AND page_ordinal=? ORDER BY group_ordinal
                    """)) {
                query.setObject(1, plan.run().runId());
                query.setLong(2, page.cursor().ordinal());
                try (var rows = query.executeQuery()) {
                    for (int index = 0; index < page.groups().size(); index++) {
                        var group = page.groups().get(index);
                        if (!rows.next() || rows.getLong("group_ordinal") != group.ordinal()
                                || !plan.run().holder().equals(rows.getString("worker_holder"))
                                || plan.run().epoch() != rows.getLong("worker_epoch")
                                || !group.inputInventorySha256().equals(rows.getString("input_inventory_sha256"))
                                || !group.inputReference().equals(rows.getString("input_reference"))
                                || rows.getObject("settled_at") == null
                                || rows.getObject("output_file_count") == null
                                || rows.getObject("output_bytes") == null) {
                            throw new IllegalStateException(
                                    "Original " + format + " compaction group is not durably settled");
                        }
                        var attempt = CompactionPlanPageCodec.reconstructAttempt(plan, group,
                                rows.getObject("attempt_id", UUID.class));
                        var receipt = CompactionPlanPageCodec.reconstructReceipt(attempt,
                                rows.getString("output_inventory_sha256"), rows.getString("receipt_reference"),
                                rows.getInt("output_file_count"), rows.getLong("output_bytes"));
                        receipts.add(receipt);
                        if (physical.isPresent()) {
                            var original = physical.orElseThrow();
                            verified.accept(JdbcSettledMaintenanceStageObjects.readVerified(connection, plan,
                                    page.cursor().ordinal(), group, receipt, original.scope(),
                                    original.resultUri().apply(attempt.attemptId()),
                                    original.resultOnly().test(group)));
                        }
                    }
                    if (rows.next()) throw new IllegalStateException("Unexpected original compaction group");
                }
            }
            return receipts;
        }

        void requireLength(long pages) throws SQLException {
            try (var query = connection.prepareStatement("SELECT count(*) FROM compaction_pages WHERE run_id=?")) {
                query.setObject(1, plan.run().runId());
                try (var row = query.executeQuery()) {
                    if (!row.next() || row.getLong(1) != pages) {
                        throw new IllegalStateException("Original compaction settlement length differs");
                    }
                }
            }
        }
    }
}
