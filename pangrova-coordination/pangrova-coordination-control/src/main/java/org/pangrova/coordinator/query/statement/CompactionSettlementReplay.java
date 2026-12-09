package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

/**
 * Commits to the exact ordered settlements returned during execution, then replays them
 * from the existing durable authority for publication. Memory is a bounded admitted metadata window plus a digest
 * and count, regardless of the total number of settled pages. This is not a second store,
 * Worker drain proof or a claim about the format SDK's own commit working set.
 */
@Internal
public final class CompactionSettlementReplay {
    private final CompactionPlan plan;
    private final MessageDigest digest = Sha256Digests.sha256();
    private Optional<CompactionPlanPage.Cursor> next;
    private long count;
    private boolean sealed;

    public CompactionSettlementReplay(CompactionPlan plan) {
        this.plan = Objects.requireNonNull(plan, "plan");
        this.next = Optional.of(CompactionPlanPage.Cursor.start(plan));
        frame(digest, "pangrova-compaction-settlement-sequence-v1", plan.identity().admissionSha256());
    }

    /** Accept only the exact next durably settled page returned by execution. */
    public void append(CompactionPageAuthority.State state) {
        var page = state.issued().page();
        if (sealed || next.isEmpty() || !next.orElseThrow().equals(page.cursor())) {
            throw new IllegalStateException("Compaction settlement sequence differs from the admitted cursor");
        }
        var receipts = state.settled().orElseThrow(() ->
                new IllegalStateException("Compaction page has no durable settlement"));
        frame(digest, Long.toString(page.cursor().ordinal()), page.cursor().token().orElse(null),
                page.next().map(cursor -> Long.toString(cursor.ordinal())).orElse(null),
                page.next().flatMap(CompactionPlanPage.Cursor::token).orElse(null),
                Integer.toString(page.groups().size()));
        for (int i = 0; i < page.groups().size(); i++) {
            var group = page.groups().get(i);
            var receipt = receipts.get(i);
            frame(digest, Long.toString(group.ordinal()), group.scope().layoutFingerprint(),
                    group.scope().partitionFingerprint(),
                    Integer.toString(group.scope().bucket().orElse(-1)),
                    group.inputInventorySha256(), group.inputReference(), Integer.toString(group.inputFiles()),
                    Long.toString(group.inputBytes()), Long.toString(group.workingSetBytes()),
                    receipt.identity().attemptId().toString(), receipt.outputInventorySha256(),
                    receipt.receiptReference(), Integer.toString(receipt.outputFiles()),
                    Long.toString(receipt.outputBytes()));
        }
        count = Math.incrementExact(count);
        next = page.next();
    }

    /**
     * Exposes a repeatable traversal of the exact sealed sequence. No missing or changed
     * durable settlement may be treated as a shortened successful publication input.
     * Reopening the same sealed digest binds only this publication attempt's live fence.
     */
    public Sealed seal(CompactionPageAuthority authority) {
        Objects.requireNonNull(authority, "authority");
        String expected = finish();
        long expectedCount = count;
        return requireLease -> {
            Objects.requireNonNull(requireLease, "lease fence");
            return visitor -> replay(authority, expected, expectedCount, requireLease, visitor);
        };
    }

    /** The immutable commitment keeps its original page authority; each visitor supplies its own live fence. */
    @FunctionalInterface
    public interface Sealed {
        CompactionMaintenance.SettlementSource open(Runnable requireLease);
    }

    private void replay(CompactionPageAuthority authority, String expected, long expectedCount,
            Runnable requireLease, java.util.function.Consumer<CompactionMaintenance.Settlement> visitor) {
        Objects.requireNonNull(visitor, "settlement visitor");
        var replay = new CompactionSettlementReplay(plan);
        while (replay.count < expectedCount) {
            requireLease.run();
            var cursor = replay.next.orElseThrow(() ->
                    new IllegalStateException("Compaction settlement sequence ended early"));
            int requested = CompactionPageAuthority.windowPageLimit(cursor,
                    (int) Math.min(16, expectedCount - replay.count));
            var states = authority.loadWindow(cursor, requested);
            if (states.isEmpty() || states.size() > requested) {
                throw new IllegalStateException("Compaction settlement missing during publication replay");
            }
            boolean first = true;
            for (var state : states) {
                // The read window owns no active transaction during a format
                // callback. Recheck the original live fence before each use.
                if (!first) requireLease.run();
                first = false;
                replay.append(state);
                visitor.accept(new CompactionMaintenance.Settlement(
                        state.issued().page(), state.settled().orElseThrow()));
            }
        }
        if (!expected.equals(replay.finish())) {
            throw new IllegalStateException("Compaction settlement sequence changed during publication replay");
        }
        requireLease.run();
    }

    private String finish() {
        if (sealed || count == 0 || next.isPresent()) {
            throw new IllegalStateException("Compaction settlement sequence has not reached its terminal page");
        }
        frame(digest, Long.toString(count));
        sealed = true;
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void frame(MessageDigest target, String... values) {
        for (String value : values) {
            Sha256Digests.updateUtf8Frame(target, value);
        }
    }
}
