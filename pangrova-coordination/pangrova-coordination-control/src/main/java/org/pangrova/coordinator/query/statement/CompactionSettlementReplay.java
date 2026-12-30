package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.HexFormat;
import java.util.List;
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
        return bind(authority::loadWindow);
    }

    /** A successor can only read the original run. It cannot issue a page or settle another attempt. */
    @FunctionalInterface
    public interface WindowReader {
        List<CompactionPageAuthority.State> loadWindow(CompactionPlanPage.Cursor first, int maxPages);
    }

    /** Verify the complete original chain before opening SDK work, then check it on every repeat traversal. */
    public static BoundedSource reopen(CompactionPlan plan, WindowReader pages, Runnable requireLease) {
        Objects.requireNonNull(pages, "pages");
        Objects.requireNonNull(requireLease, "lease fence");
        var replay = new CompactionSettlementReplay(plan);
        while (replay.next.isPresent()) {
            requireLease.run();
            var states = window(pages, replay.next.orElseThrow(), 16);
            requireLease.run();
            for (var state : states) replay.append(state);
        }
        requireLease.run();
        return replay.bind(pages).open(requireLease);
    }

    private static List<CompactionPageAuthority.State> window(WindowReader reader, CompactionPlanPage.Cursor first,
            int requested) {
        int limit = CompactionPageAuthority.windowPageLimit(first, requested);
        var states = reader.loadWindow(first, limit);
        if (states.isEmpty() || states.size() > limit) {
            throw new IllegalStateException("Compaction settlement missing during publication replay");
        }
        return states;
    }

    private Sealed bind(WindowReader authority) {
        String expected = finish();
        long expectedCount = count;
        return requireLease -> {
            Objects.requireNonNull(requireLease, "lease fence");
            return () -> new Cursor(plan, authority, expected, expectedCount, requireLease);
        };
    }

    /** The immutable commitment keeps its original page authority; each visitor supplies its own live fence. */
    @FunctionalInterface
    public interface Sealed {
        BoundedSource open(Runnable requireLease);
    }

    /** Repeatable source: each consumer gets an independent, single-forward bounded cursor. */
    @FunctionalInterface
    public interface BoundedSource extends CompactionMaintenance.SettlementSource {
        Cursor newCursor();

        @Override
        default void visit(java.util.function.Consumer<CompactionMaintenance.Settlement> visitor) {
            Objects.requireNonNull(visitor, "settlement visitor");
            var cursor = newCursor();
            long ordinal = 0;
            while (true) {
                var settlement = cursor.next(ordinal);
                if (settlement.isEmpty()) return;
                visitor.accept(settlement.orElseThrow());
                ordinal = Math.incrementExact(ordinal);
            }
        }
    }

    /** Retains at most one admitted metadata window and validates the digest before returning the last page. */
    public static final class Cursor {
        private final CompactionSettlementReplay replay;
        private final WindowReader authority;
        private final String expected;
        private final long expectedCount;
        private final Runnable requireLease;
        private final ArrayDeque<CompactionPageAuthority.State> window = new ArrayDeque<>();
        private boolean failed;

        private Cursor(CompactionPlan plan, WindowReader authority, String expected, long expectedCount,
                Runnable requireLease) {
            this.replay = new CompactionSettlementReplay(plan);
            this.authority = authority;
            this.expected = expected;
            this.expectedCount = expectedCount;
            this.requireLease = requireLease;
        }

        /** Digest of the complete sequence independently replayed when this cursor was sealed. */
        public String settlementSha256() { return expected; }

        /** Reads only the next ordinal; no seeking, skipped page or early terminal acknowledgement is possible. */
        public synchronized Optional<CompactionMaintenance.Settlement> next(long ordinal) {
            if (failed || ordinal != replay.count) {
                throw new IllegalStateException("Compaction settlement cursor is not at the requested ordinal");
            }
            try {
                requireLease.run();
                if (replay.count == expectedCount) return Optional.empty();
                if (window.isEmpty()) fillWindow();
                requireLease.run();
                var state = window.removeFirst();
                replay.append(state);
                if (replay.count == expectedCount && !expected.equals(replay.finish())) {
                    throw new IllegalStateException("Compaction settlement sequence changed during publication replay");
                }
                requireLease.run();
                return Optional.of(new CompactionMaintenance.Settlement(
                        state.issued().page(), state.settled().orElseThrow()));
            } catch (RuntimeException | Error failure) {
                failed = true;
                window.clear();
                throw failure;
            }
        }

        private void fillWindow() {
            var cursor = replay.next.orElseThrow(() ->
                    new IllegalStateException("Compaction settlement sequence ended early"));
            int requested = (int) Math.min(16, expectedCount - replay.count);
            window.addAll(window(authority, cursor, requested));
        }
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
