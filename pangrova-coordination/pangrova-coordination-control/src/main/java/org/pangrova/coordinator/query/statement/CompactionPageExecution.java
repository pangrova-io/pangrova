package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.maintenance.CompactionWorkStatistics;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Single-page maintenance orchestration. Placement, execution, cancellation and actual Worker
 * resource/drain evidence belong to the shared task services and durable maintenance authority.
 * No extra scheduler, data plane, publication or cleanup is introduced here.
 */
@Experimental
public final class CompactionPageExecution {
    private static final int MAX_PAGES_PER_BATCH = 64;
    private final CompactionMaintenance connector;
    private final CompactionPageAuthority authority;
    private final DeferredStageExecutor stages;
    private final LongSupplier monotonicNanos;
    private final boolean prepareBeforeIssue;

    public CompactionPageExecution(CompactionMaintenance connector, CompactionPageAuthority authority,
            StageExecutor stages) {
        this(connector, authority, stages, System::nanoTime);
    }

    public CompactionPageExecution(CompactionMaintenance connector, CompactionPageAuthority authority,
            StageExecutor stages, LongSupplier monotonicNanos) {
        this(connector, authority, synchronous(stages), monotonicNanos, false);
    }

    private CompactionPageExecution(CompactionMaintenance connector, CompactionPageAuthority authority,
            DeferredStageExecutor stages, LongSupplier monotonicNanos, boolean prepareBeforeIssue) {
        this.connector = Objects.requireNonNull(connector, "connector");
        this.authority = Objects.requireNonNull(authority, "maintenance authority");
        this.stages = Objects.requireNonNull(stages, "stage executor");
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos, "monotonic clock");
        this.prepareBeforeIssue = prepareBeforeIssue;
    }

    private static DeferredStageExecutor synchronous(StageExecutor stages) {
        Objects.requireNonNull(stages, "stage executor");
        return (issued, requireAuthority) -> Optional.of(stages.stageOrReplay(issued, requireAuthority));
    }

    /** Internal Worker execution candidate. The scheduler must use advanceAvailable to yield on pending work. */
    public static CompactionPageExecution withDeferredStages(CompactionMaintenance connector,
            CompactionPageAuthority authority, DeferredStageExecutor stages) {
        return new CompactionPageExecution(connector, authority, stages, System::nanoTime, true);
    }

    /**
     * Returns only the durably settled page, whose next cursor may be used for the subsequent
     * admission. A lost acknowledgement leaves the original issuance recoverable. The exact
     * attempts are reused after an interrupted or ambiguous stage; no replacements are invented.
     */
    public CompactionPageAuthority.State advance(CompactionPlanPage.Cursor requested, Runnable requireAuthority) {
        return advanceAvailable(requested, requireAuthority).orElseThrow(() ->
                new IllegalStateException("Synchronous compaction did not return a complete settlement"));
    }

    /**
     * Advances one page if all original stage and physical ownership evidence is available.
     * Empty means yield this exact cursor: no terminal failure, next page, or settlement is inferred.
     */
    public Optional<CompactionPageAuthority.State> advanceAvailable(
            CompactionPlanPage.Cursor requested, Runnable requireAuthority) {
        return advanceAvailable(requested, Optional.empty(), requireAuthority);
    }

    private Optional<CompactionPageAuthority.State> advanceAvailable(CompactionPlanPage.Cursor requested,
            Optional<CompactionPlanPage> prepared, Runnable requireAuthority) {
        Objects.requireNonNull(requested, "requested cursor");
        Objects.requireNonNull(requireAuthority, "authority fence").run();
        return advanceLoaded(requested, prepared, authority.load(requested), requireAuthority);
    }

    private Optional<CompactionPageAuthority.State> advanceLoaded(CompactionPlanPage.Cursor requested,
            Optional<CompactionPlanPage> prepared, Optional<CompactionPageAuthority.State> existing,
            Runnable requireAuthority) {
        var state = existing.orElseGet(() -> issue(requested,
                prepared.orElseGet(() -> plannedPage(requested, requireAuthority)), requireAuthority));
        var issued = state.issued();
        requireCursor(requested, issued.page());
        if (prepared.isPresent() && !prepared.orElseThrow().equals(issued.page())) {
            throw new IllegalStateException("Compaction traversal page differs from its original durable issuance");
        }
        requireAuthority.run();
        if (state.settled().isPresent()) return Optional.of(state);

        var results = issued.attempts().isEmpty() ? Optional.of(List.<CompactionStage.Receipt>of())
                : stages.stageOrReplayAvailable(issued, requireAuthority);
        requireAuthority.run();
        if (results.isEmpty()) return Optional.empty();
        var canonical = issued.page().verifyStaged(issued.attempts(), results.orElseThrow());
        requireAuthority.run();
        // The store establishes the actual joined/drained ownership, not the stage output itself.
        var settled = authority.settleAfterDrains(issued, canonical);
        if (!issued.equals(settled.issued()) || !settled.settled().equals(Optional.of(canonical))) {
            throw new IllegalStateException("Compaction settlement differs from the issued page");
        }
        requireAuthority.run();
        return Optional.of(settled);
    }

    /**
     * Synchronous controlled maintenance can consume a provider's complete
     * metadata traversal once. Each visited page still uses the same durable
     * issue, stage and settlement operation. Other providers retain the
     * original point-cursor recovery path; asynchronous Worker visits do not
     * use this method. No prior page inventory is retained here.
     */
    public Optional<CompactionWorkStatistics> advancePlan(CompactionPlan plan, Runnable requireAuthority,
            Consumer<CompactionPageAuthority.State> onSettled) {
        Objects.requireNonNull(plan, "plan");
        Objects.requireNonNull(requireAuthority, "authority fence").run();
        Objects.requireNonNull(onSettled, "settlement observer");
        var sequence = new SynchronousSequence(plan, onSettled);
        var source = connector.planPages(plan, requireAuthority);
        if (source.isPresent()) {
            source.orElseThrow().visit(page -> {
                sequence.requireNext(page.cursor());
                var state = advanceAvailable(page.cursor(), Optional.of(page), requireAuthority).orElseThrow(() ->
                        new IllegalStateException("Synchronous compaction did not return a complete settlement"));
                sequence.accept(state);
            });
        } else {
            while (sequence.next.isPresent()) {
                sequence.accept(advance(sequence.next.orElseThrow(), requireAuthority));
            }
        }
        requireAuthority.run();
        if (sequence.next.isPresent()) {
            throw new IllegalStateException("Compaction traversal ended before its exact terminal page");
        }
        return sequence.statistics;
    }

    private static final class SynchronousSequence {
        private final Consumer<CompactionPageAuthority.State> onSettled;
        private Optional<CompactionPlanPage.Cursor> next;
        private Optional<CompactionWorkStatistics> statistics = Optional.of(CompactionWorkStatistics.empty());

        private SynchronousSequence(CompactionPlan plan, Consumer<CompactionPageAuthority.State> onSettled) {
            this.next = Optional.of(CompactionPlanPage.Cursor.start(plan));
            this.onSettled = onSettled;
        }

        private void requireNext(CompactionPlanPage.Cursor requested) {
            if (!next.equals(Optional.of(requested))) {
                throw new IllegalStateException("Compaction traversal differs from its original cursor sequence");
            }
        }

        private void accept(CompactionPageAuthority.State state) {
            var page = state.issued().page();
            requireNext(page.cursor());
            onSettled.accept(state);
            statistics = accumulateStatistics(statistics, state);
            next = page.next();
        }
    }

    /**
     * Advances at most the requested number of metadata pages, retaining no previous page inventories.
     * This is only a caller-driven scheduling quantum; it creates no additional owner or task service.
     * The next cursor is derived from the original durable settlements, not from stage acknowledgements.
     *
     * <p>Recovery can call this again with the same starting cursor. Existing page outcomes are replayed
     * through the original authority, so the measurements should replace, not be added to, an earlier
     * report of the same starting cursor.</p>
     */
    public BatchProgress advanceBatch(CompactionPlanPage.Cursor requested, int pageLimit,
            Runnable requireAuthority) {
        return advanceBatch(requested, pageLimit, Duration.ofNanos(Long.MAX_VALUE), requireAuthority);
    }

    /**
     * Bounds a scheduler visit by elapsed monotonic time as well as page count. This is a yield
     * boundary, not a timeout: an already-issued page is always advanced through its existing
     * settlement before considering the elapsed quantum. No Worker cancellation or release is inferred.
     * Replayed pages may take less time, so a retry may advance a longer logical prefix.
     */
    public BatchProgress advanceBatch(CompactionPlanPage.Cursor requested, int pageLimit,
            Duration elapsedLimit, Runnable requireAuthority) {
        var progress = advanceAvailableBatch(requested, pageLimit, elapsedLimit, requireAuthority);
        if (progress.pending()) {
            throw new IllegalStateException("Synchronous compaction did not return a complete settlement");
        }
        return new BatchProgress(progress.next(), progress.completedPages(), progress.statistics());
    }

    /**
     * Bounded asynchronous visit. A page waiting for its original Worker yields its exact cursor
     * without completing a later page or claiming failure. Completed measurements cover only the
     * durable prefix of this visit; replayed prefixes replace earlier measurements after restart.
     */
    public VisitProgress advanceAvailableBatch(CompactionPlanPage.Cursor requested, int pageLimit,
            Duration elapsedLimit, Runnable requireAuthority) {
        return advanceAvailableBatch(requested, pageLimit, elapsedLimit, requireAuthority, ignored -> {});
    }

    /** Observes each exact durable settlement without retaining the complete page chain in memory. */
    public VisitProgress advanceAvailableBatch(CompactionPlanPage.Cursor requested, int pageLimit,
            Duration elapsedLimit, Runnable requireAuthority,
            java.util.function.Consumer<CompactionPageAuthority.State> onSettled) {
        Objects.requireNonNull(onSettled, "settlement observer");
        long quantum = requireVisitBounds(pageLimit, elapsedLimit);
        var next = Optional.of(Objects.requireNonNull(requested, "requested cursor"));
        Objects.requireNonNull(requireAuthority, "authority fence");
        var statistics = Optional.of(CompactionWorkStatistics.empty());
        int completed = 0;
        var window = new ArrayDeque<CompactionPageAuthority.State>();
        long started = monotonicNanos.getAsLong();
        while (completed < pageLimit && next.isPresent()) {
            if (completed > 0 && monotonicNanos.getAsLong() - started >= quantum) break;
            var cursor = next.orElseThrow();
            requireAuthority.run();
            var existing = readVisitPage(cursor, pageLimit - completed, window);
            var settled = advanceLoaded(cursor, Optional.empty(), existing, requireAuthority);
            if (settled.isEmpty()) {
                return new VisitProgress(next, completed, statistics, true, false);
            }
            var state = settled.orElseThrow();
            onSettled.accept(state);
            statistics = accumulateStatistics(statistics, state);
            next = state.issued().page().next();
            completed++;
        }
        return new VisitProgress(next, completed, statistics, false, false);
    }

    private Optional<CompactionPageAuthority.State> readVisitPage(CompactionPlanPage.Cursor cursor,
            int remaining, ArrayDeque<CompactionPageAuthority.State> window) {
        if (!window.isEmpty()) {
            var buffered = window.removeFirst();
            requireCursor(cursor, buffered.issued().page());
            // Only finished outcomes can be cached across page advances. Observe outstanding
            // attempts afresh before asking the original Worker for receipts.
            return buffered.settled().isPresent() ? Optional.of(buffered) : authority.load(cursor);
        }
        int limit = CompactionPageAuthority.windowPageLimit(cursor, Math.min(16, remaining));
        if (!prepareBeforeIssue || limit == 1) return authority.load(cursor);
        var states = authority.loadWindow(cursor, limit);
        if (states.size() > limit) {
            throw new IllegalStateException("Compaction authority exceeded the visit page window");
        }
        window.addAll(states);
        return Optional.ofNullable(window.pollFirst());
    }

    static long requireVisitBounds(int pageLimit, Duration elapsedLimit) {
        if (pageLimit <= 0 || pageLimit > MAX_PAGES_PER_BATCH) {
            throw new IllegalArgumentException("Compaction batch must request between 1 and "
                    + MAX_PAGES_PER_BATCH + " pages");
        }
        long quantum = Objects.requireNonNull(elapsedLimit, "elapsed limit").toNanos();
        if (quantum <= 0) throw new IllegalArgumentException("Compaction elapsed limit must be positive");
        return quantum;
    }

    static VisitProgress preparing(CompactionPlanPage.Cursor requested) {
        return new VisitProgress(Optional.of(requested), 0, Optional.of(CompactionWorkStatistics.empty()),
                false, true);
    }

    /** Read-only scheduler continuation; preparation does not imply any issued Worker or settled work. */
    public record VisitProgress(Optional<CompactionPlanPage.Cursor> next, int completedPages,
            Optional<CompactionWorkStatistics> statistics, boolean pending, boolean preparing) {
        public VisitProgress {
            Objects.requireNonNull(next, "next cursor");
            Objects.requireNonNull(statistics, "work statistics");
            if (completedPages < 0 || completedPages > MAX_PAGES_PER_BATCH
                    || pending && next.isEmpty()
                    || preparing && (pending || completedPages != 0 || next.isEmpty())
                    || !pending && !preparing && completedPages == 0) {
                throw new IllegalArgumentException("Invalid compaction visit progress");
            }
        }
    }

    private static Optional<CompactionWorkStatistics> accumulateStatistics(
            Optional<CompactionWorkStatistics> previous, CompactionPageAuthority.State state) {
        try {
            return previous.map(total -> total.plus(state.workStatistics().orElseThrow()));
        } catch (ArithmeticException overflow) {
            // An unrepresentable aggregate is unknown, not zero. A measurement must never prevent
            // continuation from work that the independent authority has already durably settled.
            return Optional.empty();
        }
    }

    /** Read-only continuation and staging measurements, never publication or reclamation evidence. */
    public record BatchProgress(Optional<CompactionPlanPage.Cursor> next, int completedPages,
            Optional<CompactionWorkStatistics> statistics) {
        public BatchProgress {
            Objects.requireNonNull(next, "next cursor");
            Objects.requireNonNull(statistics, "work statistics");
            if (completedPages <= 0 || completedPages > MAX_PAGES_PER_BATCH) {
                throw new IllegalArgumentException("Invalid number of completed compaction pages");
            }
        }
    }

    private CompactionPlanPage plannedPage(CompactionPlanPage.Cursor requested, Runnable requireAuthority) {
        if (prepareBeforeIssue) {
            var preparation = authority.planPreparation(requested.plan());
            if (preparation.isPresent()) {
                var plan = preparation.orElseThrow();
                if (plan.sealed()) return plan.page(requested);
                var source = connector.planPages(requested.plan(), requireAuthority);
                if (source.isPresent()) {
                    source.orElseThrow().visit(page -> {
                        requireAuthority.run();
                        plan.append(page);
                    });
                    requireAuthority.run();
                    if (!plan.sealed()) {
                        throw new IllegalStateException("Compaction original metadata preparation is incomplete");
                    }
                    return plan.page(requested);
                }
            }
        }
        return connector.nextPage(requested, requireAuthority);
    }

    private CompactionPageAuthority.State issue(CompactionPlanPage.Cursor requested,
            CompactionPlanPage page, Runnable requireAuthority) {
        requireCursor(requested, page);
        requireAuthority.run();
        var state = authority.issue(page);
        if (!page.equals(state.issued().page())) {
            throw new IllegalStateException("Compaction issuance differs from the planned page");
        }
        return state;
    }

    private static void requireCursor(CompactionPlanPage.Cursor requested, CompactionPlanPage page) {
        if (!requested.equals(page.cursor())) {
            throw new IllegalStateException("Compaction page does not match its exact requested cursor");
        }
    }

    /**
     * Borrows the established placement, Worker admission and task resource lifecycle.
     * Must durably associate each exact attempt with a physical Worker incarnation before any
     * dispatch; recovery replays or reconciles that same issued owner rather than replacing it.
     * This port returns stage receipts, not physical drain proof.
     */
    @FunctionalInterface
    public interface StageExecutor {
        List<CompactionStage.Receipt> stageOrReplay(CompactionPageAuthority.Issued issued, Runnable requireAuthority);
    }

    /**
     * One scheduler visit to the original asynchronous Worker attempts. The empty result is ordinary
     * pending work, not cancellation, failure, or permission to dispatch replacement attempts.
     * Returning receipts does not substitute for the independent authority's settlement checks.
     */
    @FunctionalInterface
    public interface DeferredStageExecutor {
        Optional<List<CompactionStage.Receipt>> stageOrReplayAvailable(
                CompactionPageAuthority.Issued issued, Runnable requireAuthority);
    }
}
