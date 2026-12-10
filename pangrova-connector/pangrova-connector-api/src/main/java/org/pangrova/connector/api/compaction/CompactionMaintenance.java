package org.pangrova.connector.api.compaction;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Metadata-only planning and isolated staging on one already authorized table.
 * Format adapters own canonical layout identities, disjoint input inventories,
 * native/object reads, commit semantics and durable publication decisions.
 *
 * <p>This experimental contract does not enable SQL or scheduled execution.
 * Staging is not publication, and cancellation is not proof of physical drain.</p>
 */
@Experimental
public interface CompactionMaintenance {

    /**
     * Captures the immutable source and repeatable plan identity without reading table rows.
     * The physical table identity must be the same one admitted by the control authority;
     * the run's logical table ID belongs to Pangrova, not the format SDK.
     */
    CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity admittedTable,
            CompactionPlan.Budget budget, Runnable requireAuthority);

    /** Returns one repeatable, bounded metadata page from the exact admitted plan. */
    CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority);

    /**
     * Optional synchronous traversal of the exact original metadata plan. A provider
     * may walk its immutable SDK selection once instead of reopening it for every
     * page. The visitor consumes each bounded page before the next is produced.
     * This is not durable preparation, admission, staging or publication authority.
     * Callers still issue and settle each page under their existing control authority.
     */
    default Optional<PlanPageSource> planPages(CompactionPlan plan, Runnable requireAuthority) {
        return Optional.empty();
    }

    /** The provider releases its traversal resources on completion or visitor failure. */
    @FunctionalInterface
    interface PlanPageSource {
        void visit(Consumer<CompactionPlanPage> visitor);
    }

    /**
     * Optional invocation-owned traversal for bounded asynchronous metadata preparation.
     * The original cursor starts at page zero, including after a restart. The caller
     * may pause between pages and must close the cursor before releasing its run.
     * Each next call receives the current owner's checkpoint. This grants no Worker
     * issuance, settlement, publication, or cleanup authority.
     */
    default Optional<PlanPageCursor> openPlanCursor(CompactionPlan plan, Runnable requireAuthority) {
        return Optional.empty();
    }

    /** An exclusively visited traversal of the exact original metadata plan. */
    interface PlanPageCursor extends AutoCloseable {
        /** Returns the next bounded page; the last page has no continuation. */
        CompactionPlanPage next(Runnable requireAuthority);

        /** Joins the provider-owned read resources. */
        @Override
        void close();
    }

    /** Stages only one group's exact input on an admitted Worker; does not commit or delete source data. */
    CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive);

    /**
     * True only when this connector owns a durable authority that can settle a proven no-rewrite
     * run, which is what {@link #completeNoRewrite} does. The Worker-compaction host admits only
     * connectors that state this, because a run whose format cannot settle its own terminal stays
     * {@code RUNNING} after its pages are already durable, and no coordinator-side write can
     * reconstruct the format evidence that terminal requires.
     *
     * <p>A connector that publishes its terminal through the snapshot summary alone must report
     * false and keep its compaction on the path whose host settles the run.</p>
     */
    default boolean settlesDurableNoRewrite() {
        return false;
    }

    /**
     * Records an independently proven no-rewrite terminal outcome from the exact first and
     * terminal empty page. The host invokes this only after durable page issuance and settlement.
     * Implementations must confirm the original source and immutable no-work receipt, without
     * publishing a replacement snapshot or treating an unavailable connector as no work.
     *
     * @throws UnsupportedOperationException always, unless {@link #settlesDurableNoRewrite()} is true
     */
    default void completeNoRewrite(CompactionPlan plan, CompactionPlanPage emptyPage, Runnable requireAuthority) {
        throw new UnsupportedOperationException("Durable no-rewrite completion is unavailable for this connector");
    }

    /**
     * Atomically publishes all staged output files, replacing the original input files in the table
     * metadata. This is the final step after all pages have been staged and settled. The implementation
     * must validate that the input and output files match the staged receipts and perform a single
     * atomic commit. Publication is idempotent: calling it again with the same receipts returns the
     * same result without repeating the commit.
     *
     * @param plan the original admitted plan
     * @param settlements replayable ordered source of exact settled pages; fully consume before committing
     * @param requireAuthority fence that must hold throughout the publication
     * @return publication result with counts of replaced and produced files
     */
    default Publication publish(CompactionPlan plan,
            SettlementSource settlements, Runnable requireAuthority) {
        throw new UnsupportedOperationException("Publication is not supported by this connector");
    }

    /**
     * Visits the complete verified sequence, one page at a time, without retaining the whole run.
     * Each visit is independent and must return normally before the connector performs an atomic
     * publication. The visitor may prepare metadata but must not commit or delete data. On failure
     * the connector discards the preparation; a partial visit is not publication authority.
     */
    @FunctionalInterface
    interface SettlementSource {
        void visit(Consumer<Settlement> visitor);
    }

    /**
     * A settled page with its exact receipts, ready for atomic publication.
     *
     * @param page the durably settled page
     * @param receipts the exact receipts for each group in the page, in group order
     */
    record Settlement(CompactionPlanPage page, List<CompactionStage.Receipt> receipts) {
        public Settlement {
            Objects.requireNonNull(page, "page");
            receipts = List.copyOf(receipts);
        }
    }

    /**
     * Atomic publication result after all staged pages have been committed.
     *
     * @param inputFilesReplaced number of original input files replaced in the table metadata
     * @param outputFilesPublished number of new output files published in the table metadata
     * @param alreadyPublished true if the publication was a no-op replay of an earlier commit
     */
    record Publication(long inputFilesReplaced, long outputFilesPublished, boolean alreadyPublished) {
        public Publication {
            if (inputFilesReplaced < 0 || outputFilesPublished < 0) {
                throw new IllegalArgumentException("Publication counts must be non-negative");
            }
        }
    }
}
