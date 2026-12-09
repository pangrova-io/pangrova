package org.pangrova.table.api.maintenance;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Durable maintenance-page admission and settlement port. The authority owns the maintenance run and
 * exact source lifetime, not a fabricated query execution. It must fail closed when a previous
 * dispatch or Worker resource release is ambiguous.
 */
@Experimental
public interface CompactionPageAuthority {

    /** Reads exact durable state for this cursor, including an earlier terminal acknowledgement. */
    Optional<State> load(CompactionPlanPage.Cursor cursor);

    /**
     * Optional metadata-only preparation under the original run. No physical
     * attempt may be created until the complete provider plan is sealed.
     */
    default Optional<PlanPreparation> planPreparation(CompactionPlan plan) {
        return Optional.empty();
    }

    interface PlanPreparation {
        /** The complete original cursor chain ends at its exact terminal page. */
        boolean sealed();

        /** Appends or observes an identical original metadata page, without issuing it. */
        void append(CompactionPlanPage page);

        /** Reads one exact page only from the sealed original plan. */
        CompactionPlanPage page(CompactionPlanPage.Cursor cursor);
    }

    /**
     * Atomically persists this exact page and its one attempt per group before any Worker's stage starts.
     * Checks the maintenance lease, admitted source, predecessor settlement, and provider-owned inventory
     * disjointness over the entire admitted prefix. An identical replay returns the original issuance;
     * conflicting page contents or a non-current authority must be rejected.
     */
    State issue(CompactionPlanPage page);

    /**
     * Atomically accepts the exact completed output receipts after ALL its issued owners are durably
     * drained (including accepted attempt joins and any abandoned/retired physical ownership).
     * A successful HTTP result, timeout, cancellation or loss of membership is not release evidence.
     * Validate actual Worker/tenant resource release and durable ownership independently of the returned
     * staging payload. Return the original settlement on exact replay; never advance on missing drain.
     */
    State settleAfterDrains(Issued issued, List<CompactionStage.Receipt> receipts);

    record Issued(CompactionPlanPage page, List<CompactionStage.Attempt> attempts) {
        public Issued {
            Objects.requireNonNull(page, "admitted page");
            attempts = List.copyOf(page.verifyIssued(attempts));
        }
    }

    /**
     * Empty settlement means still outstanding, not failed or cancelled. A present empty receipt list
     * represents a durably settled no-work page.
     */
    record State(Issued issued, Optional<List<CompactionStage.Receipt>> settled) {
        public State {
            Objects.requireNonNull(issued, "issued page");
            Objects.requireNonNull(settled, "settlement");
            settled = settled.map(receipts -> issued.page().verifyStaged(issued.attempts(), receipts));
        }

        /** Outstanding work has no settled statistics; a settled empty page has measured zero work. */
        public Optional<CompactionWorkStatistics> workStatistics() {
            return settled.map(receipts -> CompactionWorkStatistics.measure(issued.page(), receipts));
        }
    }
}
