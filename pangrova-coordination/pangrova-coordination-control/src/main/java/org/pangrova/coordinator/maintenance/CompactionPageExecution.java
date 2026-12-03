package org.pangrova.coordinator.maintenance;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Single-page maintenance orchestration. Placement, execution, cancellation and actual Worker
 * resource/drain evidence belong to the shared task services and durable maintenance authority.
 * No extra scheduler, data plane, publication or cleanup is introduced here.
 */
@Experimental
public final class CompactionPageExecution {
    private final CompactionMaintenance connector;
    private final CompactionPageAuthority authority;
    private final StageExecutor stages;

    public CompactionPageExecution(CompactionMaintenance connector, CompactionPageAuthority authority,
            StageExecutor stages) {
        this.connector = Objects.requireNonNull(connector, "connector");
        this.authority = Objects.requireNonNull(authority, "maintenance authority");
        this.stages = Objects.requireNonNull(stages, "stage executor");
    }

    /**
     * Returns only the durably settled page, whose next cursor may be used for the subsequent
     * admission. A lost acknowledgement leaves the original issuance recoverable. The exact
     * attempts are reused after an interrupted or ambiguous stage; no replacements are invented.
     */
    public CompactionPageAuthority.State advance(CompactionPlanPage.Cursor requested, Runnable requireAuthority) {
        Objects.requireNonNull(requested, "requested cursor");
        Objects.requireNonNull(requireAuthority, "authority fence").run();
        var state = authority.load(requested).orElseGet(() -> issue(requested, requireAuthority));
        var issued = state.issued();
        requireCursor(requested, issued.page());
        requireAuthority.run();
        if (state.settled().isPresent()) return state;

        List<CompactionStage.Receipt> results = issued.attempts().isEmpty() ? List.of()
                : stages.stageOrReplay(issued, requireAuthority);
        var canonical = issued.page().verifyStaged(issued.attempts(), results);
        requireAuthority.run();
        // The store establishes the actual joined/drained ownership, not the stage output itself.
        var settled = authority.settleAfterDrains(issued, canonical);
        if (!issued.equals(settled.issued()) || !settled.settled().equals(Optional.of(canonical))) {
            throw new IllegalStateException("Compaction settlement differs from the issued page");
        }
        requireAuthority.run();
        return settled;
    }

    private CompactionPageAuthority.State issue(CompactionPlanPage.Cursor requested, Runnable requireAuthority) {
        var page = connector.nextPage(requested, requireAuthority);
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
}
