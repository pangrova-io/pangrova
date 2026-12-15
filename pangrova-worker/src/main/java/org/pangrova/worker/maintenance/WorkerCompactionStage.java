package org.pangrova.worker.maintenance;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.catalog.NativeLanceRewriteLease;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;

/**
 * Stage-only Worker operation over an independently admitted connector and resource lease.
 * It never publishes a table or certifies physical Worker drain.
 */
@Experimental
public final class WorkerCompactionStage {

    private WorkerCompactionStage() {}

    /**
     * Executes the exact admitted group, retaining the connector authority until all stage
     * resources have closed. Durable settlement remains the Coordinator authority's job.
     */
    public static CompactionStage.Receipt execute(TaskRequest request, CompactionWorkerResources resources) {
        Objects.requireNonNull(resources, "resources");
        CanonicalTaskRequests.validateForAdmission(request);
        var work = CompactionStageCodec.decodeTask(request);
        if (!resources.supports(request, work)) {
            throw new IllegalStateException("No qualified compaction resource owner");
        }
        try (var lease = Objects.requireNonNull(resources.open(request, work), "stage lease")) {
            if (lease.nativeSortBudget().isPresent() || (lease instanceof NativeLanceRewriteLease rewrite
                    && rewrite.nativeRewriteBudget().isPresent())) {
                throw new UnsupportedOperationException("Native compaction requires the original Worker backend");
            }
            return executeLeased(work, lease, () -> {});
        }
    }

    /** Executes only the already leased stage; its actual owner retains the lease until joined close. */
    static CompactionStage.Receipt executeLeased(CompactionStageCodec.Work work, CompactionWorkerResources.Lease lease,
            Runnable requireExecution) {
        Runnable requireActive = () -> {
            requireExecution.run();
            lease.requireActive();
        };
        requireActive.run();
        var receipt = Objects.requireNonNull(lease.stage(work.attempt(), requireActive), "stage receipt");
        requireActive.run();
        var budget = work.attempt().plan().budget();
        if (!receipt.identity().equals(work.attempt().identity())
                || receipt.outputFiles() > budget.maxOutputFilesPerGroup()
                || receipt.outputBytes() > budget.maxOutputBytesPerGroup()) {
            throw new IllegalStateException("Compaction stage receipt differs from its admitted group or budget");
        }
        return receipt;
    }

    /** Builds a stage-only report after the scoped execution has returned and released its stage resources. */
    public static org.pangrova.protocol.v2.TaskReport executeReport(
            TaskRequest request, CompactionWorkerResources resources) {
        return CompactionStageCodec.stageReport(request, execute(request, resources));
    }

}
