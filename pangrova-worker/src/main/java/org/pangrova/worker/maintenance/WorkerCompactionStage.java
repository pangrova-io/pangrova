package org.pangrova.worker.maintenance;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalTaskRequests;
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
    public static CompactionStage.Receipt execute(TaskRequest request, Resources resources) {
        Objects.requireNonNull(resources, "resources");
        CanonicalTaskRequests.validateForAdmission(request);
        var work = CompactionStageCodec.decodeTask(request);
        try (var lease = Objects.requireNonNull(resources.open(request, work), "stage lease")) {
            lease.requireActive();
            var receipt = Objects.requireNonNull(
                    lease.stage(work.attempt(), lease::requireActive), "stage receipt");
            lease.requireActive();
            var budget = work.attempt().plan().budget();
            if (!receipt.identity().equals(work.attempt().identity())
                    || receipt.outputFiles() > budget.maxOutputFilesPerGroup()
                    || receipt.outputBytes() > budget.maxOutputBytesPerGroup()) {
                throw new IllegalStateException("Compaction stage receipt differs from its admitted group or budget");
            }
            return receipt;
        }
    }

    /** Builds a stage-only report after the scoped execution has returned and released its stage resources. */
    public static org.pangrova.protocol.v2.TaskReport executeReport(TaskRequest request, Resources resources) {
        return CompactionStageCodec.stageReport(request, execute(request, resources));
    }

    /** Resolves Worker-local catalog, maintenance fence and resource admission for the exact task. */
    @FunctionalInterface
    public interface Resources {
        Lease open(TaskRequest request, CompactionStageCodec.Work work);
    }

    /** Scoped stage-only connector authority; owns joined connector resources, not publication. */
    public interface Lease extends AutoCloseable {
        void requireActive();

        CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive);

        @Override
        void close();
    }
}
