package org.pangrova.coordinator.scheduler.placement;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.scheduler.placement.WorkerCapabilityMatcher;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.ToDoubleFunction;
import java.util.function.ToIntFunction;

/** Compares placement work on already admitted Workers before applying cache or scheduler preferences. */
public final class WorkerPlacementWork {
    private WorkerPlacementWork() {}

    /** Keeps only the least loaded Workers that support the exact task bindings. */
    public static List<WorkerInfo> leastLoaded(List<WorkerInfo> eligible, List<OperatorBinding> bindings,
            long work, Map<WorkerExecutionIdentity, Double> windowWork, ToIntFunction<WorkerInfo> localLoad) {
        return leastProjected(eligible, bindings, worker -> effectiveLoad(worker, localLoad) * (double) work
                + windowWork.getOrDefault(worker.workerExecutionIdentity(), 0.0));
    }

    /**
     * Ranks zero-source-work tasks by actual outstanding and not-yet-issued cohort assignments.
     * Local placement already covers any overlapping heartbeat count; do not add it again.
     */
    public static List<WorkerInfo> leastLoadedCohort(List<WorkerInfo> eligible, List<OperatorBinding> bindings,
            Map<WorkerExecutionIdentity, Integer> assignedTasks, ToIntFunction<WorkerInfo> localLoad) {
        return leastProjected(eligible, bindings, worker -> (long) effectiveLoad(worker, localLoad)
                + assignedTasks.getOrDefault(worker.workerExecutionIdentity(), 0));
    }

    private static int effectiveLoad(WorkerInfo worker, ToIntFunction<WorkerInfo> localLoad) {
        return Math.max(worker.inFlightTaskCount(), localLoad.applyAsInt(worker));
    }

    private static List<WorkerInfo> leastProjected(List<WorkerInfo> eligible, List<OperatorBinding> bindings,
            ToDoubleFunction<WorkerInfo> projectedLoad) {
        var leastLoaded = new ArrayList<WorkerInfo>();
        double minimum = Double.POSITIVE_INFINITY;
        for (var worker : eligible) {
            if (bindings != null && !bindings.isEmpty()
                    && !WorkerCapabilityMatcher.supports(worker.capabilityInventory(), bindings)) {
                continue;
            }
            double projected = projectedLoad.applyAsDouble(worker);
            if (projected < minimum) {
                leastLoaded.clear();
                minimum = projected;
            }
            if (projected == minimum) {
                leastLoaded.add(worker);
            }
        }
        return leastLoaded;
    }
}
