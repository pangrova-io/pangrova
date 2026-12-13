package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.scheduler.api.enums.HealthState;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/** Exact independent planning enrollment. Does not select, register, or authorize an execution. */
@Internal
public final class LanceRecordedPlanningPeers {
    /** Trusted release pins the registration, inventory and independently observed private TLS leaf. */
    public record Enrollment(WorkerInfo worker, LanceRecordedPlanningQualification qualification, String leafSha256) {
        public Enrollment {
            Objects.requireNonNull(worker);
            Objects.requireNonNull(qualification);
            Sha256Digests.requireSha256(leafSha256, "Lance recorded planner enrolled TLS leaf");
            if (worker.workerExecutionIdentity() == null || worker.copyTaskTlsPort() <= 0) {
                throw new IllegalArgumentException("Lance recorded planner needs an enrolled private Worker");
            }
            qualification.requireInventory(worker.capabilityInventory());
        }
    }

    private final Map<String, Enrollment> registered;
    private final Supplier<List<WorkerInfo>> live;

    /** Keeps the verified immutable enrollment separate from the active scheduler registry. */
    public LanceRecordedPlanningPeers(List<Enrollment> enrolled, Supplier<List<WorkerInfo>> live) {
        this.live = Objects.requireNonNull(live);
        var map = new HashMap<String, Enrollment>();
        for (var entry : enrolled) {
            if (map.putIfAbsent(entry.worker().workerId(), entry) != null) {
                throw new IllegalArgumentException("Duplicate Lance recorded planner enrollment");
            }
        }
        this.registered = Map.copyOf(map);
    }

    /** Exact enrolled identity and resources; eligibility alone does not authorize a planning task. */
    public boolean qualifies(WorkerInfo candidate) {
        var exact = registered.get(candidate.workerId());
        return exact != null && sameWorker(exact.worker(), candidate);
    }

    /** Builds a target only for the existing admitted Worker, never another member of the compatible cohort. */
    public LanceRecordedPlanningClient.OriginalPlanner requireOriginal(WorkerInfo admitted) {
        var exact = registered.get(admitted.workerId());
        if (exact == null || !sameWorker(exact.worker(), admitted)) {
            throw new IllegalStateException("Original admitted Worker has no matching recorded planning enrollment");
        }
        Runnable current = () -> {
            var sameId = live.get().stream().filter(w -> w.workerId().equals(admitted.workerId())).toList();
            if (sameId.size() != 1 || !sameWorker(admitted, sameId.get(0))) {
                throw new IllegalStateException("Original Lance recorded planner is not the active Worker");
            }
        };
        current.run();
        try {
            var endpoint = new URI("https", null, admitted.host(), admitted.copyTaskTlsPort(),
                    LanceRecordedPlanningCommand.PATH, null, null);
            return new LanceRecordedPlanningClient.OriginalPlanner(endpoint, exact.leafSha256(), admitted.workerId(),
                    admitted.workerExecutionIdentity(), admitted.httpPort(), current);
        } catch (URISyntaxException failure) {
            throw new IllegalStateException("Original Lance Worker has no valid private endpoint", failure);
        }
    }

    private static boolean sameWorker(WorkerInfo expected, WorkerInfo actual) {
        return actual.healthState() == HealthState.ACTIVE
                && expected.workerExecutionIdentity().equals(actual.workerExecutionIdentity())
                && expected.host().equals(actual.host()) && expected.httpPort() == actual.httpPort()
                && expected.copyTaskTlsPort() == actual.copyTaskTlsPort()
                && expected.capabilityInventory().equals(actual.capabilityInventory());
    }
}
