package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;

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
    public record Enrollment(LanceCompactionPeerIdentity worker, LanceRecordedPlanningQualification qualification,
            String leafSha256) {
        public Enrollment(WorkerInfo worker, LanceRecordedPlanningQualification qualification, String leafSha256) {
            this(LanceCompactionPeerIdentity.from(worker), qualification, leafSha256);
        }
        public Enrollment {
            Objects.requireNonNull(worker);
            Objects.requireNonNull(qualification);
            Sha256Digests.requireSha256(leafSha256, "Lance recorded planner enrolled TLS leaf");
            if (!Sha256Digests.equalSha256(worker.nativeInventorySha256(), qualification.nativeInventorySha256())) {
                throw new IllegalArgumentException("Lance planner enrollment differs from its accepted inventory");
            }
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
        return exact != null && exact.worker().matches(candidate);
    }

    /** An independent planner cohort never authorizes a different storage provider. */
    public boolean qualifiesFor(WorkerInfo candidate, String originalLocation) {
        var exact = registered.get(candidate.workerId());
        return exact != null && exact.worker().matches(candidate)
                && exact.qualification().provider() == StorageObjectScope.requireRemoteProvider(originalLocation);
    }

    /** Builds a target only for the existing admitted Worker, never another member of the compatible cohort. */
    public LanceRecordedPlanningClient.OriginalPlanner requireOriginal(WorkerInfo admitted) {
        var exact = registered.get(admitted.workerId());
        if (exact == null || !exact.worker().matches(admitted)) {
            throw new IllegalStateException("Original admitted Worker has no matching recorded planning enrollment");
        }
        Runnable current = () -> {
            var sameId = live.get().stream().filter(w -> w.workerId().equals(admitted.workerId())).toList();
            if (sameId.size() != 1 || !exact.worker().matches(sameId.get(0))) {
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

}
