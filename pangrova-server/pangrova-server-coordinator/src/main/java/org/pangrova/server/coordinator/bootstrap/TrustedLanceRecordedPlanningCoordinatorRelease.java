package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningPeers;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.query.statement.LanceCompactionWorkerBinding;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/** Connects independent planner acceptance to the existing Coordinator registration, never to a request flag. */
@Internal
public record TrustedLanceRecordedPlanningCoordinatorRelease(List<WorkerRelease> workers) {
    public record WorkerRelease(LanceCompactionWorkerBinding registered, TrustedReleaseEvidence.VerifiedRole verified,
            String independentlyObservedLeafSha256) {
        public WorkerRelease(WorkerInfo registered, TrustedReleaseEvidence.VerifiedRole verified,
                String independentlyObservedLeafSha256) {
            this(LanceCompactionWorkerBinding.from(registered), verified, independentlyObservedLeafSha256);
        }
        public WorkerRelease {
            Objects.requireNonNull(registered);
            Objects.requireNonNull(verified);
            Sha256Digests.requireSha256(independentlyObservedLeafSha256, "original planner TLS leaf");
            var acceptance = verified.acceptance();
            if (acceptance.role() != TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER) {
                throw new IllegalArgumentException("Expected separately verified Lance planning evidence");
            }
        }

        private LanceRecordedPlanningPeers.Enrollment enrollment() {
            var acceptance = verified.acceptance();
            var qualification = LanceRecordedPlanningQualification.fromVerifiedCohorts(acceptance.cohorts(),
                    acceptance.acceptanceSha256(), verified.observedArtifacts().inventorySha256());
            return new LanceRecordedPlanningPeers.Enrollment(registered, qualification,
                    independentlyObservedLeafSha256);
        }
    }

    public TrustedLanceRecordedPlanningCoordinatorRelease {
        workers = List.copyOf(workers);
        if (workers.isEmpty()) throw new IllegalArgumentException("No verified Lance recorded planners");
        var first = workers.get(0).verified();
        var ids = new HashSet<String>();
        var pins = new HashSet<String>();
        for (var worker : workers) {
            var enrollment = worker.enrollment();
            var verified = worker.verified();
            if (!first.acceptance().release().equals(verified.acceptance().release())
                    || !first.observedArtifacts().equals(verified.observedArtifacts())
                    || !ids.add(enrollment.worker().workerId()) || !pins.add(enrollment.leafSha256())) {
                throw new IllegalArgumentException(
                        "Planning requires unique Workers on one independently verified release");
            }
        }
    }

    /** Offers planning only to an already admitted Worker in the original scheduler registry. */
    public LanceRecordedPlanningPeers bind(Supplier<List<WorkerInfo>> current) {
        return new LanceRecordedPlanningPeers(workers.stream().map(WorkerRelease::enrollment).toList(), current);
    }
}
