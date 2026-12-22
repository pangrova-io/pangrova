package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.OfficialIndexWorkerEnrollment;
import org.pangrova.coordinator.query.execution.dispatch.dag.NativeReadReceiptPorts.OfficialQualificationResolver;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.LanceOfficialIndexQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Independent signed exact index role enrollment for already registered original Workers. */
@Internal
public record TrustedOfficialIndexCoordinatorRelease(List<WorkerRole> workers,
        Optional<OfficialQualificationResolver> originalReadOwner) {
    public TrustedOfficialIndexCoordinatorRelease {
        workers = List.copyOf(workers);
        Objects.requireNonNull(originalReadOwner);
        if (workers.isEmpty()) throw new IllegalArgumentException("Expected explicit registered index roles");
    }

    /** Evidence and the exact already registered process supplied by the independent deployment owner. */
    public record WorkerRole(WorkerInfo worker, TrustedReleaseEvidence.VerifiedRole acceptance) {
        public WorkerRole {
            Objects.requireNonNull(worker);
            Objects.requireNonNull(acceptance);
        }
    }

    private record WorkerRoleKey(String workerId, LanceIndexQualificationRole role) {}

    List<OfficialIndexWorkerEnrollment> enrollments() {
        var first = workers.get(0).acceptance();
        var roles = new ArrayList<OfficialIndexWorkerEnrollment>();
        var seen = new HashSet<WorkerRoleKey>();
        for (var worker : workers) {
            var proof = worker.acceptance();
            if (!first.acceptance().release().equals(proof.acceptance().release())
                    || !Sha256Digests.equalSha256(first.observedArtifacts().coordinatorSha256(),
                            proof.observedArtifacts().coordinatorSha256())) {
                throw new IllegalArgumentException("Index roles require the same observed Coordinator release");
            }
            var acceptance = proof.acceptance();
            var role = switch (acceptance.role()) {
                case OFFICIAL_INDEX_BUILD -> LanceIndexQualificationRole.BUILD;
                case OFFICIAL_INDEX_INDEPENDENT_OBSERVE -> LanceIndexQualificationRole.INDEPENDENT_OBSERVE;
                case OFFICIAL_INDEX_SELECTED_READ -> LanceIndexQualificationRole.SELECTED_READ;
                default -> throw new IllegalArgumentException(
                        "Expected independent original official index acceptance");
            };
            if (!seen.add(new WorkerRoleKey(worker.worker().workerId(), role))) {
                throw new IllegalArgumentException("Duplicate original registered index role");
            }
            var profiles = org.pangrova.server.bootstrap.VerifiedDatasetDeployment.searchProfiles(proof,
                    worker.worker().workerId());
            roles.add(new OfficialIndexWorkerEnrollment(worker.worker(),
                    LanceOfficialIndexQualification.fromCanonicalCohorts(role, profiles,
                            acceptance.acceptanceSha256(), proof.observedArtifacts().inventorySha256())));
        }
        if (originalReadOwner.isPresent() != roles.stream().anyMatch(enrollment ->
                enrollment.qualification().role() == LanceIndexQualificationRole.SELECTED_READ)) {
            throw new IllegalArgumentException("Original selected read requires its independent role and pin owner");
        }
        requireIndependentPublicationPairs(roles);
        return List.copyOf(roles);
    }

    private static void requireIndependentPublicationPairs(List<OfficialIndexWorkerEnrollment> roles) {
        for (var enrolled : roles) {
            var role = enrolled.qualification().role();
            if (role == LanceIndexQualificationRole.SELECTED_READ) continue;
            var counterpart = role == LanceIndexQualificationRole.BUILD
                    ? LanceIndexQualificationRole.INDEPENDENT_OBSERVE
                    : LanceIndexQualificationRole.BUILD;
            for (var spec : enrolled.qualification().profiles()) {
                if (roles.stream().noneMatch(other -> other.qualification().role() == counterpart
                        && other.qualification().supports(spec) && distinctProcesses(enrolled, other))) {
                    throw new IllegalArgumentException("Official index publication needs independent exact role pair");
                }
            }
        }
    }

    private static boolean distinctProcesses(OfficialIndexWorkerEnrollment left,
            OfficialIndexWorkerEnrollment right) {
        return !left.worker().workerId().equals(right.worker().workerId())
                && !left.worker().workerExecutionIdentity().equals(right.worker().workerExecutionIdentity());
    }
}
