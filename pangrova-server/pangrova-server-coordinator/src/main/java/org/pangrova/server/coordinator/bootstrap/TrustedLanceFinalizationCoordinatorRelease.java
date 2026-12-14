package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.query.statement.LanceFinalizationPeerEnrollments;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.query.statement.LanceCompactionPeerIdentity;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/** Independently verified same-artifact enrollments; never derived from a Worker heartbeat or install flag. */
@Internal
public record TrustedLanceFinalizationCoordinatorRelease(List<WorkerRelease> workers) {
    public record WorkerRelease(LanceCompactionPeerIdentity registered, TrustedReleaseEvidence.VerifiedRole verified,
            String independentlyObservedLeafSha256) {
        public WorkerRelease(WorkerInfo registered, TrustedReleaseEvidence.VerifiedRole verified,
                String independentlyObservedLeafSha256) {
            this(LanceCompactionPeerIdentity.from(registered), verified, independentlyObservedLeafSha256);
        }
        public WorkerRelease {
            Objects.requireNonNull(registered);
            Objects.requireNonNull(verified);
            Sha256Digests.requireSha256(independentlyObservedLeafSha256, "original registered Worker certificate");
        }
    }

    public TrustedLanceFinalizationCoordinatorRelease {
        workers = List.copyOf(workers);
        if (workers.size() < 2) throw new IllegalArgumentException("Expected both independent Lance Worker roles");
        var first = workers.get(0).verified();
        var ids = new HashSet<String>();
        var pins = new HashSet<String>();
        var producer = false;
        var observer = false;
        for (var worker : workers) {
            requireSameRelease(first, worker.verified());
            if (!ids.add(worker.registered().workerId()) || !pins.add(worker.independentlyObservedLeafSha256())) {
                throw new IllegalArgumentException("Lance finalization requires distinct enrolled Worker identities");
            }
            var role = project(worker.verified()).role();
            producer |= role == LanceFinalizationRole.PRODUCER;
            observer |= role == LanceFinalizationRole.OBSERVER;
        }
        if (!producer || !observer) throw new IllegalArgumentException("Expected both independent Lance Worker roles");
    }

    /** Installs an exact reference to the existing live registered Worker set. */
    public LanceFinalizationPeerEnrollments bind(Supplier<List<WorkerInfo>> current) {
        return new LanceFinalizationPeerEnrollments(workers.stream().map(worker ->
                new LanceFinalizationPeerEnrollments.Enrollment(worker.registered(), project(worker.verified()),
                        worker.independentlyObservedLeafSha256())).toList(), current);
    }

    private static LanceFinalizationQualification project(TrustedReleaseEvidence.VerifiedRole proof) {
        var acceptance = proof.acceptance();
        var role = switch (acceptance.role()) {
            case LANCE_COMPACT_FINAL_PRODUCER -> LanceFinalizationRole.PRODUCER;
            case LANCE_COMPACT_FINAL_OBSERVER -> LanceFinalizationRole.OBSERVER;
            default -> throw new IllegalArgumentException("Expected original Lance finalization release evidence");
        };
        return LanceFinalizationQualification.fromVerifiedCohorts(role, acceptance.cohorts(),
                acceptance.acceptanceSha256(), proof.observedArtifacts().inventorySha256());
    }

    private static void requireSameRelease(TrustedReleaseEvidence.VerifiedRole first,
            TrustedReleaseEvidence.VerifiedRole next) {
        if (!first.acceptance().release().equals(next.acceptance().release())
                || !first.observedArtifacts().equals(next.observedArtifacts())) {
            throw new IllegalArgumentException("Finalization requires one independently observed installed release");
        }
    }
}
