package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.protocol.catalog.LanceFinalizationQualification;
import org.pangrova.protocol.catalog.LanceRecordedPlanningQualification;
import org.pangrova.coordinator.query.statement.LanceCompactionPeerIdentity;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Resolves explicit, immutable release inputs before any Coordinator listener starts. */
record LanceCoordinatorRoleEvidence(TrustedLanceRecordedPlanningCoordinatorRelease planning,
        TrustedLanceFinalizationCoordinatorRelease finalization) {
    private static final int MAX_PEERS = 64;

    /** Separately provisioned binding and exact TLS leaf; never relies on a heartbeat to establish trust. */
    record Peer(TrustedReleaseRole role, LanceCompactionPeerIdentity worker, String tlsLeafSha256) {
        Peer {
            Objects.requireNonNull(role);
            Objects.requireNonNull(worker);
            Sha256Digests.requireSha256(tlsLeafSha256, "independently observed Lance Worker leaf");
        }
    }

    static <T> List<T> boundedPeers(List<T> peers) {
        if (peers.isEmpty() || peers.size() > MAX_PEERS) {
            throw new IllegalArgumentException("Lance Coordinator needs a bounded list of enrolled peers");
        }
        return List.copyOf(peers);
    }

    static LanceCoordinatorRoleEvidence load(Path key, Path release, Path runningCoordinator, List<Peer> peers)
            throws IOException, GeneralSecurityException {
        var provisioned = boundedPeers(peers);
        var proofs = VerifiedRoleDeployment.verifiedLanceCompaction(key, release, runningCoordinator);
        requireOneProvider(proofs);
        var planners = new ArrayList<TrustedLanceRecordedPlanningCoordinatorRelease.WorkerRelease>();
        var finalizers = new ArrayList<TrustedLanceFinalizationCoordinatorRelease.WorkerRelease>();
        for (var peer : provisioned) {
            var proof = proofs.get(peer.role());
            if (proof == null || !Sha256Digests.equalSha256(peer.worker().nativeInventorySha256(),
                    proof.observedArtifacts().inventorySha256())) {
                throw new GeneralSecurityException("Lance Worker role differs from independently accepted evidence");
            }
            switch (peer.role()) {
                case LANCE_COMPACT_RECORDED_PLANNER -> planners.add(
                        new TrustedLanceRecordedPlanningCoordinatorRelease.WorkerRelease(
                                peer.worker(), proof, peer.tlsLeafSha256()));
                case LANCE_COMPACT_FINAL_PRODUCER, LANCE_COMPACT_FINAL_OBSERVER -> finalizers.add(
                        new TrustedLanceFinalizationCoordinatorRelease.WorkerRelease(
                                peer.worker(), proof, peer.tlsLeafSha256()));
                default -> throw new IllegalArgumentException("Unexpected Lance Coordinator peer role");
            }
        }
        return new LanceCoordinatorRoleEvidence(new TrustedLanceRecordedPlanningCoordinatorRelease(planners),
                new TrustedLanceFinalizationCoordinatorRelease(finalizers));
    }

    static StorageType provider(TrustedLanceRecordedPlanningCoordinatorRelease planning,
            TrustedLanceFinalizationCoordinatorRelease finalization) {
        var first = planning.workers().get(0).verified().acceptance();
        var provider = LanceRecordedPlanningQualification.verifiedProvider(first.cohorts());
        if (planning.workers().stream().anyMatch(worker -> provider
                != LanceRecordedPlanningQualification.verifiedProvider(worker.verified().acceptance().cohorts()))) {
            throw new IllegalArgumentException("Lance maintenance roles must qualify the same storage provider");
        }
        requireFinalizerCohort(provider, finalization.workers().stream()
                .map(TrustedLanceFinalizationCoordinatorRelease.WorkerRelease::verified).toList());
        return provider;
    }

    boolean indexed() {
        return TrustedLanceFinalizationCoordinatorRelease.project(finalization.workers().get(0).verified()).indexed();
    }

    private static void requireOneProvider(java.util.Map<TrustedReleaseRole, VerifiedRole> proofs) {
        var planner = proofs.get(TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER);
        var producer = proofs.get(TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER);
        var observer = proofs.get(TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER);
        if (planner == null || producer == null || observer == null) {
            throw new IllegalArgumentException("Lance maintenance requires independent planner, producer and observer");
        }
        StorageType provider = LanceRecordedPlanningQualification.verifiedProvider(planner.acceptance().cohorts());
        requireFinalizerCohort(provider, List.of(producer, observer));
    }

    private static void requireFinalizerCohort(StorageType provider, List<VerifiedRole> proofs) {
        List<LanceFinalizationQualification> finalizers = proofs.stream()
                .map(TrustedLanceFinalizationCoordinatorRelease::project).toList();
        if (finalizers.stream().anyMatch(role -> role.provider() != provider)) {
            throw new IllegalArgumentException("Lance maintenance roles must qualify the same storage provider");
        }
        boolean indexed = finalizers.get(0).indexed();
        if (finalizers.stream().anyMatch(role -> role.indexed() != indexed)) {
            throw new IllegalArgumentException("Lance producer and observer must qualify the same finalization cohort");
        }
    }
}
