package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.storage.FrozenStageReadQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.ownership.WorkerFrozenStageReadDeployment;

import java.util.Objects;

/** Explicit startup bridge for this role only. Loading ordinary FILE preparation does not install it. */
@Internal
public final class TrustedFrozenStageReadWorkerRelease {
    private TrustedFrozenStageReadWorkerRelease() {}

    /** Both roles share the same installed Worker and scope, but their reports must be independent. */
    public record Enrollment(TrustedReleaseEvidence.VerifiedRole preparation,
            TrustedReleaseEvidence.VerifiedRole read, WorkerFrozenStageReadDeployment.Factory factory,
            int maxConcurrent) {
        private static final int MAX_CONCURRENT_READS = 8;

        public Enrollment {
            var root = Objects.requireNonNull(preparation).exactStageBackendSha256();
            var readRoot = Objects.requireNonNull(read).frozenStageReadBackendSha256();
            Objects.requireNonNull(factory);
            if (!Sha256Digests.equalSha256(root, readRoot)
                    || !preparation.acceptance().release().equals(read.acceptance().release())
                    || !preparation.observedArtifacts().equals(read.observedArtifacts())
                    || Sha256Digests.equalSha256(preparation.acceptance().acceptanceSha256(),
                            read.acceptance().acceptanceSha256())) {
                throw new IllegalArgumentException(
                        "Frozen FILE Worker requires independent same-installation evidence");
            }
            if (maxConcurrent <= 0 || maxConcurrent > MAX_CONCURRENT_READS) {
                throw new IllegalArgumentException("Frozen FILE Worker requires bounded concurrency");
            }
        }

        /** Transfers the already qualified reader to the existing private Worker startup owner. */
        public void install(WorkerBootstrap bootstrap) {
            TrustedFrozenStageReadWorkerRelease.install(read, bootstrap, factory, maxConcurrent);
        }
    }

    /** Installs the independently signed proof and the original Worker-owned resources. */
    public static void install(TrustedReleaseEvidence.VerifiedRole verified, WorkerBootstrap bootstrap,
            WorkerFrozenStageReadDeployment.Factory factory, int maxConcurrent) {
        Objects.requireNonNull(verified);
        var proof = new FrozenStageReadQualification(verified.frozenStageReadBackendSha256(),
                verified.acceptance().acceptanceSha256(), verified.observedArtifacts().inventorySha256());
        bootstrap.installQualifiedFrozenStageRead(new WorkerFrozenStageReadDeployment(proof, factory, maxConcurrent));
    }
}
