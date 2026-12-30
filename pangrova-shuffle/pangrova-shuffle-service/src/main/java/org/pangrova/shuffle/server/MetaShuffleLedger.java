package org.pangrova.shuffle.server;

import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;

/** Authenticated allocation cut. A publish always consumes exactly the cut returned by the owning ledger. */
interface MetaShuffleLedger {
    record Snapshot(Allocation allocation, long revision, long nowMs, long ownerExpiresMs, byte[] batches,
            long proofRevision) {
        public Snapshot(Allocation allocation, long revision, long nowMs, long ownerExpiresMs, byte[] batches) {
            this(allocation, revision, nowMs, ownerExpiresMs, batches, 0);
        }

        public Snapshot {
            batches = batches.clone();
        }

        @Override
        public byte[] batches() {
            return batches.clone();
        }
    }

    Snapshot read(String shuffleId);

    Snapshot readProducer(String shuffleId, TaskAttemptId task);

    Snapshot readOriginal(String shuffleId, ExecutionOwnerIdentity observingOwner);

    /** Includes retiring allocations. A deleted allocation has no reservation to settle. */
    Snapshot readRetiring(String shuffleId);

    /** Only a positive terminal handoff permits exact object reclamation. */
    Snapshot readRetired(String shuffleId);

    /** Check the revision, original authorization and absolute expiry again at commit. */
    void commit(Snapshot expected, byte[] batches, boolean metadataChanged, boolean finalized, long validUntilMs);

    /** Exact reservation settlement only. Cannot advance a winner, batch frontier or publication. */
    void settle(Snapshot expected, byte[] batches);
}
