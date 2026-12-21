package org.pangrova.shuffle.api.coordinator;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShufflePublication;
import org.pangrova.shuffle.api.ShuffleRegistration;

/** Installs the authoritative journal for a durable execution and detaches its volatile pass on failure. */
@Experimental(reason = "Durable exchange recovery")
public interface RecoverableShuffleControl {
    /** Installs the execution journal before the first registration or recovery RPC. */
    void bindDurableEvidence(String executionId, ShuffleLifecycleEvidence journal);

    /** Unsubscribes the exact original observer without changing allocations or task authority. */
    void releaseEvidence(String executionId, ShuffleLifecycleEvidence journal);

    /** Observes original immutable publication without performing provider registration, adoption, or finalization. */
    ShuffleCommitReceipt observeFinalized(ShufflePublication original, ShuffleRegistration registration,
            ShuffleLifecycleEvidence.Allocation allocation, ShuffleExecutionOwner previous,
            ShuffleExecutionOwner current);

    /** Decodes only canonical credential-free routes for an immutable original allocation. */
    RecoveredShuffleRoutes originalReadRoutes(ShuffleLifecycleEvidence.Allocation allocation, int partitions);

    /** Discards local state for the specified owner while preserving the recoverable backend allocation. */
    void detachDurableControl(String executionId, ShuffleExecutionOwner expectedOwner);
}
