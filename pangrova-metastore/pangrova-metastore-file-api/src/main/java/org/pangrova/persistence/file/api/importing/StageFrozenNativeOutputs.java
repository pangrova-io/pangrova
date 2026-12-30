package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.file.api.importing.StageImportStore.SnapshotPublication;
import org.pangrova.persistence.file.api.importing.StageImportStore.State;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Optional;
import java.util.UUID;

/** Settlement of the one Native append. A successful read or an expected projection is not an output receipt. */
@Experimental
public interface StageFrozenNativeOutputs extends StageFrozenNativeInputs {
    static StageFrozenNativeOutputs nativeOutputs(StageImportPublication publication) {
        if (publication instanceof StageFrozenNativeOutputs outputs) return outputs;
        throw new IllegalStateException("Original Native Stage publication authority is not installed");
    }

    Optional<SnapshotPublication> observeCommittedFrozenWrite(UUID id, String hash, UserIdentity actor,
            ExecutionAnchor owner);
    State publishFrozenWrite(UUID id, String hash, SnapshotPublication publication, UserIdentity actor,
            ExecutionAnchor owner);
}
