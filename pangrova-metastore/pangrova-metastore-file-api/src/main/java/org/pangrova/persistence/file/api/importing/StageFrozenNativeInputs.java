package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenExactIntent;
import org.pangrova.persistence.file.api.importing.StageImportStore.FrozenNativeClaim;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Optional;
import java.util.UUID;

/** Only original input and native writer placement. It is not a child admission, commit or GC capability. */
@Experimental
public interface StageFrozenNativeInputs extends StageFrozenReads {
    static StageFrozenNativeInputs nativeInputs(StageImportPublication publication) {
        if (publication instanceof StageFrozenNativeInputs inputs) return inputs;
        throw new IllegalStateException("Qualified original Stage native input authority is not installed");
    }

    FrozenExactIntent requireCurrentFrozenWrite(UUID id, String hash, UserIdentity actor, ExecutionAnchor owner);
    FrozenNativeClaim claimFrozenNativeWrite(UUID id, String hash, FrozenNativeClaim claim,
            UserIdentity actor, ExecutionAnchor owner);
    Optional<FrozenNativeClaim> observeFrozenNativeClaim(UUID id, String hash, UserIdentity actor,
            ExecutionAnchor owner);
    /** Returns true only for the caller whose original transition first permitted outbound SQL. */
    boolean authorizeFrozenNativeDispatch(UUID id, String hash, FrozenNativeClaim claim,
            UserIdentity actor, ExecutionAnchor owner);
    FrozenExactIntent requireAuthorizedFrozenWrite(UUID id, String hash, UserIdentity actor, ExecutionAnchor owner);
    FrozenExactIntent requireStartedFrozenWrite(UUID id, String hash, UserIdentity actor, ExecutionAnchor owner);
}
