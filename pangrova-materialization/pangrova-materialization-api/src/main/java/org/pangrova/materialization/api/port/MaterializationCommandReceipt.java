package org.pangrova.materialization.api.port;

import java.util.Optional;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.exception.MaterializationException;

/** One existing tenant command receipt, either an admitted attempt or an exact no-work completion. */
@Experimental
public sealed interface MaterializationCommandReceipt permits AttemptCommandReceipt, UnchangedCommandReceipt {
    CommandId commandId();
    MaterializationId object();
    IncarnationId incarnation();
    Principal requesting();
    Optional<AttemptCommandIntent> intent();

    /** Requires the same logical identity, incarnation and requester. */
    default void requireScope(MaterializationObject header, Principal requester) {
        if (!object().equals(header.id()) || !incarnation().equals(header.incarnation())
                || !requesting().equals(requester)) {
            throw MaterializationException.requestRejected("command belongs to another materialization scope");
        }
    }

    /** Requires identical requested semantics, not just the same command key. */
    default void requireInvocation(AttemptCommandIntent submitted) {
        if (intent().isEmpty() || !intent().orElseThrow().equals(submitted)) {
            throw MaterializationException.requestRejected("command has a different or unknown original intent");
        }
    }
}
