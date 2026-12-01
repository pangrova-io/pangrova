package org.pangrova.materialization.usecase;

import java.util.Optional;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.identity.StrategyId;

/**
 * Command that changes the refresh mode and follows it with a full publication.
 *
 * <p>The configuration and full publication advance the same head revision
 * atomically. An unchanged configuration uses a durable existing-generation
 * receipt without an attempt.</p>
 *
 * @param object target object
 * @param requester principal issuing the command
 * @param mode new refresh mode
 * @param strategy pinned incremental strategy; empty means automatic
 * @param commandId idempotency key
 */
public record SetRefreshMode(
        MaterializationId object,
        Principal requester,
        RefreshMode mode,
        Optional<StrategyId> strategy,
        CommandId commandId) {

    public SetRefreshMode {
        if (object == null || requester == null || mode == null || commandId == null) {
            throw new IllegalArgumentException(
                    "object, requester, refresh mode, and command id are required");
        }
        strategy = strategy == null ? Optional.empty() : strategy;
        if (mode == RefreshMode.FULL && strategy.isPresent()) {
            throw new IllegalArgumentException(
                    "FULL refresh mode cannot carry an incremental strategy");
        }
    }
}
