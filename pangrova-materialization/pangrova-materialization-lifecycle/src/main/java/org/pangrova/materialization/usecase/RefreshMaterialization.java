package org.pangrova.materialization.usecase;

import java.util.Optional;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.enums.TriggerKind;

/**
 * Command that recomputes an object into an isolated candidate and publishes it.
 *
 * <p>Planning and execution session properties are read from the persisted
 * definition revision: a refresh may never rebind the definition.</p>
 *
 * @param object target object
 * @param requester principal issuing the refresh
 * @param trigger attempt origin
 * @param commandId idempotency key
 * @param scheduleClaim exact original scheduler claim, only for scheduled refresh
 */
public record RefreshMaterialization(
        MaterializationId object,
        Principal requester,
        TriggerKind trigger,
        CommandId commandId,
        Optional<ScheduleClaim> scheduleClaim) {

    public RefreshMaterialization {
        if (object == null || requester == null || trigger == null || commandId == null || scheduleClaim == null) {
            throw new IllegalArgumentException("object, requester, trigger, command id, and claim are required");
        }
        if ((trigger == TriggerKind.SCHEDULED) != scheduleClaim.isPresent()) {
            throw new IllegalArgumentException("only scheduled refresh requires an exact schedule claim");
        }
        scheduleClaim.ifPresent(claim -> {
            if (!object.equals(claim.object()) || !commandId.equals(claim.commandId())) {
                throw new IllegalArgumentException("schedule claim does not match the requested refresh");
            }
        });
    }
}
