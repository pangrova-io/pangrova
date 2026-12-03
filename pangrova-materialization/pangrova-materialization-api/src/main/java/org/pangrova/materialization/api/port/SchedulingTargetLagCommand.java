package org.pangrova.materialization.api.port;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.exception.MaterializationException;

import static org.pangrova.common.validation.Preconditions.requireNonNullField;

/** An exact, replayable request to change freshness without publishing a generation. */
@Experimental
public record SchedulingTargetLagCommand(
        MaterializationId object,
        IncarnationId incarnation,
        TargetLag targetLag,
        Principal requester,
        CommandId commandId) implements SchedulingControlCommand {

    public SchedulingTargetLagCommand {
        requireNonNullField(object, "object");
        requireNonNullField(incarnation, "incarnation");
        requireNonNullField(targetLag, "targetLag");
        requireNonNullField(requester, "requester");
        requireNonNullField(commandId, "commandId");
    }

    @Override
    public Transition decide(MaterializationObject current, Schedule schedule, Instant now) {
        requireIdentity(current);
        if (!object.equals(schedule.object())) {
            throw new IllegalArgumentException("schedule belongs to another materialization");
        }
        if (current.state() == ObjectState.DROPPING || current.state() == ObjectState.DROPPED) {
            throw MaterializationException.invalidStateTransition(
                    "materialization " + object.canonicalName() + " is " + current.state().stateName());
        }
        return new Transition(current, schedule.changeTargetLag(targetLag, now));
    }

    @Override
    public MaterializationEvent event(Principal effective, Instant occurredAt) {
        return new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.OBJECT_ALTERED,
                object, Optional.of(commandId), Optional.empty(), Optional.empty(), Optional.empty(),
                requester, effective, "target lag set to " + targetLag.value(), occurredAt);
    }
}
