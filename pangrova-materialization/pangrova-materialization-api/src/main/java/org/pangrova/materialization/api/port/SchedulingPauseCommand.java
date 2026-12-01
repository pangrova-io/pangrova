package org.pangrova.materialization.api.port;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.enums.MaterializationEventType;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.exception.MaterializationException;

import static org.pangrova.common.validation.Preconditions.requireNonNullField;

/** Exact explicit scheduling control, separate from an automatic scheduler suspension. */
public record SchedulingPauseCommand(
        MaterializationId object,
        IncarnationId incarnation,
        Action action,
        Principal requester,
        CommandId commandId) {

    public SchedulingPauseCommand {
        requireNonNullField(object, "object");
        requireNonNullField(incarnation, "incarnation");
        requireNonNullField(action, "action");
        requireNonNullField(requester, "requester");
        requireNonNullField(commandId, "commandId");
    }

    public enum Action { SUSPEND, RESUME }

    /** Rejects a replaced logical incarnation before applying or replaying a command. */
    public void requireIdentity(MaterializationObject current) {
        if (!object.equals(current.id()) || !incarnation.equals(current.incarnation())) {
            throw MaterializationException.concurrentPublication("materialization changed incarnation");
        }
    }

    /** Uses the current locked header and schedule to decide both changes together. */
    public Transition decide(MaterializationObject current, Schedule schedule, Instant now) {
        requireIdentity(current);
        if (!object.equals(schedule.object())) {
            throw new IllegalArgumentException("schedule belongs to another materialization");
        }
        if ((current.state() != ObjectState.ACTIVE && current.state() != ObjectState.SUSPENDED)
                || current.publishedGeneration().isEmpty()) {
            throw MaterializationException.invalidStateTransition(
                    "scheduling control requires an active or suspended published materialization");
        }
        if (schedule.state() == ScheduleState.DISABLED) {
            if (action == Action.RESUME) {
                throw MaterializationException.invalidStateTransition(
                        "materialization " + object.canonicalName() + " has no target lag to resume");
            }
            return new Transition(current, schedule);
        }
        if (action == Action.SUSPEND) {
            return new Transition(current.state() == ObjectState.ACTIVE
                    ? current.transitionTo(ObjectState.SUSPENDED, current.revision(), now) : current,
                    schedule.state() == ScheduleState.ACTIVE ? schedule.suspend() : schedule);
        }
        return new Transition(current.state() == ObjectState.SUSPENDED
                ? current.transitionTo(ObjectState.ACTIVE, current.revision(), now) : current,
                schedule.state() == ScheduleState.SUSPENDED ? schedule.resume(now) : schedule);
    }

    public MaterializationEvent event(Principal effective, Instant occurredAt) {
        return new MaterializationEvent(UUID.randomUUID().toString(), MaterializationEventType.OBJECT_ALTERED,
                object, Optional.of(commandId), Optional.empty(), Optional.empty(), Optional.empty(),
                requester, effective, action == Action.SUSPEND ? "suspended" : "resumed", occurredAt);
    }

    public record Transition(MaterializationObject object, Schedule schedule) { }
}
