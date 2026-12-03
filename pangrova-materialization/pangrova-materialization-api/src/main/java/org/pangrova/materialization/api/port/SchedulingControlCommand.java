package org.pangrova.materialization.api.port;

import java.time.Instant;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.exception.MaterializationException;

/** A tenant-scoped command against an exact incarnation's durable scheduling policy. */
@Experimental
public sealed interface SchedulingControlCommand permits SchedulingPauseCommand, SchedulingTargetLagCommand {

    MaterializationId object();

    IncarnationId incarnation();

    Principal requester();

    CommandId commandId();

    /** Rejects a replaced logical incarnation before applying or replaying a command. */
    default void requireIdentity(MaterializationObject current) {
        if (!object().equals(current.id()) || !incarnation().equals(current.incarnation())) {
            throw MaterializationException.concurrentPublication("materialization changed incarnation");
        }
    }

    /** Applies intent to the locked object and schedule, using the durable clock. */
    Transition decide(MaterializationObject current, Schedule schedule, Instant now);

    MaterializationEvent event(Principal effective, Instant occurredAt);

    record Transition(MaterializationObject object, Schedule schedule) { }
}
