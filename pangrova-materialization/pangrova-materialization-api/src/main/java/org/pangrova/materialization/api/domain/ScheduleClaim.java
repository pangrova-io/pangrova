package org.pangrova.materialization.api.domain;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.exception.MaterializationException;

import static org.pangrova.common.validation.Preconditions.requireNonNullField;

/** The exact durable schedule lease and object head observed when it was granted. */
public record ScheduleClaim(Schedule schedule, IncarnationId incarnation, long objectRevision) {

    public ScheduleClaim {
        requireNonNullField(schedule, "schedule");
        requireNonNullField(incarnation, "incarnation");
        if (objectRevision < 0 || schedule.state() != ScheduleState.ACTIVE
                || schedule.lease().isEmpty() || schedule.nextDueAt().isEmpty()) {
            throw new IllegalArgumentException("schedule claim requires an active schedule and exact lease");
        }
    }

    public MaterializationId object() {
        return schedule.object();
    }

    /** Stable across lease reclaims of one due window, but never across logical incarnations. */
    public CommandId commandId() {
        String seed = object().canonicalName() + ':' + incarnation.value() + ':'
                + schedule.nextDueAt().orElseThrow();
        return new CommandId("sched-" + UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8)));
    }

    /** Early check of the exact header; the repository repeats this under the reservation lock. */
    public void requireHeader(MaterializationObject current) {
        if (!samePublishedIncarnation(current) || current.revision() != objectRevision) {
            throw MaterializationException.concurrentPublication("scheduled refresh no longer owns its original head");
        }
    }

    /** Requires a scheduled attempt to use the exact head originally leased. */
    public void requireAttempt(RefreshAttempt attempt) {
        if (attempt.trigger() != TriggerKind.SCHEDULED || !object().equals(attempt.object())
                || !incarnation.equals(attempt.incarnation()) || objectRevision != attempt.baseObjectRevision()
                || !commandId().equals(attempt.commandId())) {
            throw MaterializationException.concurrentPublication("scheduled refresh does not match its reserved head");
        }
    }

    /** SCHEDULED is the only trigger that can carry a durable scheduler claim. */
    public static void requireForAttempt(RefreshAttempt attempt, Optional<ScheduleClaim> claim) {
        requireNonNullField(claim, "claim");
        if ((attempt.trigger() == TriggerKind.SCHEDULED) != claim.isPresent()) {
            throw MaterializationException.requestRejected("only scheduled attempts require an exact schedule claim");
        }
        claim.ifPresent(value -> value.requireAttempt(attempt));
    }

    /** Admission and settlement share the exact live schedule receipt check. */
    public boolean matchesSchedule(MaterializationObject current, Schedule actual, Instant now) {
        return samePublishedIncarnation(current) && schedule.equals(actual)
                && !schedule.lease().orElseThrow().isExpiredAt(now);
    }

    private boolean samePublishedIncarnation(MaterializationObject current) {
        return current.id().equals(object()) && current.incarnation().equals(incarnation)
                && current.state() == ObjectState.ACTIVE && current.publishedGeneration().isPresent();
    }
}
