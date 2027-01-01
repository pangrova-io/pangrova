package org.pangrova.materialization.api.port;

import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.TriggerKind;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/** Immutable refresh history fact; contains only the fields needed by the history read model. */
public record RefreshHistoryEntry(
        AttemptId id,
        MaterializationId object,
        RefreshKind refreshKind,
        TriggerKind trigger,
        AttemptState state,
        Optional<String> errorCode,
        long definitionRevision,
        Principal requesting,
        Principal definer,
        Instant createdAt,
        Instant updatedAt) {

    public RefreshHistoryEntry {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(object, "object");
        Objects.requireNonNull(refreshKind, "refreshKind");
        Objects.requireNonNull(trigger, "trigger");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(errorCode, "errorCode");
        Objects.requireNonNull(requesting, "requesting");
        Objects.requireNonNull(definer, "definer");
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(updatedAt, "updatedAt");
        if (definitionRevision < 1) {
            throw new IllegalArgumentException("definition revision must be positive");
        }
        if (updatedAt.isBefore(createdAt)) {
            throw new IllegalArgumentException("updatedAt must not precede createdAt");
        }
    }

    public static RefreshHistoryEntry from(RefreshAttempt attempt) {
        return new RefreshHistoryEntry(attempt.id(), attempt.object(), attempt.refreshKind(), attempt.trigger(),
                attempt.state(), attempt.errorCode(), attempt.definitionRevision(), attempt.requesting(),
                attempt.definer(), attempt.createdAt(), attempt.updatedAt());
    }
}
