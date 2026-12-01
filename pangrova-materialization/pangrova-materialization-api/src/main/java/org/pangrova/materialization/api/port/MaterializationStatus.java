package org.pangrova.materialization.api.port;

import java.time.Instant;
import java.util.Optional;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.TriggerKind;

import static org.pangrova.common.validation.Preconditions.requireNonNullField;

/**
 * Fresh metadata-only observation of one materialization in a single durable snapshot.
 *
 * <p>The configured request is on the current header, a nonterminal attempt's execution
 * decision is independently observed, and the published head describes only the generation
 * that actually became visible. None of these predicts the next strategy or source freshness.
 * This is not the epoch-cached query planning directory.</p>
 */
public record MaterializationStatus(
        MaterializationObject object,
        Schedule schedule,
        Optional<ActiveRefresh> activeRefresh,
        Optional<PublishedHead> published) {

    public MaterializationStatus {
        object = requireNonNullField(object, "object");
        schedule = requireNonNullField(schedule, "schedule");
        activeRefresh = requireNonNullField(activeRefresh, "activeRefresh");
        published = requireNonNullField(published, "published");
        if (!object.id().equals(schedule.object())) {
            throw new IllegalArgumentException("Schedule belongs to another materialization");
        }
        if (!object.publishedGeneration().equals(published.map(PublishedHead::generation))) {
            throw new IllegalArgumentException("Observed publication does not match the object head");
        }
    }

    /** The same published-generation visibility used by the query planning directory. */
    public boolean readablePublication() {
        return (object.state() == ObjectState.ACTIVE || object.state() == ObjectState.SUSPENDED)
                && published.filter(PublishedHead::definitionResolved).isPresent();
    }

    /** True only while the durable attempt still matches the original current header revision. */
    public boolean activeRefreshMatchesCurrentRevision() {
        return activeRefresh.filter(attempt -> attempt.baseObjectRevision() == object.revision()
                && attempt.definitionRevision() == object.definitionRevision()).isPresent();
    }

    /** A recorded execution resolution, possibly stale or awaiting recovery. */
    public record ActiveRefresh(
            AttemptId id,
            AttemptState state,
            RefreshKind kind,
            TriggerKind trigger,
            long definitionRevision,
            long baseObjectRevision) {

        public ActiveRefresh {
            requireNonNullField(id, "id");
            requireNonNullField(state, "state");
            requireNonNullField(kind, "kind");
            requireNonNullField(trigger, "trigger");
            if (state != AttemptState.PREPARING && state != AttemptState.BUILDING
                    && state != AttemptState.COMMITTED && state != AttemptState.QUARANTINED) {
                throw new IllegalArgumentException("Only an unsettled attempt belongs in active refresh status");
            }
            if (definitionRevision < 1 || baseObjectRevision < 0) {
                throw new IllegalArgumentException("Invalid reserved refresh revision");
            }
        }
    }

    /** The exact committed generation referenced by the current object header. */
    public record PublishedHead(
            GenerationId generation,
            long definitionRevision,
            RefreshKind kind,
            PhysicalTableRef table,
            Instant publishedAt,
            boolean definitionResolved,
            SourceVector sources) {

        public PublishedHead {
            requireNonNullField(generation, "generation");
            requireNonNullField(kind, "kind");
            requireNonNullField(table, "table");
            requireNonNullField(publishedAt, "publishedAt");
            requireNonNullField(sources, "sources");
            if (definitionRevision < 1) {
                throw new IllegalArgumentException("Invalid published definition revision");
            }
        }
    }
}
