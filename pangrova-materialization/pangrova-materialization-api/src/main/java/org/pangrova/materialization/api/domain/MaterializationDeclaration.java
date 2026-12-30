package org.pangrova.materialization.api.domain;

import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.metastore.api.MetadataReadSchema;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Business definition of a declared materialization.
 *
 * <p>The immutable definition carries its own business revision; control and
 * publication epochs never replace that revision. A declaration does not establish a readable
 * generation, a runnable maintenance schedule, or authority to open a source.</p>
 */
public record MaterializationDeclaration(MaterializationId id, MaterializationKind kind,
        UUID incarnation, String principal, Duration lag, RefreshMode mode, Optional<StrategyId> strategy,
        long definitionRevision) {
    public MaterializationDeclaration {
        if(definitionRevision<1)throw new IllegalArgumentException("Definition revision must be positive");
    }
    public MaterializationDeclaration(MaterializationId id,MaterializationKind kind,UUID incarnation,
            String principal,Duration lag,RefreshMode mode,Optional<StrategyId> strategy){
        this(id,kind,incarnation,principal,lag,mode,strategy,1);
    }

    /** Current materialization directory, including publication heads and declaration observations. */
    public static final MetadataReadSchema READ_SCHEMA = new MetadataReadSchema("materialization", "publications", 1);

    /** The observed published generation, not a read pin or execution authority. */
    public record Generation(UUID id, Instant publishedAt) {
        public Generation {
            if (id == null || id.equals(new UUID(0, 0)) || publishedAt == null) {
                throw new IllegalArgumentException("Invalid published generation");
            }
        }
    }

    /** Current business status of an already selected declaration. */
    public record Status(MaterializationObject object, Schedule schedule, Optional<Generation> generation) {
        public Status {
            if (!object.id().equals(schedule.object())
                    || !object.publishedGeneration().equals(generation.map(g -> new GenerationId(g.id())))) {
                throw new IllegalArgumentException("Definition and publication refer to different generations");
            }
        }
    }

    /** The exact current observation returned by the selected authority, not a grant to read it. */
    public record Observation(long epoch, boolean suspended, Instant created, Instant updated,
            Optional<Generation> published) {
        public Observation {
            published.ifPresent(generation -> {
                if (epoch < 1 || generation.publishedAt().isBefore(created)
                        || generation.publishedAt().isAfter(updated)) {
                    throw new IllegalArgumentException("Published generation outside its declaration");
                }
            });
        }
    }

    /** Interpret the exact active generation selected by the serving authority. */
    public Status status(Observation observation) {
        var published = observation.published();
        if(published.isPresent()&&definitionRevision>observation.epoch())
            throw new IllegalArgumentException("Published definition exceeds its committed object epoch");
        var state = published.isPresent() ? ObjectState.ACTIVE : ObjectState.CREATING;
        var object = new MaterializationObject(id, kind, new IncarnationId(incarnation), definitionRevision, observation.epoch(),
                published.map(g -> new GenerationId(g.id())), observation.suspended() ? ObjectState.SUSPENDED : state,
                new Principal(principal), SecurityMode.DEFINER, mode, strategy,
                observation.created(), observation.updated());
        var target = lag.isZero() ? Optional.<TargetLag>empty() : Optional.of(new TargetLag(lag));
        // A lag alone does not grant a maintenance term or a runnable due time.
        var schedule = new Schedule(id, target, Optional.empty(), Optional.empty(), 0,
                observation.suspended() || target.isPresent() ? ScheduleState.SUSPENDED : ScheduleState.DISABLED,
                Optional.empty(), observation.epoch());
        return new Status(object, schedule, published);
    }
}
