package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.enums.ScheduleState;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.enums.IncrementalStrategy;
import org.pangrova.parser.api.enums.RefreshMode;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** SQL metadata projection over authorized definitions and their exact published generations. */
public final class MaterializationDeclarations {
    private MaterializationDeclarations() {}

    /** Use the materialization kernel's identifier and tenant rules. */
    public static MaterializationId object(Identifier name, StatementExecutionContext context) {
        return MaterializationNames.object(name, context, "Materialization");
    }

    /** These headers carry no source pin or permission to open a physical table. */
    public record Generation(UUID id, Instant publishedAt) {
        public Generation {
            if (id == null || id.equals(new UUID(0, 0)) || publishedAt == null) {
                throw new IllegalArgumentException("Invalid published generation");
            }
        }
    }

    /** Current SQL status, scoped to the directory observation that authenticated its definition. */
    public record Status(MaterializationObject object, Schedule schedule, Optional<Generation> generation) {
        public Status {
            if (!object.id().equals(schedule.object())
                    || !object.publishedGeneration().equals(generation.map(g -> new GenerationId(g.id())))) {
                throw new IllegalArgumentException("Definition and publication refer to different generations");
            }
        }

        MaterializationStatusRows.View view() {
            var publication = generation.map(selected -> {
                var name = InternalNamespace.candidateTableName(selected.id().toString().replace("-", ""));
                var table = new PhysicalTableRef(object.id().name().parts().get(0),
                        InternalNamespace.SCHEMA_NAME, name);
                return new MaterializationStatusRows.Publication(new GenerationId(selected.id()),
                        object.definitionRevision(), RefreshKind.FULL, table, selected.publishedAt());
            });
            return new MaterializationStatusRows.View(object, schedule, Optional.empty(), false, publication,
                    generation.isPresent());
        }
    }

    /** The immutable definition remains at version one across control and publication epochs. */
    public record Definition(MaterializationId id, boolean dynamic, UUID incarnation, String principal,
            Duration lag, Optional<RefreshMode> mode, Optional<IncrementalStrategy> strategy) {
        /** Interpret the active generation only after verifying the protected definition. */
        public Status status(long epoch, boolean suspended, Instant created, Instant updated,
                Optional<Generation> published) {
            published.ifPresent(generation -> {
                if (epoch < 1 || generation.publishedAt().isBefore(created)
                        || generation.publishedAt().isAfter(updated)) {
                    throw new IllegalArgumentException("Published generation outside its declaration");
                }
            });
            var refresh = MaterializationRefreshSelection.from(mode, strategy);
            var state = published.isPresent() ? ObjectState.ACTIVE : ObjectState.CREATING;
            var object = new MaterializationObject(id, kind(dynamic), new IncarnationId(incarnation), 1, epoch,
                    published.map(g -> new GenerationId(g.id())), suspended ? ObjectState.SUSPENDED : state,
                    new Principal(principal), SecurityMode.DEFINER, refresh.mode(), refresh.strategy(),
                    created, updated);
            var target = lag.isZero() ? Optional.<TargetLag>empty() : Optional.of(new TargetLag(lag));
            // A lag alone does not grant a maintenance term or a runnable due time.
            var schedule = new Schedule(id, target, Optional.empty(), Optional.empty(), 0,
                    suspended || target.isPresent() ? ScheduleState.SUSPENDED : ScheduleState.DISABLED,
                    Optional.empty(), epoch);
            return new Status(object, schedule, published);
        }
    }

    private static MaterializationKind kind(boolean dynamic) {
        return dynamic ? MaterializationKind.DYNAMIC_TABLE : MaterializationKind.MATERIALIZED_VIEW;
    }

    /** Preserve SHOW and DESCRIBE result names, typed nulls and LIKE matching. */
    public static StatementResult result(Optional<Boolean> dynamic, String pattern, List<Status> rows) {
        var selected = rows.stream().filter(row -> dynamic.isEmpty()
                || row.generation().isPresent() && row.object().kind() == kind(dynamic.get()))
                .filter(row -> pattern == null
                        || MaterializationStatusReader.matchesLike(row.object().id().name().toString(), pattern))
                .map(Status::view).toList();
        String column = dynamic.map(value -> MaterializationStatusReader.nameColumn(kind(value))).orElse("name");
        return MaterializationStatusRows.render(column, selected,
                dynamic.isEmpty() ? StatementCategory.SHOW : StatementCategory.DYNAMIC_TABLE,
                MaterializationSourceFreshness.notObserved());
    }
}
