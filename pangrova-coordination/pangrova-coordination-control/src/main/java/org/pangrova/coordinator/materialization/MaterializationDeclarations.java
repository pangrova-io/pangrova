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
import org.pangrova.materialization.api.port.MaterializationStatus;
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

/** SQL status of an admitted definition awaiting its first verified native publication. */
public final class MaterializationDeclarations {
    private MaterializationDeclarations() {}

    /** Use the materialization kernel's identifier and tenant rules. */
    public static MaterializationId object(Identifier name, StatementExecutionContext context) {
        return MaterializationNames.object(name, context, "Materialization");
    }

    /** A definition without an effective generation cannot be scheduled or read as a table. */
    public record Pending(MaterializationId id, boolean dynamic, UUID incarnation, String principal,
            Duration lag, Optional<RefreshMode> mode, Optional<IncrementalStrategy> strategy) {
        /** Validate and render using the same domain invariants as an active materialization. */
        public MaterializationStatus status(long epoch, boolean suspended, Instant created, Instant updated) {
            var refresh = MaterializationRefreshSelection.from(mode, strategy);
            var object = new MaterializationObject(id, kind(dynamic), new IncarnationId(incarnation), 1, epoch,
                    Optional.empty(), suspended ? ObjectState.SUSPENDED : ObjectState.CREATING,
                    new Principal(principal), SecurityMode.DEFINER, refresh.mode(), refresh.strategy(),
                    created, updated);
            var schedule = new Schedule(id, lag.isZero() ? Optional.empty() : Optional.of(new TargetLag(lag)),
                    Optional.empty(), Optional.empty(), 0, suspended ? ScheduleState.SUSPENDED : ScheduleState.DISABLED,
                    Optional.empty(), epoch);
            return new MaterializationStatus(object, schedule, Optional.empty(), Optional.empty());
        }
    }

    private static MaterializationKind kind(boolean dynamic) {
        return dynamic ? MaterializationKind.DYNAMIC_TABLE : MaterializationKind.MATERIALIZED_VIEW;
    }

    /** Preserve SHOW and DESCRIBE result names, typed nulls and LIKE matching. */
    public static StatementResult result(Optional<Boolean> dynamic, String pattern, List<MaterializationStatus> rows) {
        var selected = rows.stream().filter(row -> dynamic.isEmpty() || row.object().kind() == kind(dynamic.get()))
                .filter(row -> pattern == null
                        || MaterializationStatusReader.matchesLike(row.object().id().name().toString(), pattern))
                .toList();
        String column = dynamic.map(value -> MaterializationStatusReader.nameColumn(kind(value))).orElse("name");
        return MaterializationStatusRows.result(column, selected,
                dynamic.isEmpty() ? StatementCategory.SHOW : StatementCategory.DYNAMIC_TABLE);
    }
}
