package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationDeclaration;
import org.pangrova.materialization.api.domain.MaterializationDeclaration.Generation;
import org.pangrova.materialization.api.domain.MaterializationDeclaration.Observation;
import org.pangrova.materialization.api.domain.MaterializationDeclaration.Status;
import org.pangrova.materialization.api.enums.MaterializationKind;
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

    /** Preserve the observed-generation check before normalizing the SQL refresh configuration. */
    public static Status status(MaterializationId id, boolean dynamic, UUID incarnation, String principal,
            Duration lag, Optional<RefreshMode> mode, Optional<IncrementalStrategy> strategy,
            long epoch, boolean suspended, Instant created, Instant updated, Optional<Generation> published) {
        return status(id,dynamic,incarnation,principal,lag,mode,strategy,epoch,suspended,created,updated,published,1);
    }

    public static Status status(MaterializationId id, boolean dynamic, UUID incarnation, String principal,
            Duration lag, Optional<RefreshMode> mode, Optional<IncrementalStrategy> strategy,
            long epoch, boolean suspended, Instant created, Instant updated, Optional<Generation> published,
            long definitionRevision) {
        var observation = new Observation(epoch, suspended, created, updated, published);
        var refresh = MaterializationRefreshSelection.from(mode, strategy);
        return new MaterializationDeclaration(id, kind(dynamic), incarnation, principal, lag,
                refresh.mode(), refresh.strategy(),definitionRevision).status(observation);
    }

    /** Already selected authoritative schedule and publication kind. The
     * presentation never infers either from the requested refresh mode/lag. */
    public record Observed(Status status,String schedulePhase,Optional<RefreshKind> publishedKind) {
        public Observed {
            if(!java.util.Set.of("ACTIVE","SUSPENDED","DISABLED","AWAITING_PUBLICATION","POLICY_SUSPENDED").contains(schedulePhase)
                    ||publishedKind.isPresent()!=status.generation().isPresent()
                    ||!status.schedule().lastSuccessAt().equals(status.generation().map(Generation::publishedAt)))
                throw new IllegalArgumentException("Materialization status lacks its original schedule/publication");
        }
    }
    private static MaterializationStatusRows.View view(Observed observed) {
        var status=observed.status();
        var object = status.object();
        var publication = status.generation().map(selected -> {
            var name = InternalNamespace.candidateTableName(selected.id().toString().replace("-", ""));
            var table = new PhysicalTableRef(object.id().name().parts().get(0),
                    InternalNamespace.SCHEMA_NAME, name);
            return new MaterializationStatusRows.Publication(new GenerationId(selected.id()),
                    object.definitionRevision(), observed.publishedKind().orElseThrow(), table, selected.publishedAt());
        });
        return new MaterializationStatusRows.View(object, status.schedule(), Optional.empty(), false, publication,
                status.generation().isPresent(),observed.schedulePhase());
    }

    private static MaterializationKind kind(boolean dynamic) {
        return dynamic ? MaterializationKind.DYNAMIC_TABLE : MaterializationKind.MATERIALIZED_VIEW;
    }

    /** Preserve SHOW and DESCRIBE result names, typed nulls and LIKE matching. */
    public static StatementResult result(Optional<Boolean> dynamic, String pattern, List<Observed> rows) {
        var selected = rows.stream().filter(row -> dynamic.isEmpty()
                || row.status().generation().isPresent() && row.status().object().kind() == kind(dynamic.get()))
                .filter(row -> pattern == null
                        || MaterializationStatusReader.matchesLike(row.status().object().id().name().toString(), pattern))
                .map(MaterializationDeclarations::view).toList();
        String column = dynamic.map(value -> MaterializationStatusReader.nameColumn(kind(value))).orElse("name");
        return MaterializationStatusRows.render(column, selected,
                dynamic.isEmpty() ? StatementCategory.SHOW : StatementCategory.DYNAMIC_TABLE,
                MaterializationSourceFreshness.notObserved());
    }
}
