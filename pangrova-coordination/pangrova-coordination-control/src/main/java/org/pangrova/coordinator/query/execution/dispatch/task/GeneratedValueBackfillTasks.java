package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.PermissionChecker;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.statement.BackfillColumnStatement;
import org.pangrova.parser.api.ast.statement.CancelBackfillStatement;
import org.pangrova.parser.api.ast.statement.ShowBackfillStatusStatement;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueMaintenanceTarget;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.statement.StatementTableTargets;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Column maintenance always operates on the original authenticated generated job. */
public final class GeneratedValueBackfillTasks {

    private static final List<String> STATUS_COLUMNS = List.of("column_name", "source_snapshot", "state",
            "expected_pages", "completed_pages", "updated_at");

    private final GeneratedValueMaterializationCoordinator owner;
    private final AccessControl accessControl;

    private GeneratedValueBackfillTasks(GeneratedValueMaterializationCoordinator owner, AccessControl accessControl) {
        this.owner = Objects.requireNonNull(owner);
        this.accessControl = Objects.requireNonNull(accessControl);
    }

    /** Installs maintenance statements when an actual materialization owner is available. */
    public static void register(Map<Class<? extends Statement>, MetadataTask<?>> tasks,
            GeneratedValueMaterializationCoordinator owner, AccessControl accessControl) {
        var operations = new GeneratedValueBackfillTasks(owner, accessControl);
        tasks.put(ShowBackfillStatusStatement.class,
                (MetadataTask<ShowBackfillStatusStatement>) operations::show);
        tasks.put(BackfillColumnStatement.class,
                (MetadataTask<BackfillColumnStatement>) operations::backfill);
        tasks.put(CancelBackfillStatement.class,
                (MetadataTask<CancelBackfillStatement>) operations::cancel);
    }

    private StatementResult show(ShowBackfillStatusStatement statement, StatementExecutionContext context) {
        var target = requireTarget(statement, context);
        var rows = owner.ownedBuildStatus(target).stream().map(status -> TypedRow.builder()
                .putString("column_name", status.targetColumn())
                .putString("source_snapshot", status.sourceSnapshot())
                .putString("state", status.state().name())
                .putInt("expected_pages", status.expectedPages())
                .putInt("completed_pages", status.completedPages())
                .putString("updated_at", status.updatedAt().toString()).build()).toList();
        return new StatementResult(rows, STATUS_COLUMNS, null, StatementCategory.SHOW,
                Map.of("expected_pages", PangrovaType.INTEGER, "completed_pages", PangrovaType.INTEGER));
    }

    private StatementResult backfill(BackfillColumnStatement statement, StatementExecutionContext context) {
        if (org.pangrova.query.statement.StatementClassifier.isUnsupported(statement)) {
            throw new IllegalArgumentException("Backfill requires the original whole-column page inventory");
        }
        var target = requireTarget(statement, context);
        int resumed = owner.resumeOwnedBuild(target, statement.columnName(), Instant.now());
        return new StatementResult(List.of(TypedRow.builder().putInt("resumed_jobs", resumed).build()),
                List.of("resumed_jobs"), null, StatementCategory.DDL,
                Map.of("resumed_jobs", PangrovaType.INTEGER));
    }

    private StatementResult cancel(CancelBackfillStatement statement, StatementExecutionContext context) {
        var target = requireTarget(statement, context);
        int cancelled = owner.cancelOwnedBuilds(target, statement.columnName(), Instant.now());
        return new StatementResult(List.of(TypedRow.builder().putInt("cancelled_jobs", cancelled).build()),
                List.of("cancelled_jobs"), null, StatementCategory.DDL,
                Map.of("cancelled_jobs", PangrovaType.INTEGER));
    }

    private GeneratedValueMaintenanceTarget requireTarget(Statement statement, StatementExecutionContext context) {
        var session = context.session();
        PermissionChecker.check(statement, session, accessControl);
        var table = StatementTableTargets.resolve(statement, session);
        return new GeneratedValueMaintenanceTarget(session.tenantId(), session.userIdentity().principal(),
                table.catalog(), table.schema(), table.table());
    }
}
