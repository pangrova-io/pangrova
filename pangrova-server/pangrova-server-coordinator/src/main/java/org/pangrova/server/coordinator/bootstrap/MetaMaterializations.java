package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.materialization.MaterializationDeclarations;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.NativeDmlCompileFunction;
import org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactory;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.parser.api.ast.CreateContinuousQueryStatement;
import org.pangrova.parser.api.ast.CreateDynamicTableStatement;
import org.pangrova.parser.api.ast.CreateMaterializedViewStatement;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.AlterDynamicTableAction;
import org.pangrova.parser.api.ast.statement.AlterDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.AlterMaterializedViewAction;
import org.pangrova.parser.api.ast.statement.AlterMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.DescribeDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.DescribeMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.DropDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.DropMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.RefreshMaterializedViewStatement;
import org.pangrova.parser.api.ast.statement.ShowDynamicTablesStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationDependenciesStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationGcHistoryStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationRefreshHistoryStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializationsStatement;
import org.pangrova.parser.api.ast.statement.ShowMaterializedViewsStatement;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.Optional;

import static org.pangrova.metastore.client.MaterializationDefinitionClient.Control;

/** One authority for both SQL spellings and the shared materialization directory. */
record MetaMaterializations(CoordinatorMetaCatalogAuthority catalogs, MetaCatalogDeploymentProjection projection,
        SecretResolver secrets, Optional<MetaSourceObjects> storage) {
    PlanExecutionFactory plans(NativeDmlCompileFunction dispatch, ManagedInsertAuthority writer) {
        return PlanExecutionFactory.managedInsert(dispatch, writer, (statement, context) ->
                select(context).prepareRefresh(statement));
    }

    void register(MetadataExecutionFactory factory, Optional<PlanExecutionFactory> plans) {
        factory.registerTask(CreateDynamicTableStatement.class, this::dynamic);
        factory.registerTask(CreateContinuousQueryStatement.class, (s, c) -> dynamic(s.asDynamicTable(), c));
        factory.registerTask(CreateMaterializedViewStatement.class, this::view);
        factory.registerTask(ShowMaterializationsStatement.class,
                (s, c) -> select(c).show(Optional.empty(), null, null));
        factory.registerTask(ShowDynamicTablesStatement.class,
                (s, c) -> select(c).show(Optional.of(true), null, null));
        factory.registerTask(ShowMaterializedViewsStatement.class,
                (s, c) -> select(c).show(Optional.of(false), s.pattern(), null));
        factory.registerTask(DescribeDynamicTableStatement.class,
                (s, c) -> select(c).show(Optional.of(true), null, s.name()));
        factory.registerTask(DescribeMaterializedViewStatement.class,
                (s, c) -> select(c).show(Optional.of(false), null, s.name()));
        factory.registerTask(AlterDynamicTableStatement.class, (s, c) -> alter(c, s.name(), s.action(), true));
        factory.registerTask(AlterMaterializedViewStatement.class, (s, c) -> alter(c, s.name(), s.action(), false));
        factory.registerTask(DropDynamicTableStatement.class, (s, c) -> drop(c, s.name(), true, s.cascade(), false));
        factory.registerTask(DropMaterializedViewStatement.class,
                (s, c) -> drop(c, s.name(), false, s.cascade(), s.ifExists()));
        factory.registerTask(RefreshMaterializedViewStatement.class, new RefreshTask(plans));
        factory.registerTask(ShowMaterializationRefreshHistoryStatement.class, (s, c) -> { throw unavailable(); });
        factory.registerTask(ShowMaterializationDependenciesStatement.class, (s, c) -> { throw unavailable(); });
        factory.registerTask(ShowMaterializationGcHistoryStatement.class, (s, c) -> { throw unavailable(); });
    }

    /** The original Coordinator reservation covers preparation and remains live until Native completion. */
    private record RefreshTask(Optional<PlanExecutionFactory> plans)
            implements MetadataTask<RefreshMaterializedViewStatement> {
        @Override
        public StatementResult execute(RefreshMaterializedViewStatement statement, StatementExecutionContext context) {
            return plans.orElseThrow(MetaMaterializations::unavailable).executeRefresh(statement, context);
        }

        @Override
        public java.util.concurrent.CompletionStage<StatementResult> start(
                RefreshMaterializedViewStatement statement, StatementExecutionContext context) {
            return plans.orElseThrow(MetaMaterializations::unavailable).startRefresh(statement, context);
        }
    }

    private MetaMaterializationSession select(StatementExecutionContext context) {
        return new MetaMaterializationSession(context, this);
    }

    private StatementResult dynamic(CreateDynamicTableStatement statement, StatementExecutionContext context) {
        if (statement.warehouse().isPresent() || !statement.properties().isEmpty()) throw unavailable();
        var id = MaterializationDeclarations.object(statement.name(), context);
        return select(context).create(id, true, statement.query(), statement.targetLag(),
                statement.refreshMode(), statement.incrementalStrategy(), false);
    }

    private StatementResult view(CreateMaterializedViewStatement statement, StatementExecutionContext context) {
        if (statement.orReplace()) throw unavailable();
        var id = MaterializationDeclarations.object(statement.name(), context);
        return select(context).create(id, false, statement.query(), statement.targetLag(),
                statement.refreshMode(), statement.incrementalStrategy(), statement.ifNotExists());
    }

    private StatementResult alter(StatementExecutionContext context, Identifier name, Object action, boolean dynamic) {
        if (action instanceof AlterDynamicTableAction.Suspend
                || action instanceof AlterMaterializedViewAction.Suspend) {
            return select(context).control(name, dynamic, Control.SUSPEND, false);
        }
        if (action instanceof AlterDynamicTableAction.Resume || action instanceof AlterMaterializedViewAction.Resume) {
            return select(context).control(name, dynamic, Control.RESUME, false);
        }
        throw unavailable();
    }

    private StatementResult drop(StatementExecutionContext context, Identifier name, boolean dynamic,
            boolean cascade, boolean ifExists) {
        if (cascade) throw unavailable();
        return select(context).control(name, dynamic, Control.DROP, ifExists);
    }

    static PangrovaException unavailable() {
        return new PangrovaException(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                "Operation requires additional materialization authority");
    }
}
