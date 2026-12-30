package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.materialization.MaterializationDeclarations;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.coordinator.query.execution.dispatch.NativeDmlCompileFunction;
import org.pangrova.coordinator.query.execution.dispatch.PlanExecutionFactory;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.metastore.client.MaterializationDefinitionClient.SetTargetLag;
import org.pangrova.parser.api.ast.CreateContinuousQueryStatement;
import org.pangrova.parser.api.ast.CreateDynamicTableStatement;
import org.pangrova.parser.api.ast.CreateMaterializedViewStatement;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.Statement;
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
        SecretResolver secrets, Optional<MetaSourceObjects> storage,
        java.util.function.BiFunction<StatementExecutionContext,org.pangrova.metastore.client.MaterializationReaderClient.Request,
                org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection> dependencyReader,
        Optional<MetaIcebergNativeMembership> intervalProofReader,
        java.util.function.BiConsumer<StatementExecutionContext,MetaMaterializationIntervalRead.Admitted> intervalRegistrar,
        java.util.function.BiConsumer<StatementExecutionContext,org.pangrova.metastore.client.MaterializationDefinitionClient.Intent> ordinaryWriterRegistrar) {
    MetaMaterializations(CoordinatorMetaCatalogAuthority catalogs,MetaCatalogDeploymentProjection projection,
            SecretResolver secrets,Optional<MetaSourceObjects> storage){
        this(catalogs,projection,secrets,storage,(context,request)->{throw unavailable();},Optional.empty(),(context,interval)->{throw unavailable();},(context,writer)->{throw unavailable();});
    }
    MetaMaterializations(CoordinatorMetaCatalogAuthority catalogs,MetaCatalogDeploymentProjection projection,
            SecretResolver secrets,Optional<MetaSourceObjects> storage,
            java.util.function.BiFunction<StatementExecutionContext,org.pangrova.metastore.client.MaterializationReaderClient.Request,
                    org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection> dependencyReader){
        this(catalogs,projection,secrets,storage,dependencyReader,Optional.empty(),(context,interval)->{throw unavailable();},(context,writer)->{throw unavailable();});
    }
    MetaMaterializations(CoordinatorMetaCatalogAuthority catalogs,MetaCatalogDeploymentProjection projection,
            SecretResolver secrets,Optional<MetaSourceObjects> storage,
            java.util.function.BiFunction<StatementExecutionContext,org.pangrova.metastore.client.MaterializationReaderClient.Request,
                    org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection> dependencyReader,
            Optional<MetaIcebergNativeMembership> intervalProofReader){
        this(catalogs,projection,secrets,storage,dependencyReader,intervalProofReader,(context,interval)->{throw unavailable();},(context,writer)->{throw unavailable();});
    }
    MetaMaterializations(CoordinatorMetaCatalogAuthority catalogs,MetaCatalogDeploymentProjection projection,
            SecretResolver secrets,Optional<MetaSourceObjects> storage,
            java.util.function.BiFunction<StatementExecutionContext,org.pangrova.metastore.client.MaterializationReaderClient.Request,
                    org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection> dependencyReader,
            Optional<MetaIcebergNativeMembership> intervalProofReader,
            java.util.function.BiConsumer<StatementExecutionContext,MetaMaterializationIntervalRead.Admitted> intervalRegistrar){
        this(catalogs,projection,secrets,storage,dependencyReader,intervalProofReader,intervalRegistrar,(context,writer)->{throw unavailable();});
    }

    PlanExecutionFactory plans(NativeDmlCompileFunction dispatch, ManagedInsertAuthority writer) {
        return PlanExecutionFactory.managedInsert(dispatch, writer, (statement, context) ->
                select(context).prepareRefresh(statement));
    }

    void register(MetadataExecutionFactory factory, Optional<PlanExecutionFactory> plans) {
        factory.registerTask(CreateDynamicTableStatement.class, new CreateTask<>(this, plans));
        factory.registerTask(CreateContinuousQueryStatement.class, new CreateTask<>(this, plans));
        factory.registerTask(CreateMaterializedViewStatement.class, new CreateTask<>(this, plans));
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
        factory.registerTask(AlterDynamicTableStatement.class, new RefreshTask<>(this, plans));
        factory.registerTask(AlterMaterializedViewStatement.class, new RefreshTask<>(this, plans));
        factory.registerTask(DropDynamicTableStatement.class, (s, c) -> drop(c, s.name(), true, s.cascade(), false));
        factory.registerTask(DropMaterializedViewStatement.class,
                (s, c) -> drop(c, s.name(), false, s.cascade(), s.ifExists()));
        factory.registerTask(RefreshMaterializedViewStatement.class, new RefreshTask<>(this, plans));
        factory.registerTask(ShowMaterializationRefreshHistoryStatement.class,
                (s, c) -> select(c).refreshHistory(s.object()));
        factory.registerTask(ShowMaterializationDependenciesStatement.class,(s,c)->select(c).dependencyHistory(s.object()));
        factory.registerTask(ShowMaterializationGcHistoryStatement.class, (s, c) -> select(c).gcHistory(s.object()));
    }

    private record CreateTask<T extends Statement>(MetaMaterializations owner, Optional<PlanExecutionFactory> plans)
            implements MetadataTask<T> {
        private PlanExecutionFactory.CreateBootstrap prepare(T statement, StatementExecutionContext context) {
            if (statement instanceof CreateDynamicTableStatement dynamic) return owner.dynamic(dynamic, context);
            if (statement instanceof CreateContinuousQueryStatement continuous) {
                return owner.dynamic(continuous.asDynamicTable(), context);
            }
            if (statement instanceof CreateMaterializedViewStatement view) return owner.view(view, context);
            throw unavailable();
        }

        @Override
        public StatementResult execute(T statement, StatementExecutionContext context) {
            return plans.orElseThrow(MetaMaterializations::unavailable)
                    .executeCreateMaterialization(statement, context, () -> prepare(statement, context));
        }

        @Override
        public java.util.concurrent.CompletionStage<StatementResult> start(
                T statement, StatementExecutionContext context) {
            return plans.orElseThrow(MetaMaterializations::unavailable)
                    .startCreateMaterialization(statement, context, () -> prepare(statement, context));
        }
    }

    /** The original Coordinator reservation covers preparation and remains live until Native completion. */
    private record RefreshTask<T extends Statement>(MetaMaterializations owner, Optional<PlanExecutionFactory> plans)
            implements MetadataTask<T> {
        private boolean modeChange(T statement){
            return statement instanceof AlterDynamicTableStatement dynamic&&dynamic.action() instanceof AlterDynamicTableAction.SetRefreshMode
                    ||statement instanceof AlterMaterializedViewStatement view&&view.action() instanceof AlterMaterializedViewAction.SetRefreshMode;
        }
        private PlanExecutionFactory.CreateBootstrap prepareMode(T statement,StatementExecutionContext context){
            if(statement instanceof AlterDynamicTableStatement dynamic&&dynamic.action() instanceof AlterDynamicTableAction.SetRefreshMode mode)
                return owner.select(context).changeMode(dynamic.name(),true,mode.mode(),mode.incrementalStrategy());
            if(statement instanceof AlterMaterializedViewStatement view&&view.action() instanceof AlterMaterializedViewAction.SetRefreshMode mode)
                return owner.select(context).changeMode(view.name(),false,mode.mode(),Optional.empty());
            throw unavailable();
        }
        private boolean control(T statement) {
            return statement instanceof AlterDynamicTableStatement dynamic
                    && !(dynamic.action() instanceof AlterDynamicTableAction.Refresh)
                    || statement instanceof AlterMaterializedViewStatement view
                    && !(view.action() instanceof AlterMaterializedViewAction.Refresh);
        }

        @Override
        public StatementResult execute(T statement, StatementExecutionContext context) {
            if(modeChange(statement))return plans.orElseThrow(MetaMaterializations::unavailable)
                    .executeMaterializationModeChange(statement,context,()->prepareMode(statement,context));
            if (control(statement)) {
                if (statement instanceof AlterDynamicTableStatement dynamic) {
                    return owner.alter(context, dynamic.name(), dynamic.action(), true);
                }
                var view = (AlterMaterializedViewStatement) statement;
                return owner.alter(context, view.name(), view.action(), false);
            }
            return plans.orElseThrow(MetaMaterializations::unavailable).executeRefresh(statement, context);
        }

        @Override
        public java.util.concurrent.CompletionStage<StatementResult> start(
                T statement, StatementExecutionContext context) {
            if(modeChange(statement))return plans.orElseThrow(MetaMaterializations::unavailable)
                    .startMaterializationModeChange(statement,context,()->prepareMode(statement,context));
            if (control(statement)) return MetadataTask.super.start(statement, context);
            return plans.orElseThrow(MetaMaterializations::unavailable).startRefresh(statement, context);
        }
    }

    private MetaMaterializationSession select(StatementExecutionContext context) {
        return new MetaMaterializationSession(context, this);
    }

    private PlanExecutionFactory.CreateBootstrap dynamic(CreateDynamicTableStatement statement, StatementExecutionContext context) {
        if (statement.warehouse().isPresent() || !statement.properties().isEmpty()) throw unavailable();
        var id = MaterializationDeclarations.object(statement.name(), context);
        return select(context).create(id, true, statement.query(), statement.targetLag(),
                statement.refreshMode(), statement.incrementalStrategy(), false);
    }

    private PlanExecutionFactory.CreateBootstrap view(CreateMaterializedViewStatement statement, StatementExecutionContext context) {
        var id = MaterializationDeclarations.object(statement.name(), context);
        var session=select(context);
        if(statement.orReplace())return session.replace(id,statement.query(),statement.targetLag(),
                statement.refreshMode(),statement.incrementalStrategy());
        return session.create(id, false, statement.query(), statement.targetLag(),
                statement.refreshMode(), statement.incrementalStrategy(), statement.ifNotExists());
    }

    private StatementResult alter(StatementExecutionContext context, Identifier name, Object action, boolean dynamic) {
        if (action instanceof AlterDynamicTableAction.SetTargetLag change) {
            return setLag(context, name, true, new TargetLag(change.newLag()));
        }
        if (action instanceof AlterMaterializedViewAction.SetTargetLag change) {
            return setLag(context, name, false, new TargetLag(change.newLag()));
        }
        if (action instanceof AlterDynamicTableAction.Suspend
                || action instanceof AlterMaterializedViewAction.Suspend) {
            return select(context).control(name, dynamic, Control.SUSPEND, false);
        }
        if (action instanceof AlterDynamicTableAction.Resume || action instanceof AlterMaterializedViewAction.Resume) {
            return select(context).control(name, dynamic, Control.RESUME, false);
        }
        throw unavailable();
    }

    private StatementResult setLag(StatementExecutionContext context, Identifier name, boolean dynamic, TargetLag lag) {
        return select(context).control(name, dynamic, new SetTargetLag(lag.value().toMillis()), false);
    }

    private StatementResult drop(StatementExecutionContext context, Identifier name, boolean dynamic,
            boolean cascade, boolean ifExists) {
        return select(context).control(name, dynamic, cascade ? Control.DROP_CASCADE : Control.DROP, ifExists);
    }

    static PangrovaException unavailable() {
        return new PangrovaException(PangrovaErrorCode.MATERIALIZATION_CAPABILITY_UNAVAILABLE,
                "Operation requires additional materialization authority");
    }
}
