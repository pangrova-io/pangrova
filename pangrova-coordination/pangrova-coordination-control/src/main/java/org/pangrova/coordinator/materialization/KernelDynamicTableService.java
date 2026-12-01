package org.pangrova.coordinator.materialization;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.usecase.CreateMaterialization;
import org.pangrova.materialization.usecase.DropMaterialization;
import org.pangrova.materialization.usecase.MaterializationService;
import org.pangrova.materialization.usecase.RefreshMaterialization;
import org.pangrova.materialization.usecase.RedefineMaterialization;
import org.pangrova.materialization.usecase.RenameMaterialization;
import org.pangrova.materialization.usecase.ResumeMaterialization;
import org.pangrova.materialization.usecase.SetRefreshMode;
import org.pangrova.materialization.usecase.SetTargetLag;
import org.pangrova.materialization.usecase.SuspendMaterialization;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.api.ast.CreateDynamicTableStatement;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.AlterDynamicTableAction;
import org.pangrova.parser.api.ast.statement.AlterDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.DescribeDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.DropDynamicTableStatement;
import org.pangrova.parser.api.ast.statement.ShowDynamicTablesStatement;
import org.pangrova.types.value.TypedRow;

/**
 * Dynamic Table DDL and manual refresh served exclusively by the unified
 * materialization kernel.
 *
 * <p>The service never reads or writes a physical table directly: creation and
 * refresh reserve a kernel attempt, execute Native CTAS, and publish through
 * the durable head. Show and describe read one fresh durable status snapshot.
 */
public final class KernelDynamicTableService {

    private final MaterializationKernelFactory kernels;

    /**
     * Creates the kernel service adapter.
     *
     * @param kernels unified materialization kernel factory
     */
    public KernelDynamicTableService(MaterializationKernelFactory kernels) {
        this.kernels = Objects.requireNonNull(kernels, "kernels");
    }

    /**
     * Executes CREATE DYNAMIC TABLE.
     *
     * @param statement parsed statement
     * @param context statement execution context
     * @return result receipt
     */
    public StatementResult create(CreateDynamicTableStatement statement,
            StatementExecutionContext context) {
        requireSupportedDefinition(statement);
        MaterializationId object = object(statement.name(), context);
        RefreshMode refreshMode = refreshMode(statement);
        Principal principal = MaterializationKernelFactory.principal(context);
        kernels.service(context).create(new CreateMaterialization(
                object,
                MaterializationKind.DYNAMIC_TABLE,
                new AstPrinter().print(statement.query()),
                principal,
                principal,
                context.session().userIdentity().groups(),
                SecurityMode.DEFINER,
                refreshMode,
                incrementalStrategy(statement.incrementalStrategy()),
                targetLag(statement),
                boundProperties(context.session(), object),
                command(context),
                false));
        return result("Dynamic Table " + object.name() + " created", object.name().toString());
    }

    /**
     * Executes ALTER DYNAMIC TABLE.
     *
     * @param statement parsed statement
     * @param context statement execution context
     * @return result receipt
     */
    public StatementResult alter(AlterDynamicTableStatement statement,
            StatementExecutionContext context) {
        MaterializationId object = object(statement.name(), context);
        Principal principal = MaterializationKernelFactory.principal(context);
        MaterializationService service = kernels.service(context);
        var action = statement.action();
        if (action instanceof AlterDynamicTableAction.Refresh) {
            service.refresh(new RefreshMaterialization(
                    object, principal, TriggerKind.MANUAL, command(context), java.util.Optional.empty()));
            return result("Dynamic Table " + object.name() + " refreshed",
                    object.name().toString());
        }
        if (action instanceof AlterDynamicTableAction.Suspend) {
            service.suspend(new SuspendMaterialization(
                    object, principal, command(context)));
            return result("Dynamic Table " + object.name() + " suspended",
                    object.name().toString());
        }
        if (action instanceof AlterDynamicTableAction.Resume) {
            service.resume(new ResumeMaterialization(
                    object, principal, command(context)));
            return result("Dynamic Table " + object.name() + " resumed",
                    object.name().toString());
        }
        if (action instanceof AlterDynamicTableAction.SetTargetLag setLag) {
            service.setTargetLag(new SetTargetLag(object, principal,
                    new TargetLag(setLag.newLag()), command(context)));
            return result("Dynamic Table " + object.name() + " target lag set to "
                    + setLag.newLag(), object.name().toString());
        }
        if (action instanceof AlterDynamicTableAction.SetRefreshMode setMode) {
            service.setRefreshMode(new SetRefreshMode(object, principal,
                    refreshMode(java.util.Optional.of(setMode.mode())),
                    java.util.Optional.empty(), command(context)));
            return result("Dynamic Table " + object.name() + " refresh mode set to "
                    + setMode.mode(), object.name().toString());
        }
        if (action instanceof AlterDynamicTableAction.Rename rename) {
            MaterializationId newObject = object(rename.newName(), context);
            service.rename(new RenameMaterialization(
                    object, principal, newObject, command(context)));
            return result("Dynamic Table " + object.name() + " renamed to "
                    + newObject.name(), newObject.name().toString());
        }
        if (action instanceof AlterDynamicTableAction.Redefine redefine) {
            service.redefine(new RedefineMaterialization(object, principal,
                    new AstPrinter().print(redefine.newQuery()),
                    boundProperties(context.session(), object), command(context)));
            return result("Dynamic Table " + object.name() + " redefined",
                    object.name().toString());
        }
        if (action instanceof AlterDynamicTableAction.BackfillEmbedding) {
            throw new UnsupportedOperationException(
                    "Dynamic Table BACKFILL EMBEDDING is not a materialization operation");
        }
        throw new UnsupportedOperationException(
                "Unsupported Dynamic Table action " + action.getClass().getSimpleName());
    }

    /**
     * Executes DROP DYNAMIC TABLE.
     *
     * @param statement parsed statement
     * @param context statement execution context
     * @return result receipt
     */
    public StatementResult drop(DropDynamicTableStatement statement,
            StatementExecutionContext context) {
        MaterializationId object = object(statement.name(), context);
        kernels.service(context).drop(new DropMaterialization(
                object, MaterializationKernelFactory.principal(context), command(context),
                statement.cascade()));
        return result("Dynamic Table " + object.name() + " dropped", object.name().toString());
    }

    /**
     * Executes SHOW DYNAMIC TABLES.
     *
     * @param statement parsed statement
     * @param context statement execution context
     * @return result rows
     */
    public StatementResult show(ShowDynamicTablesStatement statement,
            StatementExecutionContext context) {
        return kernels.statusReader().published(context, MaterializationKind.DYNAMIC_TABLE,
                java.util.Optional.empty());
    }

    /**
     * Executes DESCRIBE DYNAMIC TABLE.
     *
     * @param statement parsed statement
     * @param context statement execution context
     * @return result row
     */
    public StatementResult describe(DescribeDynamicTableStatement statement,
            StatementExecutionContext context) {
        MaterializationId object = object(statement.name(), context);
        return kernels.statusReader().describe(context, MaterializationKind.DYNAMIC_TABLE, object);
    }

    static RefreshMode refreshMode(CreateDynamicTableStatement statement) {
        return refreshMode(statement.refreshMode());
    }

    static RefreshMode refreshMode(java.util.Optional<org.pangrova.parser.api.enums.RefreshMode> mode) {
        return mode
                .map(requested -> switch (requested) {
                    case SNAPSHOT, FULL -> RefreshMode.FULL;
                    case AUTO, INCREMENTAL -> RefreshMode.INCREMENTAL;
                    case CDC -> throw new UnsupportedOperationException(
                            "CDC refresh is not yet materialized");
                })
                .orElse(RefreshMode.FULL);
    }

    static java.util.Optional<StrategyId> incrementalStrategy(
            java.util.Optional<org.pangrova.parser.api.enums.IncrementalStrategy> strategy) {
        if (strategy.isEmpty()
                || strategy.get() == org.pangrova.parser.api.enums.IncrementalStrategy.AUTO) {
            return java.util.Optional.empty();
        }
        StrategyId resolved = switch (strategy.get()) {
            case AUTO -> throw new IllegalArgumentException(
                    "AUTO resolves to the unconfigured strategy");
            case APPEND_ONLY -> StrategyId.APPEND_ONLY;
            case PARTITION_REPLACE -> StrategyId.PARTITION_REPLACE;
            case AFFECTED_KEY -> StrategyId.AFFECTED_KEY;
            case CDC -> throw new UnsupportedOperationException(
                    "CDC incremental strategy is not yet materialized");
        };
        return java.util.Optional.of(resolved);
    }

    private static java.util.Optional<TargetLag> targetLag(CreateDynamicTableStatement statement) {
        Duration lag = statement.targetLag();
        return lag.isZero() ? java.util.Optional.empty()
                : java.util.Optional.of(new TargetLag(lag));
    }

    private static void requireSupportedDefinition(CreateDynamicTableStatement statement) {
        if (statement.warehouse().isPresent() || !statement.properties().isEmpty()) {
            throw new UnsupportedOperationException(
                    "Dynamic Table WAREHOUSE and WITH properties require a materialization policy");
        }
    }

    private static MaterializationId object(Identifier name, StatementExecutionContext context) {
        return MaterializationNames.object(name, context, "Materialized Dynamic Table");
    }

    private static CommandId command(StatementExecutionContext context) {
        return new CommandId("materialization:" + context.queryId());
    }

    private static Map<String, String> boundProperties(QuerySession session,
            MaterializationId object) {
        Map<String, String> properties = new HashMap<>(session.sessionProperties());
        properties.remove("catalog");
        properties.remove("schema");
        properties.put("catalog", object.name().parts().get(0));
        properties.put("schema", object.name().parts().get(1));
        return properties;
    }

    private static StatementResult result(String message, String logicalName) {
        TypedRow row = TypedRow.builder().putString("result", message).build();
        return new StatementResult(List.of(row), List.of("result"),
                logicalName, StatementCategory.DYNAMIC_TABLE);
    }
}
