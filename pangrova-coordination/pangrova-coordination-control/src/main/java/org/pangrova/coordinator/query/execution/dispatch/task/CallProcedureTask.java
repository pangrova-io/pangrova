package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.query.statement.TableProcedureCall;
import java.util.List;
import java.util.Map;

import org.pangrova.coordinator.query.execution.dispatch.MetadataTask;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.coordinator.query.statement.TableWarmupExecutor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.parser.api.ast.statement.maintenance.CallStatement;
import org.pangrova.coordinator.query.statement.ControlledTableMaintenance;
import org.pangrova.types.value.TypedRow;
import org.pangrova.types.enums.PangrovaType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Executes CALL procedure(args...) by resolving the catalog from the
 * procedure name prefix and enforcing the table-control maintenance boundary.
 *
 * <p>Procedure name format: {@code catalog.procedure_name}.
 * A catalog prefix is required.</p>
 */
public final class CallProcedureTask implements MetadataTask<CallStatement> {

    private static final Logger LOG = LoggerFactory.getLogger(CallProcedureTask.class);

    private static final List<String> COMPACTION_STATUS_COLUMNS = List.of(
            "table", "task_id", "state", "operation", "mode", "source_version", "published_version",
            "files_compacted", "files_produced", "started_at", "finished_at",
            "execution_state", "original_lease_live", "latest_page", "page_groups", "page_issued_groups",
            "page_drained_groups", "page_settled_groups", "page_settled", "recovery_disposition");
    private static final Map<String, PangrovaType> COMPACTION_STATUS_TYPES = Map.of(
            "files_compacted", PangrovaType.BIGINT,
            "files_produced", PangrovaType.BIGINT,
            "original_lease_live", PangrovaType.BOOLEAN,
            "latest_page", PangrovaType.BIGINT,
            "page_groups", PangrovaType.BIGINT,
            "page_issued_groups", PangrovaType.BIGINT,
            "page_drained_groups", PangrovaType.BIGINT,
            "page_settled_groups", PangrovaType.BIGINT,
            "page_settled", PangrovaType.BOOLEAN);

    /** Successful selection returns the single joined original window. Empty is only for a non-managed deployment. */
    public interface ManagedBlobRead {
        java.util.Optional<org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.JoinedBlobWindow> read(
                org.pangrova.connector.api.metadata.table.QualifiedTableName table,long version,
                org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow window,StatementExecutionContext context,
                org.pangrova.connector.api.session.ConnectorSession session,org.pangrova.coordinator.query.execution.QueryDispatcher dispatcher);
    }
    private final ManagedBlobRead managedBlob;
    private final CatalogRegistry catalogRegistry;
    private final ControlledTableMaintenance maintenance;

    private final java.util.function.Supplier<org.pangrova.coordinator.query.execution.QueryDispatcher> dispatcher;

    public CallProcedureTask(CatalogRegistry catalogRegistry, ControlledTableMaintenance maintenance) {
        this(catalogRegistry, maintenance, () -> {
            throw new UnsupportedOperationException("Blob reads require the protected query dispatcher");
        });
    }

    /** Resolve the protected query dispatcher after both task registries have been assembled. */
    public CallProcedureTask(CatalogRegistry catalogRegistry, ControlledTableMaintenance maintenance,
            java.util.function.Supplier<org.pangrova.coordinator.query.execution.QueryDispatcher> dispatcher) {
        this(catalogRegistry,maintenance,dispatcher,(table,version,window,context,session,d)->java.util.Optional.empty());
    }

    public CallProcedureTask(CatalogRegistry catalogRegistry,ControlledTableMaintenance maintenance,
            java.util.function.Supplier<org.pangrova.coordinator.query.execution.QueryDispatcher> dispatcher,ManagedBlobRead managedBlob) {
        this.managedBlob=java.util.Objects.requireNonNull(managedBlob);
        this.dispatcher = java.util.Objects.requireNonNull(dispatcher, "dispatcher");
        this.catalogRegistry = catalogRegistry;
        this.maintenance = java.util.Objects.requireNonNull(maintenance, "maintenance");
    }

    @Override
    public StatementResult execute(CallStatement statement, StatementExecutionContext context) {
        var call = TableProcedureCall.bind(statement);
        LOG.info("event=call_procedure catalog={} procedure={} argCount={}",
                call.target().catalog(), call.procedureName(), call.arguments().size());
        if (call.isBlobRead()) {
            return ReadBlobProcedure.execute(call, context, catalogRegistry, dispatcher.get(),managedBlob);
        }
        if (call.isWarmup()) {
            TableWarmupExecutor warmup = new TableWarmupExecutor(catalogRegistry);
            List<TypedRow> rows = warmup.execute(call.target(), context.session());
            return StatementResult.fromRows(rows, null, StatementCategory.MAINTENANCE);
        }
        if (call.isCompactionStatus()) {
            var rows = maintenance.readCompactionStatus(call.target(), call.compactionRunId(), context.session());
            return new StatementResult(rows, COMPACTION_STATUS_COLUMNS, null, StatementCategory.SHOW,
                    COMPACTION_STATUS_TYPES);
        }
        List<TypedRow> rows = maintenance.executeProcedure(
                call.procedureName(), call.target(), call.arguments(), context.session());
        return StatementResult.fromRows(rows, null, StatementCategory.MAINTENANCE);
    }
}
