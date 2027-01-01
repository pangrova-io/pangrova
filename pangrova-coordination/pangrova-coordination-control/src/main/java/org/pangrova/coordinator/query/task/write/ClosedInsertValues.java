package org.pangrova.coordinator.query.task.write;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.substrait.InsertLiteralRows;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.write.NativeWriteMetadataReceipts;
import org.pangrova.types.value.TypedRow;

import java.util.Arrays;
import java.util.List;

/** Retains at most one registered literal INSERT and its elected terminal proof until publication. */
final class ClosedInsertValues {
    private static final int MAX_PLAN_BYTES = 1024 * 1024;
    private TaskRequest task;
    private TaskReport terminal;
    private boolean seen;

    // Called under the same state lock as fragment collection. Never take a subset of an append.
    void observe(TaskRequest issued, TaskStatusReport result) {
        if (!"WRITE".equals(result.taskType())) return;
        if (seen || issued == null || !eligible(issued)) {
            task = null;
            terminal = null;
        } else {
            task = issued;
            if (result.terminalEvidence() != null && result.taskId().equals(issued.getAttempt().getTaskId())
                    && result.queryId().equals(issued.getAttempt().getQueryOrJobId())) {
                terminal = result.terminalEvidence().report();
            }
        }
        seen = true;
    }

    private static boolean eligible(TaskRequest issued) {
        return issued.getTaskKind() == TaskKind.TASK_KIND_WRITE
                && issued.getExecutionOptions().getWrite().getOutputBinding().hasConnector()
                && issued.getSubstraitPlan().size() <= MAX_PLAN_BYTES
                && issued.getSplitsCount() == 0 && issued.getExchangeInputsCount() == 0
                && issued.getInitialRuntimeFiltersCount() == 0 && issued.getOperatorBindingsCount() == 0
                && !issued.hasCdcIngest() && !issued.hasCopySourceStagingCommandSha256()
                && issued.getAttempt().getStageId() == 0 && issued.getAttempt().getPartitionId() == 0;
    }

    List<TypedRow> rows(ExecutionAnchor parent, NativeWriteCommitTracker.WriteCommitState state,
            List<byte[]> fragments) {
        if (task == null || !"INSERT".equals(state.allocationIntent().sqlWriteMode())
                || state.copyFile() != null || state.cdcSource() != null
                || state.authorizationReceipt().declaration().hasGeneratedColumns()) {
            return List.of();
        }
        var write = task.getExecutionOptions().getWrite();
        var columns = write.getOutputBinding().getConnector().getOutputHandle().getWriteColumnNamesList();
        var rows = InsertLiteralRows.decode(task.getSubstraitPlan(), columns);
        if (rows.isEmpty()) return rows;
        var owner = task.getAttempt().getExecutionOwner();
        var target = state.authorizationReceipt().declaration().table();
        if (terminal == null || fragments.size() != 1 || state.fragmentCount() != 1
                || !target.catalog().equals(state.catalogName())
                || !state.outputHandle().targetTable().orElseThrow().equals(
                        new org.pangrova.connector.api.metadata.table.SchemaTableName(target.schema(), target.table()))
                || !parent.executionId().equals(task.getAttempt().getQueryOrJobId())
                || !parent.ownerId().equals(owner.getOwnerId())
                || !parent.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || parent.fencingToken() != owner.getFencingToken()
                || !task.getSecurity().getPrincipal().equals(state.session().getUser())
                || !task.getSecurity().getTenantId().equals(state.session().getProperties().get("tenant_id"))
                || !"INSERT".equals(write.getWriteMode())
                || !write.getTargetTable().equals(target.toString())
                || !Arrays.equals(state.writeOutputBinding(), write.getOutputBinding().toByteArray())
                || !task.getSubstraitPlanChecksum().equals(ProtocolChecksums.sha256(task.getSubstraitPlan()))) {
            throw new IllegalArgumentException("Quality INSERT differs from its original elected write");
        }
        NativeWriteMetadataReceipts.require(task, terminal, fragments.get(0));
        return rows;
    }
}
