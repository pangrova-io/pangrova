package org.pangrova.coordinator.query.task;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Real Coordinator evidence for one original SourceAuthority task selection.
 * The exact unissued write binding, eager INSERT authority receipt and
 * complete issued partition roster are taken from the original write tracker
 * and issued task identity index; no record is synthesized from the request.
 */
public final class OriginalSourceTaskSelection {
    private final byte[] originalWriteBinding;
    private final byte[] authorizationReceiptSha256;
    private final List<Partition> partitions;

    /** Creates the exact admitted original source selection evidence. */
    public OriginalSourceTaskSelection(byte[] originalWriteBinding, byte[] authorizationReceiptSha256,
            List<Partition> partitions) {
        this.originalWriteBinding = Objects.requireNonNull(originalWriteBinding, "originalWriteBinding").clone();
        this.authorizationReceiptSha256 =
                Objects.requireNonNull(authorizationReceiptSha256, "authorizationReceiptSha256").clone();
        this.partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions"));
    }

    public byte[] originalWriteBinding() { return originalWriteBinding.clone(); }

    public byte[] authorizationReceiptSha256() { return authorizationReceiptSha256.clone(); }

    public List<Partition> partitions() { return partitions; }

    /** Exact original planner partition identity. */
    public record Partition(int stage, int partition) implements Comparable<Partition> {
        public Partition {
            if (stage < 0 || partition < 0) {
                throw new IllegalArgumentException("Invalid original source task partition");
            }
        }

        @Override
        public int compareTo(Partition other) {
            int stageCompare = Integer.compare(stage, other.stage);
            return stageCompare == 0 ? Integer.compare(partition, other.partition) : stageCompare;
        }
    }

    /**
     * Resolves the original selection only for an exact bound original-input
     * write task whose write context, target, authority and issued roster all
     * agree. Any missing or differing fact fails closed.
     */
    public static OriginalSourceTaskSelection resolve(SubmitTaskRequest request,
            NativeWriteCommitTracker writeTracker, CoordinatorTaskTracker taskTracker) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(writeTracker, "writeTracker");
        Objects.requireNonNull(taskTracker, "taskTracker");
        TaskRequest task = request.taskRequest();
        var attempt = task.getAttempt();
        String executionId = attempt.getQueryOrJobId();
        if (task.getTaskKind() != TaskKind.TASK_KIND_WRITE
                || !task.getExecutionOptions().hasWrite()
                || !"INSERT".equals(task.getExecutionOptions().getWrite().getWriteMode())) {
            throw new IllegalArgumentException(
                    "Original SourceAuthority task selection requires an original eager INSERT write task");
        }
        var issued = OriginalArrowInputTaskPlan.require(task);
        var write = task.getExecutionOptions().getWrite();
        var bound = write.getOutputBinding().getLance();
        var allocation = bound.getOriginalInputAllocation();
        var target = target(write.getTargetTable());
        String tenant = task.getSecurity().getTenantId();
        String principal = task.getSecurity().getPrincipal();
        if (tenant.isBlank() || principal.isBlank()) {
            throw new IllegalArgumentException("Original source task lacks its authenticated subject");
        }
        var state = writeTracker.peekWriteState(executionId);
        if (state == null) {
            throw new IllegalStateException(
                    "Original source task has no registered original write context: " + executionId);
        }
        var session = state.session();
        if (!state.catalogName().equals(target.catalog())
                || !session.getUser().equals(principal)
                || !tenant.equals(session.getProperties().get("tenant_id"))
                || !"INSERT".equals(state.allocationIntent().sqlWriteMode())
                || !state.allocationIntent().staticPartitions().isEmpty()) {
            throw new IllegalArgumentException(
                    "Original source task subject or target differs from its admitted write context");
        }
        byte[] bindingBytes = state.writeOutputBinding();
        WriteOutputBinding binding;
        try {
            binding = WriteOutputBinding.parseFrom(bindingBytes);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original source write binding", malformed);
        }
        if (!binding.hasLance() || binding.getLance().getExpectedReadVersion() <= 0) {
            throw new IllegalArgumentException("Original source task requires an unissued append write binding");
        }
        LanceWriteBinding original = OriginalSourceTaskEvidence.logicalInput(
                bindingBytes, executionId, tenant, target, binding.getLance().getExpectedReadVersion());
        if (!OriginalArrowInputTaskPlan.reopen(original, issued).equals(bound)) {
            throw new IllegalArgumentException(
                    "Original source task differs from its exact original write binding allocation");
        }
        String authority = OriginalSourceTaskEvidence.eagerInsertReceipt(
                state.authorizationReceipt(), target);
        byte[] authorizationReceiptSha256 = HexFormat.of().parseHex(authority);
        List<Partition> partitions = partitions(executionId, task, allocation, target, tenant,
                principal, taskTracker);
        return new OriginalSourceTaskSelection(bindingBytes, authorizationReceiptSha256, partitions);
    }

    private static QualifiedTableName target(String value) {
        String[] parts = value.split("\\.", -1);
        if (parts.length != 3 || parts[0].isBlank() || parts[1].isBlank() || parts[2].isBlank()) {
            throw new IllegalArgumentException("Original source task target must be catalog.schema.table");
        }
        return new QualifiedTableName(parts[0], parts[1], parts[2]);
    }

    private static List<Partition> partitions(String executionId, TaskRequest current,
            org.pangrova.protocol.v2.OriginalArrowInputAllocation allocation, QualifiedTableName target,
            String tenant, String principal, CoordinatorTaskTracker taskTracker) {
        var attempt = current.getAttempt();
        var owner = attempt.getExecutionOwner();
        Map<Partition, String> roster = new TreeMap<>();
        for (SubmitTaskRequest registered : taskTracker.getQueryTaskRequests(executionId)) {
            TaskRequest task = registered.taskRequest();
            if (task.getTaskKind() != TaskKind.TASK_KIND_WRITE) continue;
            var write = task.getExecutionOptions().getWrite();
            var bound = write.getOutputBinding().getLance();
            OriginalArrowInputTaskPlan.require(task);
            if (!bound.getOriginalInputAllocation().equals(allocation)
                    || !write.getTargetTable().equals(target.toString())
                    || !"INSERT".equals(write.getWriteMode())
                    || !task.getSecurity().getTenantId().equals(tenant)
                    || !task.getSecurity().getPrincipal().equals(principal)
                    || !task.getAttempt().getQueryOrJobId().equals(executionId)
                    || !task.getAttempt().getExecutionOwner().equals(owner)
                    || task.getAttempt().getControlEpoch() != attempt.getControlEpoch()) {
                throw new IllegalArgumentException(
                        "Original source query contains a different issued write task");
            }
            Partition key = new Partition(task.getAttempt().getStageId(), task.getAttempt().getPartitionId());
            String previous = roster.putIfAbsent(key, task.getAttempt().getTaskId());
            if (previous != null && !previous.equals(task.getAttempt().getTaskId())) {
                throw new IllegalArgumentException(
                        "Original source query has conflicting issued attempts for one partition");
            }
        }
        Partition selected = new Partition(attempt.getStageId(), attempt.getPartitionId());
        if (!roster.containsKey(selected)) {
            throw new IllegalStateException(
                    "Original source task is absent from its issued partition roster");
        }
        return new ArrayList<>(roster.keySet());
    }
}
