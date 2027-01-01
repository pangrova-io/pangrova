package org.pangrova.execution.authority;

import com.google.protobuf.ByteString;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;
import java.util.function.Function;

/** A trusted live planner's exact output and owner. Neither SQL text nor a format name can grant an allocation. */
@org.pangrova.common.api.annotation.Internal
public final class OriginalSdkWritePlan {
    private final ExecutionAnchor owner;
    private final String tenant;
    private final ByteString output;
    private final Function<TaskRequest, OriginalSdkWriteAdmission> allocation;
    private final boolean singleWriter;
    private final int maximumWriters;
    private final java.util.function.BiFunction<ByteString,Integer,java.util.List<ByteString>> closedLiteralPartitions;
    private String singleOriginalAllocation;

    private final long workerHeapBytes;

    /** A format-owned immutable single-writer declaration retains its ordinary original task policy. */
    public OriginalSdkWritePlan(ExecutionAnchor owner, String tenant, ByteString output,
            Function<TaskRequest, OriginalSdkWriteAdmission> allocation, boolean singleWriter) {
        this(owner, tenant, output, allocation, singleWriter, 0);
    }

    /** Bind a connector's JVM working set to every writer in this query. */
    public OriginalSdkWritePlan(ExecutionAnchor owner, String tenant, ByteString output,
            Function<TaskRequest, OriginalSdkWriteAdmission> allocation, boolean singleWriter, long workerHeapBytes) {
        this(owner, tenant, output, allocation, singleWriter, workerHeapBytes, Integer.MAX_VALUE);
    }

    /** Optional format-owned upper bound checked before entering the first physical transport. */
    public OriginalSdkWritePlan(ExecutionAnchor owner, String tenant, ByteString output,
            Function<TaskRequest, OriginalSdkWriteAdmission> allocation, boolean singleWriter,
            long workerHeapBytes, int maximumWriters) {
        this(owner,tenant,output,allocation,singleWriter,workerHeapBytes,maximumWriters,null);
    }

    public OriginalSdkWritePlan(ExecutionAnchor owner,String tenant,ByteString output,
            Function<TaskRequest,OriginalSdkWriteAdmission> allocation,boolean singleWriter,long workerHeapBytes,
            int maximumWriters,java.util.function.BiFunction<ByteString,Integer,java.util.List<ByteString>> closedLiteralPartitions) {
        if (singleWriter && closedLiteralPartitions != null) throw new IllegalArgumentException("Exclusive SDK writes cannot fan out");
        this.closedLiteralPartitions=closedLiteralPartitions;
        if (maximumWriters < 1) throw new IllegalArgumentException("Invalid maximum SDK writer count");
        this.maximumWriters = maximumWriters;
        if (workerHeapBytes < 0) throw new IllegalArgumentException("Negative SDK worker heap");
        this.workerHeapBytes = workerHeapBytes;
        this.singleWriter = singleWriter;
        this.owner = Objects.requireNonNull(owner);
        this.tenant = Objects.requireNonNull(tenant);
        this.output = ByteString.copyFrom(Objects.requireNonNull(output).toByteArray());
        this.allocation = Objects.requireNonNull(allocation);
        if (tenant.isBlank() || output.isEmpty()) {
            throw new IllegalArgumentException("Expected tenant and exact SDK output");
        }
    }

    public long workerHeapBytes() { return workerHeapBytes; }

    void requireQuery(String queryId, String tenantId) {
        if (!owner.executionId().equals(queryId) || !tenant.equals(tenantId)) {
            throw new IllegalArgumentException("SDK write plan belongs to another query or tenant");
        }
    }

    /** The SQL write context must carry the originally published connector handle, not a new latest handle. */
    public void requireWrite(org.pangrova.protocol.rest.config.WriteConfig write) {
        if (write == null || write.outputBindingBase64() == null || !output.equals(ByteString.copyFrom(
                java.util.Base64.getDecoder().decode(write.outputBindingBase64())))) {
            throw new IllegalArgumentException("SQL write config differs from its original SDK plan");
        }
    }

    /** Only an installed format can return row-preserving, statement-owned closed literal partitions. */
    public java.util.List<ByteString> closedLiteralPartitions(ByteString original,int workers) {
        if(closedLiteralPartitions==null || workers<2)return java.util.List.of();
        var selected=java.util.List.copyOf(closedLiteralPartitions.apply(original,Math.min(workers,maximumWriters)));
        if(!selected.isEmpty() && (selected.size()<2 || selected.size()>maximumWriters || selected.size()>workers
                || selected.stream().anyMatch(ByteString::isEmpty)))throw new IllegalStateException("Invalid SDK literal partition roster");
        return selected;
    }

    /** The existing complete issuance cohort is checked before any original Worker is dispatched. */
    public void requireWriterCohort(int taskCount) {
        if (taskCount > maximumWriters) throw new IllegalStateException("Original SDK writer cohort exceeds its bound");
        if (singleWriter && taskCount != 1) {
            throw new IllegalStateException("The original SDK declaration requires one issued writer");
        }
    }

    /** Allocates a write task from the original durable plan. */
    public synchronized OriginalSdkWriteAdmission allocate(TaskRequest request) {
        var attempt = request.getAttempt();
        requireQuery(attempt.getQueryOrJobId(), request.getSecurity().getTenantId());
        var actual = attempt.getExecutionOwner();
        if (request.getTaskKind() != TaskKind.TASK_KIND_WRITE || !attempt.hasWorkerExecutionIdentity()
                || !owner.ownerId().equals(actual.getOwnerId())
                || !owner.ownerIncarnation().equals(actual.getOwnerIncarnation())
                || owner.fencingToken() != actual.getFencingToken()
                || !output.equals(request.getExecutionOptions().getWrite().getOutputBinding().toByteString())) {
            throw new IllegalArgumentException("SDK write request differs from its planned owner or output");
        }
        var admitted = Objects.requireNonNull(allocation.apply(request), "Missing original SDK allocation");
        if (singleWriter) {
            String identity = admitted.allocation().allocationSha256();
            if (singleOriginalAllocation != null && !singleOriginalAllocation.equals(identity)) {
                throw new IllegalStateException("The original SDK declaration already has its single issued writer");
            }
            singleOriginalAllocation = identity;
        }
        return admitted;
    }
}
