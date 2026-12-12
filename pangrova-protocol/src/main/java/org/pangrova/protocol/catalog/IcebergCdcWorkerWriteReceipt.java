package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.IcebergCdcSlotKind;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** Original CDC logical fragment plus independent exact acknowledgements of its pre-issued physical roles. */
@Internal
public record IcebergCdcWorkerWriteReceipt(byte[] networkRequest, String allocationSha256,
        List<Output> outputs, byte[] sdkFragment) {
    private static final int MAGIC = 0x50494331; // PIC1: original Iceberg CDC, not ordinary PIR1.
    private static final int MAX_TASK_BYTES = 1024 * 1024;
    private static final int MAX_FRAGMENT_BYTES = 1024 * 1024;
    private static final int MAX_ENVELOPE_BYTES = 4 * 1024 * 1024;

    public record Output(IcebergCdcSlotKind slot, CatalogObjectMembership.ExactReceipt object) {
        public Output {
            Objects.requireNonNull(slot);
            Objects.requireNonNull(object);
        }
    }

    public IcebergCdcWorkerWriteReceipt {
        networkRequest = Objects.requireNonNull(networkRequest).clone();
        sdkFragment = Objects.requireNonNull(sdkFragment).clone();
        outputs = List.copyOf(outputs);
        var original = parseNetwork(networkRequest);
        if (networkRequest.length > MAX_TASK_BYTES || !Sha256Digests.isSha256Hex(allocationSha256)
                || sdkFragment.length == 0 || sdkFragment.length > MAX_FRAGMENT_BYTES || sdkFragment[0] != '{'
                || !original.getAttempt().hasWorkerExecutionIdentity() || outputs.size() > 2) {
            throw new IllegalArgumentException("Incomplete original Iceberg CDC receipt");
        }
        int previous = -1;
        for (var output : outputs) {
            int ordinal = output.slot().ordinal();
            if (ordinal <= previous) throw new IllegalArgumentException("Original CDC output roles are not canonical");
            previous = ordinal;
        }
    }

    @Override public byte[] networkRequest() { return networkRequest.clone(); }
    @Override public byte[] sdkFragment() { return sdkFragment.clone(); }

    private static TaskRequest parseNetwork(byte[] bytes) {
        if (bytes.length > MAX_TASK_BYTES) throw new IllegalArgumentException("Original CDC task exceeds bounds");
        try {
            var task = TaskRequest.parseFrom(bytes);
            if (task.getTaskKind() != TaskKind.TASK_KIND_CDC_INGEST || !Arrays.equals(bytes, task.toByteArray())) {
                throw new IllegalArgumentException("Expected original canonical CDC task");
            }
            CanonicalTaskAdmissionSeals.create(task);
            return task;
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Malformed original CDC task", failure);
        }
    }

    public TaskRequest task() { return parseNetwork(networkRequest); }

    /** Exact original SDK output receipt, including the explicit zero-output completion. */
    public static IcebergCdcWorkerWriteReceipt issued(TaskRequest request, IcebergCdcIssuedWrite allocation,
            List<Output> outputs, byte[] fragment) {
        var receipt = new IcebergCdcWorkerWriteReceipt(request.toByteArray(), allocation.allocationSha256(),
                outputs, fragment);
        receipt.requireAllocation(allocation);
        return receipt;
    }

    /** Rebind every actual output to the same original task and exact physical slot. */
    public void requireAllocation(IcebergCdcIssuedWrite allocation) {
        var request = task();
        if (!allocation.matchesCanonicalSeal(CanonicalTaskAdmissionSeals.create(request).toByteArray())
                || !Sha256Digests.equalSha256(allocationSha256, allocation.allocationSha256())) {
            throw new IllegalArgumentException("Original CDC receipt differs from its exact task allocation");
        }
        allocation.requireCdcSource(request.getCdcIngest());
        for (var output : outputs) {
            var object = output.object();
            object.toMembershipReceipt(allocation.scope());
            if (!allocation.uri(output.slot()).equals(object.uri())
                    || object.revision().provider() != allocation.provider()) {
                throw new IllegalArgumentException(
                        "Original CDC acknowledgement differs from its assigned output role");
            }
        }
    }

    /** A recovered winner uses the already authorized durable catalog plan and original request. */
    public IcebergCdcIssuedWrite restoreAllocation(CatalogWriteObjectReservation.Plan plan,
            String outputHandleSha256) {
        var request = task();
        var original = new IcebergIssuedWrite(CanonicalTaskAdmissionSeals.create(request), plan.deployment(),
                plan.tenant(), plan.schema(), plan.table(), plan.tableUuid(), plan.baseSnapshot(), plan.provider(),
                plan.scope(), outputHandleSha256);
        var allocation = IcebergCdcIssuedWrite.forTask(original, request);
        requireAllocation(allocation);
        return allocation;
    }

    /** Exact public INSERT versus MERGE mode remains derived from the immutable original task source. */
    public void requireOperation(String mode) {
        String original = IcebergCdcIssuedWrite.isAppendOnly(task().getCdcIngest()) ? "INSERT" : "MERGE";
        if (!original.equals(mode)) throw new IllegalArgumentException("Original CDC operation differs");
    }

    /** Original common CDC commit still verifies its checkpoint and ownership epoch independently. */
    public void requireSource(CdcSourceCommitIdentity committed, byte[] originalBinding) {
        var source = task().getCdcIngest();
        var range = source.getRanges(0);
        var expected = new CdcSourceCommitIdentity.OffsetRange(range.getTopic(), range.getPartition(),
                range.getStartOffset(), range.getEndOffset());
        if (!source.getStreamId().equals(committed.streamId()) || !committed.ranges().equals(List.of(expected))
                || committed.physicalSource().filter(physical -> physical.provider().equals(source.getSourceProvider())
                        && physical.incarnation().equals(source.getSourceIncarnation())).isEmpty()
                || !Arrays.equals(originalBinding, source.getWrite().toByteArray())) {
            throw new IllegalArgumentException("Original SDK CDC receipt differs from its elected source range");
        }
    }

    /** Explicit bounded envelope; old ordinary receipts and their binary semantics are untouched. */
    public byte[] encode() {
        try {
            var value = CompactionStageFrames.write(this, MAX_ENVELOPE_BYTES - Integer.BYTES);
            return ByteBuffer.allocate(Integer.BYTES + value.length).putInt(MAGIC).put(value).array();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode original Iceberg CDC receipt", failure);
        }
    }

    public static boolean isEnvelope(byte[] bytes) { return SdkWorkerWriteReceipt.isEnvelope(MAGIC, bytes); }

    /** Reopen exactly the original immutable bounded receipt, without a raw legacy fallback. */
    public static IcebergCdcWorkerWriteReceipt decode(byte[] bytes) {
        if (!isEnvelope(bytes) || bytes.length > MAX_ENVELOPE_BYTES) {
            throw new IllegalArgumentException("Expected original Iceberg CDC receipt envelope");
        }
        try {
            var value = CompactionStageFrames.read(new ByteArrayInputStream(bytes, Integer.BYTES,
                    bytes.length - Integer.BYTES), MAX_ENVELOPE_BYTES - Integer.BYTES,
                    IcebergCdcWorkerWriteReceipt.class);
            if (!Arrays.equals(value.encode(), bytes)) {
                throw new IllegalArgumentException("Original Iceberg CDC receipt is not canonical");
            }
            return value;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot decode original Iceberg CDC receipt", failure);
        }
    }
}
