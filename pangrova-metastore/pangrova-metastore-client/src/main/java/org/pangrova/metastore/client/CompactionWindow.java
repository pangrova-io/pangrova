package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowSinkContract;

import java.nio.ByteBuffer;
import java.util.UUID;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** One external-write group of an admitted run. The table holder is the original run UUID. */
@Internal
public record CompactionWindow(UUID tableId, UUID runId, long epoch, long pageOrdinal, long groupOrdinal) {
    private static final ByteString PREFIX = ByteString.copyFromUtf8("table-compaction/v1\0");
    private static final int PAYLOAD = 7 * Long.BYTES;
    private static final UUID NIL = new UUID(0, 0);

    public CompactionWindow {
        require(tableId != null && runId != null && !NIL.equals(tableId) && !NIL.equals(runId)
                && epoch > 0 && pageOrdinal >= 0 && groupOrdinal >= 0, "Invalid compaction group");
    }

    /** Encodes the immutable on-wire identity shared with the MetaServer state machine. */
    public ByteString id() {
        return PREFIX.concat(ByteString.copyFrom(ByteBuffer.allocate(PAYLOAD)
                .putLong(tableId.getMostSignificantBits()).putLong(tableId.getLeastSignificantBits())
                .putLong(runId.getMostSignificantBits()).putLong(runId.getLeastSignificantBits())
                .putLong(epoch).putLong(pageOrdinal).putLong(groupOrdinal).flip()));
    }

    static void validate(TaskWindowMutationRequest request) {
        if (!request.getWindowId().startsWith(PREFIX)) return;
        var payload = request.getWindowId().substring(PREFIX.size()).asReadOnlyByteBuffer();
        require(payload.remaining() == PAYLOAD, "Malformed compaction group");
        var key = new CompactionWindow(new UUID(payload.getLong(), payload.getLong()),
                new UUID(payload.getLong(), payload.getLong()),
                payload.getLong(), payload.getLong(), payload.getLong());
        require(request.getExecutionId().equals(key.runId().toString()) && request.getWindowAttemptNumber() == 1,
                "Mismatched compaction run or attempt");
        boolean valid = switch (request.getActionCase()) {
            case OPEN -> request.getOpen().getSlotCount() == 1 && request.getOpen().getExpectedSlots() == 1
                    && request.getOpen().getReservedCredits() == 1;
            case RESERVE -> request.getReserve().getSink()
                    == TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES;
            case DISPATCH -> request.getDispatch().hasWorker();
            case COMPLETE, CANCEL, CLOSE_EMPTY -> true;
            default -> false;
        };
        require(valid, "Expected one external-write group with its original Worker");
    }
}
