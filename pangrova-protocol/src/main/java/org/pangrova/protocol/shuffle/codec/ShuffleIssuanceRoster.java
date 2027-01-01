package org.pangrova.protocol.shuffle.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.meta.v1.ShuffleRecoveryEvidence;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.nio.ByteBuffer;
import java.util.HashSet;

/** MetaServer checks each new seal against the actual stage and partition window at publication. */
@Internal
public final class ShuffleIssuanceRoster {
    private static final int RECORD_BYTES = 49;

    private ShuffleIssuanceRoster() {}

    public static ByteString encode(String query, ShuffleRecoveryEvidence evidence) {
        if (evidence.getTasksCount() > 128) throw new IllegalArgumentException("Shuffle cohort exceeds limit");
        var buffer = ByteBuffer.allocate(1 + RECORD_BYTES * evidence.getTasksCount());
        var taskIds = new HashSet<String>();
        buffer.put((byte) evidence.getTasksCount());
        for (var task : evidence.getTasksList()) {
            try {
                var seal = TaskAdmissionSealRequest.parseFrom(task.getAdmissionSeal());
                var attempt = seal.getAttempt();
                CanonicalTaskAdmissionSeals.validate(seal, attempt.getTaskId());
                if (!attempt.getQueryOrJobId().equals(query) || !taskIds.add(attempt.getTaskId())
                        || !task.getAdmissionSeal().equals(seal.toByteString()) || !task.getRemoteShuffle()
                        || !task.getAttemptSha256().equals(ShuffleEvidencePages.digest(attempt.toByteString()))) {
                    throw new IllegalArgumentException("Wrong Shuffle cohort identity");
                }
                buffer.putInt(attempt.getStageId()).putInt(attempt.getPartitionId())
                        .put(ShuffleEvidencePages.digest(task.getAdmissionSeal()).toByteArray())
                        .putLong(attempt.getExecutionOwner().getFencingToken())
                        .put((byte) (task.getExitReceipt().isEmpty() ? 0 : 1));
            } catch (InvalidProtocolBufferException invalid) {
                throw new IllegalArgumentException("Invalid Shuffle admission seal", invalid);
            }
        }
        return ByteString.copyFrom(buffer.array());
    }
}
