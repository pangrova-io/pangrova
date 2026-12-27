package org.pangrova.worker.task.admission;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

/**
 * Worker-side proof that an original canonical task was selected for this exact Worker
 * incarnation and its current Ready membership. Implementations must use one selected
 * authority channel and fail closed on unavailable, expired or foreign selection.
 */
@Internal
public interface TaskAdmissionAuthority {
    /**
     * Verifies the exact original task admission seal and returns its committed control epoch.
     *
     * @param seal exact canonical seal built from the original network task
     * @return verified original control epoch and proof expiry
     */
    TaskAdmissionProof verify(TaskAdmissionSealRequest seal);

    /** Only implementations with independent table-free approval verification may accept those tasks. */
    interface TableFree extends TaskAdmissionAuthority {
        /** Verifies the exact detached approval against the original network seal and current Ready membership. */
        TaskAdmissionProof verifyTableFree(TaskAdmissionSealRequest seal, ByteString approval);
    }
}
