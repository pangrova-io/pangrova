package org.pangrova.worker.task.admission;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;

/** A separate verified provider role must consume the actual original proof
 * stream and immutable SDK metadata before a private read can reach Native. */
@FunctionalInterface
@Internal
public interface MaterializationReadVerifier {
    void verify(TaskRequest task, ByteString approval, TaskAdmissionProof.MaterializationReaderEvidence evidence,
            Runnable requireSameOriginalAuthorization) throws IOException;

    default void verifyNativeInput(TaskRequest task,ByteString approval,ByteString evidence,
            Runnable requireSameOriginalAuthorization)throws IOException {
        throw new SecurityException("No independent original native materialization input reader");
    }
}
