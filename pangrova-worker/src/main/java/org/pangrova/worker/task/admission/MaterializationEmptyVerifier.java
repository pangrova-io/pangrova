package org.pangrova.worker.task.admission;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskRequest;
import java.io.IOException;

@FunctionalInterface
@Internal
public interface MaterializationEmptyVerifier {
    void verify(TaskRequest task,ByteString approval,ByteString evidence,Runnable requireSameOriginalAuthorization)
            throws IOException;
}
