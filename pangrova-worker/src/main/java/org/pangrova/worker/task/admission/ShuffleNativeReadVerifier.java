package org.pangrova.worker.task.admission;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;

/** Independently reopens the original native snapshot for a remote Shuffle producer partition. */
@Internal
@FunctionalInterface
public interface ShuffleNativeReadVerifier {
    void verifyShufflePartition(TaskRequest task, ByteString evidence, Runnable current) throws IOException;
}
