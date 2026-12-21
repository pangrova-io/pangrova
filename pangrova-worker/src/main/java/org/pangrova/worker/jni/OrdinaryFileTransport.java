package org.pangrova.worker.jni;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.rest.task.TaskFileCustodyWire;

/** Original-task custody operations borrowed by the Native file callbacks. The caller owns the transport. */
@Internal
public interface OrdinaryFileTransport {
    TaskFileCustodyReply exchangeFile(TaskFileCustodyWire file, TaskFileCustodyRequest request, long deadlineEpochMs);

    TaskFileCustodyReply retainFileAcknowledgement(TaskFileCustodyWire file, TaskFileCustodyRequest request);
}
