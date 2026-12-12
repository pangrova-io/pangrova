package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.rest.task.RealtimeEventCustodyWire;

/** Authenticated event-fragment operations on the original Worker's custody channel. */
@Internal
@FunctionalInterface
public interface RealtimeEventCustodyTransport {
    TaskFileCustodyReply exchange(RealtimeEventCustodyWire wire, TaskFileCustodyRequest request, long deadlineEpochMs);
}
