package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** One proof per actual retained-history observation. No proof outlives its synchronous dispatch. */
final class RealtimeHistoryDispatches {
    private final ConcurrentHashMap<ByteString, Pending> active = new ConcurrentHashMap<>();

    private static final class Pending {
        private final LanceRealtimeHistoryObserveRequest original;
        private final Runnable recheck;
        private final AtomicBoolean claimed = new AtomicBoolean();
        private volatile boolean confirmed;

        Pending(LanceRealtimeHistoryObserveRequest original, Runnable recheck) {
            this.original = original;
            this.recheck = recheck;
        }
    }

    RuntimeCommandResponse send(RuntimeCommand command, LanceRealtimeHistoryObserveRequest original,
            Runnable recheck, Supplier<RuntimeCommandResponse> invoke) {
        if (command.getCommandType() != RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_HISTORY_OBSERVE
                || !command.getPayload().is(LanceRealtimeHistoryObserveRequest.class)
                || !command.getPayload().getValue().equals(original.toByteString())) {
            throw new IllegalArgumentException("History observation must match its exact command");
        }
        var digest = ProtocolChecksums.sha256(command.toByteString()).getDigest();
        var pending = new Pending(original, recheck);
        if (active.putIfAbsent(digest, pending) != null) {
            throw new IllegalStateException("History observation is already in flight");
        }
        try {
            var response = invoke.get();
            if (!pending.confirmed) throw new SecurityException("Missing original history observation proof");
            return response;
        } finally {
            active.remove(digest, pending);
        }
    }

    void confirm(String workerId, WorkerExecutionIdentity peer, ByteString digest) {
        var pending = active.get(digest);
        if (pending == null || !pending.original.getTargetWorkerId().equals(workerId)
                || !pending.original.getTargetWorker().equals(peer.toProto())
                || System.currentTimeMillis() >= pending.original.getDeadlineEpochMs()
                || !pending.claimed.compareAndSet(false, true)) {
            throw new SecurityException("No pending history command for the registered Worker");
        }
        pending.recheck.run();
        if (active.get(digest) != pending || System.currentTimeMillis() >= pending.original.getDeadlineEpochMs()) {
            throw new IllegalStateException("History observation retired during confirmation");
        }
        pending.confirmed = true;
    }
}
