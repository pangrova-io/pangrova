package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveRequest;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class RealtimeHistoryDispatchesTest {
    private final RealtimeHistoryDispatches dispatches = new RealtimeHistoryDispatches();
    private final WorkerExecutionIdentity peer = new WorkerExecutionIdentity(
            "464ae2ae-b8ab-4acf-8563-66ed41973c39", "a59455dc-b4e8-4fa5-8d68-80ae917668ba");
    private final LanceRealtimeHistoryObserveRequest request = LanceRealtimeHistoryObserveRequest.newBuilder()
            .setTargetWorkerId("reader").setTargetWorker(peer.toProto()).setControlEpoch(7)
            .setDeadlineEpochMs(Long.MAX_VALUE).build();
    private final RuntimeCommand command = WorkerNativeDatasetControl.command(
            RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_HISTORY_OBSERVE, request);
    private final ByteString digest = ProtocolChecksums.sha256(command.toByteString()).getDigest();
    private final RuntimeCommandResponse response = RuntimeCommandResponse.newBuilder().setSuccess(true).build();

    @Test
    void onlyTheRegisteredReaderCanConfirmTheExactLiveObservationOnce() {
        var checks = new AtomicInteger();
        var replacement = new WorkerExecutionIdentity(peer.admissionDomainId(), "15674931-6b68-47b8-86b2-ba35b5104d89");
        var other = command.toBuilder().setPayload(Any.pack(request.toBuilder().setControlEpoch(8).build())).build();
        var changed = ProtocolChecksums.sha256(other.toByteString()).getDigest();
        assertThrows(IllegalArgumentException.class, () -> dispatches.send(other, request, checks::incrementAndGet,
                () -> response));
        assertEquals(response, dispatches.send(command, request, checks::incrementAndGet, () -> {
            assertThrows(SecurityException.class, () -> dispatches.confirm("writer", peer, digest));
            assertThrows(SecurityException.class, () -> dispatches.confirm("reader", replacement, digest));
            assertThrows(SecurityException.class, () -> dispatches.confirm("reader", peer, changed));
            assertThrows(IllegalStateException.class, () -> dispatches.send(command, request,
                    checks::incrementAndGet, () -> response));
            dispatches.confirm("reader", peer, digest);
            assertThrows(SecurityException.class, () -> dispatches.confirm("reader", peer, digest));
            return response;
        }));
        assertEquals(1, checks.get());
        assertThrows(SecurityException.class, () -> dispatches.confirm("reader", peer, digest));
    }

    @Test
    void missingConfirmationRevocationAndUnknownOutcomeNeverAuthorizeARead() {
        assertThrows(SecurityException.class, () -> dispatches.send(command, request, () -> {}, () -> response));
        assertThrows(SecurityException.class, () -> dispatches.send(command, request, () -> {
            throw new SecurityException("Dataset pin expired");
        }, () -> {
            assertThrows(SecurityException.class, () -> dispatches.confirm("reader", peer, digest));
            return response;
        }));
        var attempts = new AtomicInteger();
        assertThrows(IllegalStateException.class, () -> dispatches.send(command, request, () -> {}, () -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("Transport closed");
        }));
        assertEquals(1, attempts.get());
        assertThrows(SecurityException.class, () -> dispatches.confirm("reader", peer, digest));
    }
}
