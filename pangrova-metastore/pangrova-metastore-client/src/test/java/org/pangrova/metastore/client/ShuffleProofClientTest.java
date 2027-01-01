package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Deadline;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.ApplyShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ReadOriginalShuffleCustodyRequest;
import org.pangrova.protocol.meta.v1.ShuffleCustodyReceipt;
import org.pangrova.protocol.meta.v1.ShuffleCustodyRoute;
import org.pangrova.protocol.meta.v1.ShuffleCustodyServiceGrpc;
import org.pangrova.protocol.shuffle.codec.ShuffleEvidencePages;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ShuffleProofClientTest {
    private static final ByteString OP = ByteString.copyFromUtf8("0123456789abcdef");
    private static final ByteString BODY = ByteString.copyFromUtf8("original proof");
    private static final ByteString SHA = ShuffleEvidencePages.digest(BODY);
    private static final ShuffleCustodyRoute AUTH = ShuffleCustodyRoute.newBuilder()
            .setActorId("coordinator").setProcessIncarnation("original").build();
    private static final ApplyShuffleCustodyRequest APPLY = ApplyShuffleCustodyRequest.newBuilder()
            .setCanonicalIntent(BODY).setIntentSha256(SHA).build();
    private static final ReadOriginalShuffleCustodyRequest LOOKUP = ReadOriginalShuffleCustodyRequest.newBuilder()
            .setAuthority(AUTH).setOperationId(OP).setIntentSha256(SHA).build();
    private static final ShuffleCustodyReceipt RECEIPT = ShuffleCustodyReceipt.newBuilder()
            .setOperationId(OP).setIntentSha256(SHA).setCommittedRevision(2).build();

    @Test
    void applyLeavesTimeForAnExactReadAndNeverRepeatsTheMutation() {
        var lost = new Transport(Status.DEADLINE_EXCEEDED, RECEIPT);
        assertEquals(RECEIPT, lost.publish());
        assertEquals(List.of(APPLY, LOOKUP), lost.sent);
        assertTrue(lost.deadlines.get(0).isBefore(lost.deadlines.get(1)));
        var foreign = new Transport(Status.UNAVAILABLE, RECEIPT.toBuilder().clearOperationId().build());
        assertThrows(IllegalStateException.class, foreign::publish);
        assertEquals(List.of(APPLY, LOOKUP), foreign.sent);
        var pending = new Transport(Status.UNKNOWN, null);
        assertThrows(IllegalStateException.class, pending::publish);
        assertEquals(List.of(APPLY, LOOKUP), pending.sent);
        var refused = new Transport(Status.RESOURCE_EXHAUSTED, null);
        assertEquals(Status.Code.RESOURCE_EXHAUSTED,
                assertThrows(StatusRuntimeException.class, refused::publish).getStatus().getCode());
        assertEquals(List.of(APPLY), refused.sent);
    }

    private static final class Transport extends Channel {
        private final List<Object> sent = new ArrayList<>();
        private final List<Deadline> deadlines = new ArrayList<>();
        private final Status failure;
        private final ShuffleCustodyReceipt observed;

        Transport(Status failure, ShuffleCustodyReceipt observed) {
            this.failure = failure;
            this.observed = observed;
        }

        ShuffleCustodyReceipt publish() {
            var cap = Duration.ofSeconds(10);
            return ShuffleProofClient.submitOnce(this, AUTH, OP, APPLY,
                    MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(cap), cap));
        }

        @Override public String authority() { return "test"; }

        @Override
        public <Q, S> ClientCall<Q, S> newCall(MethodDescriptor<Q, S> method, CallOptions options) {
            deadlines.add(options.getDeadline());
            boolean lookup = method.getFullMethodName().equals(
                    ShuffleCustodyServiceGrpc.getReadOriginalShuffleCustodyMethod().getFullMethodName());
            return new ClientCall<>() {
                private Listener<S> reply;

                @Override public void start(Listener<S> listener, Metadata headers) { reply = listener; }
                @Override public void request(int count) {}
                @Override public void cancel(String message, Throwable cause) {}
                @Override public void sendMessage(Q request) { sent.add(request); }

                @Override
                public void halfClose() {
                    if (lookup && observed != null) reply.onMessage(method.parseResponse(observed.toByteString().newInput()));
                    reply.onClose(!lookup ? failure : observed == null ? Status.ABORTED : Status.OK, new Metadata());
                }
            };
        }
    }
}
