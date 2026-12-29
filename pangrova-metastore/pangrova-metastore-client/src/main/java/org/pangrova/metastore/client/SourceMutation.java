package org.pangrova.metastore.client;

import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** Dispatch a single original and resolve an uncertain acknowledgement without repeating the mutation. */
final class SourceMutation {
    private SourceMutation() {}

    static final class Declined extends IllegalStateException {
        private static final long serialVersionUID = 1L;
        private final SourceAuthorityUnavailable.Reason reason;

        Declined(SourceAuthorityUnavailable.Reason reason) {
            super("Source mutation declined: " + reason);
            this.reason = reason;
        }

        SourceAuthorityUnavailable.Reason reason() { return reason; }
    }

    static SourceAuthorityMutationReceipt submit(Channel channel, SourceAuthorityMutationRequest request,
            Instant deadline, MetaCallDeadline budget, int maxFrame) {
        budget.limit(deadline);
        var dispatched = new AtomicBoolean();
        try {
            var reply = MetaUnaryInvoker.invoke(channel, SourceAuthorityChecks.mutationMethod(maxFrame),
                    request, maxFrame, budget, () -> dispatched.set(true));
            if (reply.hasReceipt()) return reply.getReceipt();
            if (!reply.hasUnavailable()) throw invalid("Missing source mutation disposition");
            var reason = SourceAuthorityChecks.requireReason(reply.getUnavailable());
            if (reason != SourceAuthorityUnavailable.Reason.DEADLINE
                    && reason != SourceAuthorityUnavailable.Reason.UNAVAILABLE) {
                throw new Declined(reason);
            }
        } catch (StatusRuntimeException failure) {
            if (!dispatched.get() || !SourceAuthorityChecks.unknownAck(failure.getStatus().getCode())) {
                throw failure;
            }
        }
        if (Thread.currentThread().isInterrupted() || Context.current().isCancelled()) {
            throw new IllegalStateException("Source mutation cancelled without a receipt");
        }
        var status = SourceAuthorityChecks.statusDeadline(deadline, budget);
        budget.limit(status);
        var resolved = MetaClient.unary(channel, SourceAuthorityChecks.resolutionMethod(maxFrame),
                ResolveSourceAuthorityRequest.newBuilder().setOriginal(request)
                        .setStatusDeadline(MetaWireCodec.encodeInstant(status)).build(), maxFrame, budget);
        if (resolved.hasReceipt()) return resolved.getReceipt();
        if (resolved.hasMissing()) {
            SourceAuthorityChecks.requireMissing(request, status, resolved.getMissing());
        } else if (resolved.hasUnavailable()) {
            SourceAuthorityChecks.requireReason(resolved.getUnavailable());
        } else {
            throw invalid("Missing source mutation status");
        }
        throw new IllegalStateException("Source mutation is unconfirmed");
    }
}
