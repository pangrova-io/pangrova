package org.pangrova.metastore.client;

import io.grpc.Channel;
import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;

import java.time.Instant;
import java.util.function.Function;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** One immutable original. A lost mutation acknowledgement permits a resolution read only. */
record SourceMutationCall<R>(Channel channel, SourceAuthorityMutationRequest request,
        Function<SourceAuthorityMutationReceipt, R> confirmed, Function<Reason, R> rejected, R unconfirmed) {
    private static final int MAX_FRAME = 64 * 1024;

    /** A B-tree build alone carries the observer roster (64 KiB), prepare (12 KiB) and capture (2 KiB). */
    int maxRequestBytes() {
        if (request.hasLanceOfficialBtree()) {
            var body = request.getLanceOfficialBtree().getCanonicalOriginalBody();
            if (!body.isEmpty() && body.byteAt(0) == 2) return 80 * 1024;
        }
        return MAX_FRAME;
    }

    /** Submit once. Resolve a lost acknowledgment only within the original workflow. */
    R mutate(Instant deadline, MetaCallDeadline workflow) {
        workflow.limit(deadline);
        try {
            var response = MetaClient.unary(channel, SourceAuthorityChecks.mutationMethod(MAX_FRAME),
                    request, MAX_FRAME, workflow);
            switch (response.getResultCase()) {
                case RECEIPT -> {
                    return confirmed.apply(response.getReceipt());
                }
                case UNAVAILABLE -> {
                    var reason = SourceAuthorityChecks.requireReason(response.getUnavailable());
                    if (reason != Reason.UNAVAILABLE) return rejected.apply(reason);
                }
                default -> throw invalid("Unexpected mutation response");
            }
        } catch (StatusRuntimeException failure) {
            if (!SourceAuthorityChecks.unknownAck(failure.getStatus().getCode())) throw failure;
        }
        return resolve(SourceAuthorityChecks.statusDeadline(deadline, workflow), workflow);
    }

    /** Never submit a second write when a receipt is missing or cannot be read. */
    R resolve(Instant statusDeadline, MetaCallDeadline workflow) {
        workflow.limit(statusDeadline);
        var response = MetaClient.unary(channel, SourceAuthorityChecks.resolutionMethod(MAX_FRAME),
                ResolveSourceAuthorityRequest.newBuilder().setOriginal(request)
                        .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build(), maxRequestBytes(), workflow);
        return switch (response.getResultCase()) {
            case RECEIPT -> confirmed.apply(response.getReceipt());
            case MISSING -> {
                SourceAuthorityChecks.requireMissing(request, statusDeadline, response.getMissing());
                yield unconfirmed;
            }
            case UNAVAILABLE -> {
                SourceAuthorityChecks.requireReason(response.getUnavailable());
                yield unconfirmed;
            }
            default -> throw invalid("Unexpected mutation status");
        };
    }
}
