package org.pangrova.metastore.client;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorResponse;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

/** One private RPC using the client's already authenticated, directory-selected channel. */
final class CurrentAnchorClient {
    private static final Duration CALL_CAP = Duration.ofSeconds(5);
    private static final MethodDescriptor<ReadCurrentExecutionAnchorRequest, ReadCurrentExecutionAnchorResponse>
            METHOD =
            MetaWireCodec.boundedResponse(ExecutionOwnerServiceGrpc.getReadCurrentExecutionAnchorMethod(),
                    ReadCurrentExecutionAnchorResponse.parser(), CurrentAnchorReplyCodec.MAX_WIRE_BYTES);
    private final Channel channel;

    // Only the sole trusted channel manager may compose this private client.
    CurrentAnchorClient(Channel channel) {
        this.channel = Objects.requireNonNull(channel, "channel is null");
    }

    Optional<ExecutionAnchor> read(
            MetaRoute route, String executionId, Instant deadline, OptionalLong minimumRevision) {
        var budget = MetaCallDeadline.start(deadline, CALL_CAP);
        var request = CurrentAnchorReplyCodec.request(route, executionId, deadline, minimumRevision);
        var result = CurrentAnchorReplyCodec.decode(request, ClientCalls.blockingUnaryCall(channel, METHOD,
                CallOptions.DEFAULT.withDeadlineAfter(budget.remainingNanos(), TimeUnit.NANOSECONDS), request));
        budget.requireLive();
        return result;
    }

}
