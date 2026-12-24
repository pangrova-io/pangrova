package org.pangrova.metastore.client;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.ExecutionAnchorReadServiceGrpc;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorRequest;
import org.pangrova.protocol.meta.v1.ReadCurrentExecutionAnchorResponse;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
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
            strictMethod();
    private final Channel channel;

    // Only the sole trusted channel manager may compose this private client.
    CurrentAnchorClient(Channel channel) {
        this.channel = Objects.requireNonNull(channel, "channel is null");
    }

    Optional<ExecutionAnchor> read(
            MetaRoute route, String executionId, Instant deadline, OptionalLong minimumRevision) {
        long started = System.nanoTime();
        Instant wallStarted = Instant.now();
        Duration budget = Duration.between(wallStarted, deadline);
        if (budget.isNegative() || budget.isZero()) {
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        }
        if (budget.compareTo(CALL_CAP) > 0) {
            budget = CALL_CAP;
        }
        long nanos = budget.toNanos();
        var request = CurrentAnchorReplyCodec.request(route, executionId, deadline, minimumRevision);
        long remaining = nanos - (System.nanoTime() - started);
        if (remaining <= 0) {
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        }
        var result = CurrentAnchorReplyCodec.decode(request, ClientCalls.blockingUnaryCall(channel, METHOD,
                CallOptions.DEFAULT.withDeadlineAfter(remaining, TimeUnit.NANOSECONDS), request));
        Instant completed = Instant.now();
        if (System.nanoTime() - started >= nanos || completed.isBefore(wallStarted)
                || !completed.isBefore(deadline)) {
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        }
        return result;
    }

    private static MethodDescriptor<ReadCurrentExecutionAnchorRequest, ReadCurrentExecutionAnchorResponse>
            strictMethod() {
        var generated = ExecutionAnchorReadServiceGrpc.getReadCurrentExecutionAnchorMethod();
        return generated.toBuilder(generated.getRequestMarshaller(),
                new MethodDescriptor.Marshaller<ReadCurrentExecutionAnchorResponse>() {
                    @Override
                    public InputStream stream(ReadCurrentExecutionAnchorResponse value) {
                        return new ByteArrayInputStream(value.toByteArray());
                    }

                    @Override
                    public ReadCurrentExecutionAnchorResponse parse(InputStream stream) {
                        try {
                            return CurrentAnchorReplyCodec.parseCanonical(
                                    stream.readNBytes(CurrentAnchorReplyCodec.MAX_WIRE_BYTES + 1));
                        } catch (IOException | IllegalArgumentException e) {
                            throw Status.DATA_LOSS.withDescription("Invalid canonical Meta response").withCause(e)
                                    .asRuntimeException();
                        }
                    }
                }).build();
    }
}
