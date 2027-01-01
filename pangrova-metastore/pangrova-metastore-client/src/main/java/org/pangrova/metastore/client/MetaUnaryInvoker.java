package org.pangrova.metastore.client;

import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Shared bounded unary call, deadline and malformed-response boundary for Meta clients. */
final class MetaUnaryInvoker {
    private MetaUnaryInvoker() {}

    /** One bounded dispatch under an existing monotonic workflow budget. */
    static <Q extends Message, S extends Message> S invoke(Channel channel, MethodDescriptor<Q, S> method,
            Q request, int maxRequestBytes, MetaCallDeadline workflow) {
        return invoke(channel, method, request, maxRequestBytes, workflow, () -> {});
    }

    /** Mark a bounded mutation only when all preflight checks have succeeded. */
    static <Q extends Message, S extends Message> S invoke(Channel channel, MethodDescriptor<Q, S> method,
            Q request, int maxRequestBytes, MetaCallDeadline workflow, Runnable onDispatch) {
        if (request.getSerializedSize() > maxRequestBytes) {
            throw new IllegalArgumentException("Meta request exceeds method bound");
        }
        return dispatch(channel, method, request, workflow, onDispatch, false);
    }

    /** One dispatch with a fresh bounded deadline and validated response. */
    static <Q extends Message, S extends Message> S invoke(Channel channel, MethodDescriptor<Q, S> method,
            Q request, Instant absoluteDeadline, Duration cap, String invalidDescription, Consumer<S> validation) {
        return invoke(channel, method, request, MetaCallDeadline.start(absoluteDeadline, cap),
                invalidDescription, validation);
    }

    /** Validate one response under the caller's already sampled monotonic workflow deadline. */
    static <Q extends Message, S extends Message> S invoke(Channel channel, MethodDescriptor<Q, S> method,
            Q request, MetaCallDeadline workflow, String invalidDescription, Consumer<S> validation) {
        return invoke(channel, method, request, workflow, () -> {}, invalidDescription, validation);
    }

    /** Record an uncertain submission only after all local preflight checks have passed. */
    static <Q extends Message, S extends Message> S invoke(Channel channel, MethodDescriptor<Q, S> method,
            Q request, MetaCallDeadline workflow, Runnable onDispatch, String invalidDescription,
            Consumer<S> validation) {
        S response = dispatch(channel, method, request, workflow, onDispatch, false);
        return validate(response, workflow, invalidDescription, validation);
    }

    /** Keep the same authority and monotonic budget for the read-only lookup after a lost mutation reply. */
    static <Q extends Message, S extends Message> S submitBeforeLookup(Channel channel, MethodDescriptor<Q, S> method,
            Q request, int maxRequestBytes, MetaCallDeadline workflow) {
        if (request.getSerializedSize() > maxRequestBytes) {
            throw new IllegalArgumentException("Meta request exceeds method bound");
        }
        return dispatch(channel, method, request, workflow, () -> {}, true);
    }

    private static <Q extends Message, S extends Message> S dispatch(Channel channel, MethodDescriptor<Q, S> method,
            Q request, MetaCallDeadline workflow, Runnable onDispatch, boolean reserveLookup) {
        long nanos = workflow.remainingNanos();
        if (reserveLookup) nanos -= Math.min(TimeUnit.SECONDS.toNanos(2), nanos / 3);
        var options = CallOptions.DEFAULT.withDeadlineAfter(nanos, TimeUnit.NANOSECONDS);
        if (Thread.currentThread().isInterrupted()) {
            throw Status.CANCELLED.withDescription("Interrupted before Meta dispatch").asRuntimeException();
        }
        var cancellation = Contexts.statusFromCancelled(Context.current());
        if (cancellation != null) throw cancellation.asRuntimeException();
        onDispatch.run();
        S response = ClientCalls.blockingUnaryCall(channel, method, options, request);
        workflow.requireLive();
        return response;
    }

    static <S extends Message> S validate(S response, MetaCallDeadline deadline, String invalidDescription,
            Consumer<S> validation) {
        try {
            validation.accept(response);
            deadline.requireLive();
            return response;
        } catch (IllegalArgumentException | DateTimeException | ArithmeticException malformed) {
            throw Status.DATA_LOSS.withDescription(invalidDescription).withCause(malformed).asRuntimeException();
        }
    }
}
