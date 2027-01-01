package org.pangrova.metastore.client;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerRequest;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Withhold a real Rust success from the SDK after decoding, before application delivery. */
@ThreadSafe
final class LostExecutionOwnerReply implements ClientInterceptor {
    // One intercepted channel per scenario. gRPC callbacks publish the trace and OK receipt to the caller.
    private final List<Object> requests = new CopyOnWriteArrayList<>();
    private volatile ExecutionOwnerMutationReceipt dropped;

    private LostExecutionOwnerReply() {}

    static ExecutionOwnerMutationReceipt verify(MetaClientConfig tls, MetaRoute route,
            ExecutionOwnerMutationRequest action, ExecutionOwnerMutationRequest original) throws Exception {
        var transport = LiveTaskWindowRecovery.setupChannel(tls);
        try {
            var fault = new LostExecutionOwnerReply();
            var client = new ExecutionOwnerClient(ClientInterceptors.intercept(transport, fault),
                    route, original.getOwner(), 8);
            var operation = client.begin(action, MetaWireCodec.decodeInstant(original.getAbsoluteDeadline()));
            assertEquals(original, operation.original());
            var failure = assertThrows(StatusRuntimeException.class, operation::submit);
            assertEquals(Status.Code.UNAVAILABLE, failure.getStatus().getCode());
            assertNotNull(fault.dropped);
            assertTrue(operation.unresolved());
            assertThrows(IllegalStateException.class, operation::submit);
            var recovered = operation.resolve(LiveTenantCapacity.deadline());
            assertTrue(recovered.hasReceipt(), recovered::toString);
            assertEquals(fault.dropped, recovered.getReceipt());
            assertFalse(operation.unresolved());
            assertEquals(2, fault.requests.size());
            assertEquals(original, fault.requests.get(0));
            var resolution = assertInstanceOf(ResolveExecutionOwnerRequest.class, fault.requests.get(1));
            assertEquals(original, resolution.getOriginal());
            return recovered.getReceipt();
        } finally {
            assertTrue(transport.shutdown().awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Override
    public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method, CallOptions options, Channel next) {
        return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
            @Override
            public void sendMessage(Q request) {
                requests.add(request);
                super.sendMessage(request);
            }

            @Override
            public void start(Listener<S> listener, Metadata headers) {
                super.start(new SimpleForwardingClientCallListener<>(listener) {
                    private ExecutionOwnerMutationReceipt pending;

                    @Override
                    public void onMessage(S message) {
                        if (message instanceof ExecutionOwnerMutationResponse response && response.hasReceipt()) {
                            pending = response.getReceipt();
                            return;
                        }
                        super.onMessage(message);
                    }

                    @Override
                    public void onClose(Status status, Metadata trailers) {
                        if (pending != null && status.isOk()) {
                            dropped = pending;
                            super.onClose(Status.UNAVAILABLE, trailers);
                            return;
                        }
                        super.onClose(status, trailers);
                    }
                }, headers);
            }
        };
    }
}
