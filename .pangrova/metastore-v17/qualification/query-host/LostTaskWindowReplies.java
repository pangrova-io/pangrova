package org.pangrova.metastore.client;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener;
import io.grpc.InternalConfigurator;
import io.grpc.InternalConfiguratorRegistry;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.protocol.meta.v1.ResolveTaskWindowRequest;
import org.pangrova.protocol.meta.v1.ResolveTaskWindowResponse;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowMutationResponse;
import org.pangrova.protocol.meta.v1.TaskWindowServiceGrpc;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/** Isolated qualification JVM only. Lose each Rust OK after decoding, before the real Coordinator receives it. */
final class LostTaskWindowReplies implements ClientInterceptor {
    private final List<Object> requests = new CopyOnWriteArrayList<>();
    private final List<TaskWindowMutationReceipt> lost = new CopyOnWriteArrayList<>();
    private final List<TaskWindowMutationReceipt> resolved = new CopyOnWriteArrayList<>();

    private final boolean unresolved;

    private LostTaskWindowReplies(boolean unresolved) {
        this.unresolved = unresolved;
    }

    static LostTaskWindowReplies install(boolean unresolved) {
        var fault = new LostTaskWindowReplies(unresolved);
        InternalConfiguratorRegistry.setConfigurators(List.of(new InternalConfigurator() {
            @Override
            public void configureChannelBuilder(ManagedChannelBuilder<?> builder) {
                builder.intercept(fault);
            }
        }));
        return fault;
    }

    void verify(List<TaskWindowMutationRequest> custody) {
        assertEquals(2 * custody.size(), requests.size());
        assertEquals(custody.size(), lost.size());
        assertEquals(lost, resolved);
        if (unresolved) {
            var held = resolved.get(resolved.size() - 1);
            assertEquals(true, held.hasDispatched());
            assertEquals(false, held.getReleased());
            assertEquals(1, held.getSlotsReserved());
            assertEquals(1L, held.getCreditsUsed());
        }
        for (int i = 0; i < custody.size(); i++) {
            var original = custody.get(i);
            assertEquals(original, requests.get(2 * i));
            var lookup = assertInstanceOf(ResolveTaskWindowRequest.class, requests.get(2 * i + 1));
            assertEquals(original, lookup.getOriginal());
            assertEquals(original.getAbsoluteDeadline(), lookup.getStatusDeadline());
            assertEquals(original.getOperationId(), lost.get(i).getOperationId());
            assertEquals(original.getIntentSha256(), lost.get(i).getIntentSha256());
            if (unresolved && original.hasDispatch()) {
                System.out.println("PASS lost Dispatch and ResolveTaskWindow replies, no release or resubmission, "
                        + "one charged slot at revision " + lost.get(i).getAppliedRevision());
                continue;
            }
            System.out.println("PASS " + original.getActionCase() + " submitted once, lost Rust OK recovered by "
                    + "one ResolveTaskWindow at revision " + lost.get(i).getAppliedRevision());
        }
    }

    @Override
    public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method, CallOptions options, Channel next) {
        String rpc = method.getFullMethodName();
        var call = next.newCall(method, options);
        if (!rpc.equals(TaskWindowServiceGrpc.getMutateTaskWindowMethod().getFullMethodName())
                && !rpc.equals(TaskWindowServiceGrpc.getResolveTaskWindowMethod().getFullMethodName())) return call;
        return new SimpleForwardingClientCall<>(call) {
            @Override
            public void sendMessage(Q request) {
                requests.add(request);
                super.sendMessage(request);
            }

            @Override
            public void start(Listener<S> listener, Metadata headers) {
                super.start(new SimpleForwardingClientCallListener<>(listener) {
                    private TaskWindowMutationReceipt withheld;

                    @Override
                    public void onMessage(S message) {
                        if (message instanceof TaskWindowMutationResponse result && result.hasReceipt()) {
                            withheld = result.getReceipt();
                            return;
                        }
                        if (message instanceof ResolveTaskWindowResponse result && result.hasReceipt()) {
                            resolved.add(result.getReceipt());
                            if (unresolved && result.getReceipt().hasDispatched()) {
                                withheld = result.getReceipt();
                                return;
                            }
                        }
                        super.onMessage(message);
                    }

                    @Override
                    public void onClose(Status status, Metadata trailers) {
                        if (withheld != null && status.isOk()) {
                            if (rpc.equals(TaskWindowServiceGrpc.getMutateTaskWindowMethod().getFullMethodName())) {
                                lost.add(withheld);
                            }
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
