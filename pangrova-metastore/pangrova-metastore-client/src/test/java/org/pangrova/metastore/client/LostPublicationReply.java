package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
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
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Drop a real committed reply after strict decoding, before delivery to the client. */
final class LostPublicationReply implements ClientInterceptor {
    private final List<Object> requests = new CopyOnWriteArrayList<>();
    private volatile SourceAuthorityMutationReceipt dropped;

    static LiveManagedIcebergCatalog.Publication verify(MetaClientConfig tls, MetaRoute route,
            ManagedIcebergCatalogIntentCodec.Intent intent, String operationId, long expectedRevision)
            throws Exception {
        var transport = LiveTaskWindowRecovery.setupChannel(tls);
        try {
            var fault = new LostPublicationReply();
            var client = new ManagedIcebergCatalogAuthorityClient(ClientInterceptors.intercept(transport, fault),
                    route, intent.coordinatorCertificate());
            var operation = ByteString.copyFromUtf8(operationId);
            var limit = Duration.ofSeconds(10);
            var deadline = Instant.now().plus(limit);
            var result = client.mutate(intent, operation, deadline, MetaCallDeadline.start(deadline, limit));
            var committed = assertInstanceOf(ManagedIcebergCatalogAuthorityClient.Committed.class, result,
                    result::toString);
            assertNotNull(fault.dropped);
            assertEquals(operation, fault.dropped.getOperationId());
            var outcome = fault.dropped.getManagedIcebergCatalog();
            assertEquals(intent.action().tag(), outcome.getAction());
            assertEquals(intent.action().namespace(), outcome.getNamespace());
            assertEquals(expectedRevision, outcome.getNamespaceRevision());
            assertEquals(0, outcome.getHeadRevision());
            assertEquals(expectedRevision, committed.receipt().namespaceRevision());
            assertEquals(0, committed.receipt().headRevision());
            assertEquals(2, fault.requests.size());
            var mutation = assertInstanceOf(SourceAuthorityMutationRequest.class, fault.requests.get(0));
            var resolution = assertInstanceOf(ResolveSourceAuthorityRequest.class, fault.requests.get(1));
            assertEquals(mutation, resolution.getOriginal());
            return new LiveManagedIcebergCatalog.Publication(intent, operation, deadline, fault.dropped);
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
                    private SourceAuthorityMutationReceipt pending;

                    @Override
                    public void onMessage(S message) {
                        if (message instanceof SourceAuthorityMutationResponse response && response.hasReceipt()) {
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
