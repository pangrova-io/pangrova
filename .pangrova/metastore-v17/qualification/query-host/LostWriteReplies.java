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
import org.pangrova.protocol.meta.v1.QueryJournalAcceptedFrameObservation;
import org.pangrova.protocol.meta.v1.QueryJournalWriteCommit;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptanceResponse;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptedFrameResponse;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.QualityWrite;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Withhold only the real third Iceberg head and the corresponding status reply, never the request. */
final class LostWriteReplies implements ClientInterceptor {
    private static final List<SourceAuthorityMutationReceipt> COMMIT = new CopyOnWriteArrayList<>();
    private static final List<SourceAuthorityMutationReceipt> STATUS = new CopyOnWriteArrayList<>();
    private static final List<QueryJournalWriteCommit> RECOVERED = new CopyOnWriteArrayList<>();
    private static final List<QueryJournalAcceptedFrameObservation> FRAMES = new CopyOnWriteArrayList<>();

    static void install() {
        InternalConfiguratorRegistry.setConfigurators(List.of(new InternalConfigurator() {
            @Override
            public void configureChannelBuilder(ManagedChannelBuilder<?> builder) {
                builder.intercept(new LostWriteReplies());
            }
        }));
    }

    static void verify(QualityWrite mode, Optional<QueryJournalWrite> receipt) {
        int count = mode == QualityWrite.WARNING ? 1 : 0;
        assertEquals(count, COMMIT.size());
        assertEquals(count, STATUS.size());
        assertEquals(count, RECOVERED.size());
        assertEquals(count, FRAMES.size());
        assertEquals(count == 1, receipt.isPresent());
        if (count == 0) return;
        var committed = COMMIT.get(0);
        var observed = RECOVERED.get(0);
        var pair = FRAMES.get(0).getWriteFrames();
        assertEquals(16, pair.getRedoEventId().size());
        assertEquals(16, pair.getProposalEventId().size());
        assertEquals(committed, STATUS.get(0));
        assertEquals(committed.getOperationId(), observed.getOperationId());
        assertEquals(committed.getIntentSha256(), observed.getIntentSha256());
        assertEquals(committed.getOriginalDeadline(), observed.getAbsoluteDeadline());
    }

    private static boolean publication(SourceAuthorityMutationReceipt receipt) {
        return receipt.hasManagedIcebergCatalog() && receipt.getManagedIcebergCatalog().getHeadRevision() == 3;
    }

    @Override
    public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method, CallOptions options, Channel next) {
        return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
            @Override
            public void start(Listener<S> listener, Metadata headers) {
                super.start(new SimpleForwardingClientCallListener<>(listener) {
                    private boolean withhold;

                    @Override
                    public void onMessage(S value) {
                        if (value instanceof SourceAuthorityMutationResponse reply && publication(reply.getReceipt())) {
                            COMMIT.add(reply.getReceipt());
                            withhold = true;
                            return;
                        }
                        if (value instanceof ResolveSourceAuthorityResponse reply && publication(reply.getReceipt())) {
                            STATUS.add(reply.getReceipt());
                            withhold = true;
                            return;
                        }
                        if (value instanceof ReadQueryJournalAcceptanceResponse reply
                                && reply.getObservation().hasWriteCommit() && !reply.getObservation().hasTerminal()) {
                            RECOVERED.add(reply.getObservation().getWriteCommit());
                        }
                        if (value instanceof ReadQueryJournalAcceptedFrameResponse reply
                                && reply.getObservation().hasWriteFrames() && !reply.getObservation().hasTerminal()) {
                            FRAMES.add(reply.getObservation());
                        }
                        super.onMessage(value);
                    }

                    @Override
                    public void onClose(Status reply, Metadata trailers) {
                        super.onClose(withhold && reply.isOk() ? Status.UNAVAILABLE : reply, trailers);
                    }
                }, headers);
            }
        };
    }
}
