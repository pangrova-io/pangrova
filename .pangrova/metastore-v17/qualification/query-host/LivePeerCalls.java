package org.pangrova.metastore.client;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall.SimpleForwardingClientCall;
import io.grpc.InternalConfigurator;
import io.grpc.InternalConfiguratorRegistry;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.QueryJournalMutationRequest;
import org.pangrova.protocol.meta.v1.ReadQueryJournalAcceptanceRequest;
import org.pangrova.server.coordinator.bootstrap.LiveQueryPeers;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** Count requests on both hosts without altering caller, deadlines or responses. */
final class LivePeerCalls implements ClientInterceptor, LiveQueryPeers.Calls {
    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong reserved = new AtomicLong();
    private final AtomicLong reads = new AtomicLong();

    static LivePeerCalls install() {
        var monitor = new LivePeerCalls();
        InternalConfiguratorRegistry.setConfigurators(List.of(new InternalConfigurator() {
            @Override
            public void configureChannelBuilder(ManagedChannelBuilder<?> builder) {
                builder.intercept(monitor);
            }
        }));
        return monitor;
    }

    @Override public long lookups() { return reads.get(); }
    @Override public long admissions() { return accepted.get(); }
    @Override public long statementStarts() { return reserved.get(); }

    @Override
    public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method, CallOptions options, Channel next) {
        return new SimpleForwardingClientCall<>(next.newCall(method, options)) {
            @Override
            public void sendMessage(Q request) {
                if (request instanceof QueryJournalMutationRequest journal && journal.hasCommit()) accepted.incrementAndGet();
                if (request instanceof ExecutionOwnerMutationRequest owner && owner.hasReserveCoordinatorWork()) reserved.incrementAndGet();
                if (request instanceof ReadQueryJournalAcceptanceRequest) reads.incrementAndGet();
                super.sendMessage(request);
            }
        };
    }

    static void verifyEndpoints(LiveQueryHostScenario.Deployment owner, LiveQueryHostScenario.Deployment ingress,
            MetaRoute route, QueryOwnerEndpoint a, QueryOwnerEndpoint b) {
        assertNotEquals(a.incarnation(), b.incarnation());
        assertNotEquals(a.port(), b.port());
        requirePeer(owner, route, a, b);
        requirePeer(ingress, route, b, a);
        System.out.println("PASS independently enrolled Ready QUERY peers read each other's exact endpoints");
    }

    private static void requirePeer(LiveQueryHostScenario.Deployment deployment, MetaRoute route,
            QueryOwnerEndpoint from, QueryOwnerEndpoint to) {
        try (var meta = new MetaClient(deployment.coordinator())) {
            var member = CoordinatorProcessIdentity.newBuilder().setCoordinatorId(from.coordinatorId())
                    .setIncarnation(from.incarnation()).build();
            var client = meta.coordinatorMembershipClient(route, member);
            var timeout = Duration.ofSeconds(10);
            var limit = MetaCallDeadline.absoluteAfter(timeout);
            var workflow = MetaCallDeadline.start(limit, timeout);
            var fence = client.readEnrollment(limit).getEnrollment().getMemberFence();
            var other = new ExecutionProcess(to.coordinatorId(), to.incarnation());
            assertEquals(to, client.readEndpoint(fence, other, limit, workflow).owner());
        }
    }
}
