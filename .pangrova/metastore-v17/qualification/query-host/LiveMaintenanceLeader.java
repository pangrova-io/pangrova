package org.pangrova.server.coordinator.bootstrap;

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
import io.grpc.StatusRuntimeException;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.metastore.client.CoordinatorMembershipSession;
import org.pangrova.metastore.client.ExecutionOwnerClient;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationResponse;
import org.pangrova.protocol.meta.v1.ExecutionOwnerServiceGrpc;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerRequest;
import org.pangrova.protocol.meta.v1.ResolveExecutionOwnerResponse;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Isolated JVM only. Hide a successful Rust reply after decoding without replacing either authority. */
public final class LiveMaintenanceLeader implements ClientInterceptor {
    private static final String KEY = "maintenance-control";
    private final AtomicBoolean lose = new AtomicBoolean();
    private final List<ExecutionOwnerMutationRequest> sent = new CopyOnWriteArrayList<>();
    private final List<ExecutionOwnerMutationRequest> lookedUp = new CopyOnWriteArrayList<>();
    private final List<ExecutionOwnerMutationReceipt> recovered = new CopyOnWriteArrayList<>();
    private volatile ExecutionOwnerMutationReceipt dropped;

    private LiveMaintenanceLeader() {}

    public static LiveMaintenanceLeader install(ClientInterceptor turnover) {
        var fault = new LiveMaintenanceLeader();
        InternalConfiguratorRegistry.setConfigurators(List.of(new InternalConfigurator() {
            @Override
            public void configureChannelBuilder(ManagedChannelBuilder<?> builder) {
                builder.intercept(fault, turnover);
            }
        }));
        return fault;
    }

    static MetaLeadershipLease lease(ExecutionOwnerClient client, CoordinatorMembershipSession session) {
        var selected = new MetaExecutionAnchorStore.Authority(client, session.expectedPrivatePeerFence(),
                Optional.of(session), session::requireConfirmedReady);
        return MetaLeadershipLease.maintenance(budget -> selected);
    }

    public void verify(ExecutionOwnerClient first, CoordinatorMembershipSession a,
            ExecutionOwnerClient second, CoordinatorMembershipSession b, Runnable checkSuccessor) {
        var lease = lease(first, a);
        var other = lease(second, b);
        var owner = MetaLeadershipLease.maintenanceHolder(a.expectedPrivatePeerFence());
        var peer = MetaLeadershipLease.maintenanceHolder(b.expectedPrivatePeerFence());
        var active = new MaintenanceLeaderElection(lease, owner);
        var standby = new MaintenanceLeaderElection(other, peer);
        var duration = active.leaseDuration();
        assertTrue(lease.currentHolder(KEY).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> lease.currentHolder("table"));
        assertThrows(IllegalArgumentException.class, () -> lease.tryAcquire("file", owner, duration));
        assertThrows(IllegalArgumentException.class, () -> lease.tryRenew("table", owner, 1, duration));
        assertThrows(IllegalArgumentException.class, () -> lease.release("other", owner, 1));
        assertThrows(IllegalArgumentException.class, () -> lease.tryAcquire(KEY, peer, duration));
        assertThrows(IllegalArgumentException.class, () -> lease.tryAcquire(KEY, owner, Duration.ofNanos(1)));
        assertTrue(sent.isEmpty());
        System.out.println("PASS maintenance-only key, exact process and integral duration before any mutation");

        lost(active::tryAcquireOrRenew, active::tryAcquireOrRenew);
        long epoch = active.verifiedHeldEpoch().orElseThrow();
        var grant = lease.currentHolder(KEY).orElseThrow();
        assertEquals(epoch, grant.epoch());
        var recovery = new MetaScheduledQualityRecovery(budget -> new MetaExecutionAnchorStore.Authority(
                first, a.expectedPrivatePeerFence(), Optional.of(a), a::requireConfirmedReady));
        int previous = sent.size();
        recovery.advance(epoch);
        assertEquals(previous + 1, sent.size());
        var scan = sent.get(previous).getCloseExpiredScheduledQuality();
        assertEquals(epoch, scan.getMaintenanceEpoch());
        assertFalse(scan.hasAfter());
        System.out.println("PASS leadership scheduler polled one initial recovery page at " + epoch);
        assertTrue(standby.acquireOrRenewEpoch().isEmpty());
        lost(() -> active.renewHeldEpoch(epoch), () -> active.renewHeldEpoch(epoch));
        var renewed = lease.currentHolder(KEY).orElseThrow();
        assertEquals(grant.epoch(), renewed.epoch());
        assertEquals(grant.acquiredAt(), renewed.acquiredAt());
        assertTrue(renewed.expiresAt().isAfter(grant.expiresAt()));
        lost(() -> lease.release(KEY, owner, epoch), () -> lease.release(KEY, owner, epoch));
        assertTrue(lease.currentHolder(KEY).isEmpty());
        long successor = standby.acquireOrRenewEpoch().orElseThrow();
        assertTrue(successor > epoch);
        assertFalse(active.holdsEpoch(epoch));
        assertFalse(active.renewHeldEpoch(epoch));
        assertFalse(active.release());
        assertTrue(standby.holdsEpoch(successor));
        assertTrue(standby.release());
        System.out.println("PASS real MaintenanceLeaderElection, renew, handoff and predecessor rejection at "
                + epoch + " -> " + successor);

        var shortLease = Duration.ofMillis(1200);
        int count = sent.size();
        loseReply(() -> lease.tryAcquire(KEY, owner, shortLease));
        var receipt = dropped;
        var expiry = MetaWireCodec.decodeInstant(receipt.getLeadership().getExpiresAt());
        await().atMost(Duration.ofSeconds(4)).until(() -> Instant.now().isAfter(expiry));
        assertTrue(other.currentHolder(KEY).isEmpty());
        long replacement = standby.acquireOrRenewEpoch().orElseThrow();
        assertTrue(replacement > receipt.getLeadership().getEpoch());
        assertTrue(lease.tryAcquire(KEY, owner, shortLease).isEmpty());
        assertEquals(count + 2, sent.size());
        assertEquals(sent.get(count), lookedUp.get(lookedUp.size() - 1));
        assertEquals(receipt, recovered.get(recovered.size() - 1));
        assertTrue(standby.holdsEpoch(replacement));
        assertTrue(standby.release());
        System.out.println("PASS expired original receipt did not restore leadership or replace epoch " + replacement);
        var original = new MetaExecutionAnchorStore.Authority(first, a.expectedPrivatePeerFence(),
                Optional.of(a), a::requireConfirmedReady);
        var selected = new AtomicReference<>(original);
        var changing = MetaLeadershipLease.maintenance(budget -> selected.get());
        int statuses = lookedUp.size();
        int mutations = sent.size();
        loseReply(() -> changing.tryAcquire(KEY, owner, duration));
        selected.set(new MetaExecutionAnchorStore.Authority(second, b.expectedPrivatePeerFence(),
                Optional.of(b), b::requireConfirmedReady));
        var failure = assertThrows(IllegalStateException.class, () -> changing.tryAcquire(KEY, peer, duration));
        assertEquals("Unresolved leadership operation belongs to another process", failure.getMessage());
        assertEquals(statuses, lookedUp.size());
        assertEquals(mutations + 1, sent.size());
        selected.set(original);
        var held = changing.tryAcquire(KEY, owner, duration).orElseThrow();
        assertEquals(owner, held.holderId());
        assertEquals(dropped.getLeadership().getEpoch(), held.epoch());
        assertEquals(sent.get(mutations), lookedUp.get(statuses));
        assertEquals(statuses + 1, lookedUp.size());
        assertEquals(mutations + 1, sent.size());
        assertTrue(changing.release(KEY, owner, held.epoch()));
        System.out.println("PASS only the original admitted process could resolve its pending grant");
        checkControl(first, a, second, b, duration, checkSuccessor);
    }

    private void checkControl(ExecutionOwnerClient first, CoordinatorMembershipSession a,
                              ExecutionOwnerClient second, CoordinatorMembershipSession b, Duration duration,
                              Runnable checkSuccessor) {
        var owner = process(a);
        var peer = process(b);
        var control = MetaLeadershipLease.control(budget -> new MetaExecutionAnchorStore.Authority(
                first, a.expectedPrivatePeerFence(), Optional.of(a), a::requireConfirmedReady));
        var other = MetaLeadershipLease.control(budget -> new MetaExecutionAnchorStore.Authority(
                second, b.expectedPrivatePeerFence(), Optional.of(b), b::requireConfirmedReady));
        String key = "coordinator_leader";
        assertTrue(control.currentHolder(key).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> control.tryAcquire(KEY, owner, duration));
        assertThrows(IllegalArgumentException.class, () -> control.tryAcquire(key, peer, duration));
        lost(() -> control.tryAcquire(key, owner, duration).isPresent(),
                () -> control.tryAcquire(key, owner, duration).isPresent());
        var grant = other.currentHolder(key).orElseThrow();
        assertEquals(owner, grant.holderId());
        assertTrue(other.tryAcquire(key, peer, duration).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> control.release(key, peer, grant.epoch()));
        assertFalse(other.release(key, peer, grant.epoch()));
        assertEquals(grant, other.currentHolder(key).orElseThrow());
        var maintenance = lease(second, b);
        String maintainer = MetaLeadershipLease.maintenanceHolder(b.expectedPrivatePeerFence());
        var job = maintenance.tryAcquire(KEY, maintainer, duration).orElseThrow();
        assertFalse(control.release(key, owner, job.epoch()));
        assertFalse(maintenance.release(KEY, maintainer, grant.epoch()));
        assertTrue(control.tryRenew(key, owner, grant.epoch(), duration));
        assertTrue(control.release(key, owner, grant.epoch()));
        var replacement = other.tryAcquire(key, peer, duration).orElseThrow();
        assertTrue(replacement.epoch() > grant.epoch());
        assertFalse(control.release(key, owner, grant.epoch()));
        assertFalse(control.tryRenew(key, owner, grant.epoch(), duration));
        assertEquals(replacement, control.currentHolder(key).orElseThrow());
        checkSuccessor.run();
        assertEquals(replacement, control.currentHolder(key).orElseThrow());
        assertEquals(job, maintenance.currentHolder(KEY).orElseThrow());
        assertTrue(other.release(key, peer, replacement.epoch()));
        assertTrue(control.currentHolder(key).isEmpty());
        assertTrue(maintenance.release(KEY, maintainer, job.epoch()));
        System.out.println("PASS independent control and maintenance terms, lost reply and stale process rejection");
    }

    static String process(CoordinatorMembershipSession session) {
        var id = session.expectedPrivatePeerFence().getIdentity();
        return new org.pangrova.execution.api.ownership.ExecutionProcess(
                id.getCoordinatorId(), id.getIncarnation()).leaseHolderId();
    }

    private void lost(java.util.function.BooleanSupplier submit, java.util.function.BooleanSupplier reconcile) {
        int mutations = sent.size();
        int statuses = lookedUp.size();
        loseReply(submit::getAsBoolean);
        var receipt = dropped;
        assertEquals(mutations + 1, sent.size());
        var original = sent.get(mutations);
        assertEquals(original.getOperationId(), receipt.getOperationId());
        loseReply(reconcile::getAsBoolean);
        assertEquals(mutations + 1, sent.size());
        assertTrue(reconcile.getAsBoolean());
        assertEquals(mutations + 1, sent.size());
        assertEquals(statuses + 2, lookedUp.size());
        assertEquals(List.of(original, original), lookedUp.subList(statuses, statuses + 2));
        assertEquals(List.of(receipt, receipt), recovered.subList(statuses, statuses + 2));
        System.out.println("PASS " + original.getActionCase() + " lost mutation and first status reply, "
                + "one mutation and two exact resolves at " + receipt.getAppliedRevision());
    }

    private void loseReply(Runnable call) {
        assertTrue(lose.compareAndSet(false, true));
        var failure = assertThrows(StatusRuntimeException.class, call::run);
        assertEquals(Status.Code.UNAVAILABLE, failure.getStatus().getCode());
        assertFalse(lose.get());
    }

    @Override
    public <Q, S> ClientCall<Q, S> interceptCall(MethodDescriptor<Q, S> method, CallOptions options, Channel next) {
        var rpc = method.getFullMethodName();
        var call = next.newCall(method, options);
        boolean mutate = rpc.equals(ExecutionOwnerServiceGrpc.getMutateExecutionOwnerMethod().getFullMethodName());
        if (!mutate && !rpc.equals(ExecutionOwnerServiceGrpc.getResolveExecutionOwnerMethod().getFullMethodName())) {
            return call;
        }
        return new SimpleForwardingClientCall<>(call) {
            @Override
            public void sendMessage(Q request) {
                if (request instanceof ExecutionOwnerMutationRequest mutation) sent.add(mutation);
                if (request instanceof ResolveExecutionOwnerRequest status) lookedUp.add(status.getOriginal());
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
                        } else if (message instanceof ResolveExecutionOwnerResponse response && response.hasReceipt()) {
                            pending = response.getReceipt();
                            recovered.add(pending);
                        }
                        if (pending == null || !lose.get()) super.onMessage(message);
                    }

                    @Override
                    public void onClose(Status status, Metadata trailers) {
                        if (pending != null && status.isOk() && lose.compareAndSet(true, false)) {
                            if (mutate) dropped = pending;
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
