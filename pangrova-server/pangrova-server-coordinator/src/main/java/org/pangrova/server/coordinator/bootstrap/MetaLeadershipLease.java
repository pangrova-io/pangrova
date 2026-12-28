package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.metastore.client.ExecutionOwnerOperation;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ExecutionAcquireLeadership;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionReleaseLeadership;
import org.pangrova.protocol.meta.v1.ExecutionRenewLeadership;
import org.pangrova.protocol.meta.v1.LeadershipPurpose;
import org.pangrova.protocol.meta.v1.LeadershipTerm;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/** One purpose per lease instance. Table and file publication retain their own authority. */
@org.pangrova.common.concurrency.ThreadSafe
final class MetaLeadershipLease implements DistributedLease {
    private final String leaseKey;
    private final LeadershipPurpose purpose;
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final Function<MetaCallDeadline, MetaExecutionAnchorStore.Authority> authority;
    private ExecutionOwnerOperation unresolved;

    private MetaLeadershipLease(Function<MetaCallDeadline, MetaExecutionAnchorStore.Authority> authority,
                                LeadershipPurpose purpose, String leaseKey) {
        this.authority = java.util.Objects.requireNonNull(authority, "authority");
        this.purpose = purpose;
        this.leaseKey = leaseKey;
    }

    static MetaLeadershipLease maintenance(Function<MetaCallDeadline, MetaExecutionAnchorStore.Authority> authority) {
        return new MetaLeadershipLease(authority, LeadershipPurpose.MAINTENANCE_CONTROL, "maintenance-control");
    }

    static MetaLeadershipLease control(Function<MetaCallDeadline, MetaExecutionAnchorStore.Authority> authority) {
        return new MetaLeadershipLease(authority, LeadershipPurpose.COORDINATOR_LEADER, "coordinator_leader");
    }

    boolean isMaintenance() {
        return purpose == LeadershipPurpose.MAINTENANCE_CONTROL;
    }

    private String holder(CoordinatorProcessFence process) {
        if (isMaintenance()) return maintenanceHolder(process);
        var id = process.getIdentity();
        return new org.pangrova.execution.api.ownership.ExecutionProcess(
                id.getCoordinatorId(), id.getIncarnation()).leaseHolderId();
    }

    static String maintenanceHolder(CoordinatorProcessFence process) {
        var id = process.getIdentity();
        return id.getCoordinatorId() + "/" + id.getIncarnation() + "/" + process.getGeneration()
                + "/" + process.getToken();
    }

    private record Recovered(ExecutionOwnerMutationRequest request, LeadershipTerm receipt) {}

    private record Call(MetaExecutionAnchorStore.Authority selected, Instant deadline, MetaCallDeadline budget,
                        Recovered recovered) {
        void requireLive() {
            selected.requireReady().accept(budget);
            budget.requireLive();
        }
    }

    private Call begin(String key) {
        if (!leaseKey.equals(key)) throw new IllegalArgumentException("Expected " + leaseKey);
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var budget = MetaCallDeadline.start(deadline, BUDGET);
        var selected = authority.apply(budget);
        selected.requireReady().accept(budget);
        Recovered recovered = null;
        if (unresolved != null) {
            if (!unresolved.original().getOwner().equals(selected.fence())) {
                throw new IllegalStateException("Unresolved leadership operation belongs to another process");
            }
            var status = unresolved.reconcileOwnership(deadline, selected.membership());
            if (!unresolved.unresolved() && status.hasMissing()) {
                unresolved = null;
                throw new IllegalStateException("Original leadership deadline passed without a receipt");
            }
            if (!status.hasReceipt()) {
                throw new IllegalStateException("Leadership operation remains unresolved");
            }
            recovered = new Recovered(unresolved.original(), status.getReceipt().getLeadership());
            unresolved = null;
        }
        var call = new Call(selected, deadline, budget, recovered);
        call.requireLive();
        return call;
    }

    private Call begin(String key, String expected) {
        var call = begin(key);
        if (!holder(call.selected().fence()).equals(expected)) {
            throw new IllegalArgumentException("Wrong leadership process");
        }
        return call;
    }

    @Override
    public synchronized Optional<LeaseEntry> tryAcquire(String key, String owner, Duration duration) {
        long millis = millis(duration);
        var call = begin(key, owner);
        var present = current(call);
        if (call.recovered() != null && call.recovered().request().hasAcquireLeadership()) {
            return present.filter(call.recovered().receipt()::equals).map(this::entry);
        }
        if (present.isPresent()) {
            return present.filter(term -> term.getHolder().equals(call.selected().fence()))
                    .map(this::entry);
        }
        return mutate(call, action().setAcquireLeadership(
                ExecutionAcquireLeadership.newBuilder().setPurpose(purpose).setLeaseMillis(millis))).map(this::entry);
    }

    @Override
    public synchronized boolean tryRenew(String key, String owner, long epoch, Duration duration) {
        long millis = millis(duration);
        var call = begin(key, owner);
        var renewal = ExecutionRenewLeadership.newBuilder().setPurpose(purpose).setEpoch(epoch)
                .setLeaseMillis(millis).build();
        if (call.recovered() != null && renewal.equals(call.recovered().request().getRenewLeadership())) {
            return current(call).filter(call.recovered().receipt()::equals).isPresent();
        }
        return mutate(call, action().setRenewLeadership(renewal)).isPresent();
    }

    @Override
    public synchronized boolean release(String key, String owner, long epoch) {
        var call = begin(key, owner);
        var release = ExecutionReleaseLeadership.newBuilder().setPurpose(purpose).setEpoch(epoch).build();
        if (call.recovered() != null && call.recovered().request().hasReleaseLeadership()
                && release.equals(call.recovered().request().getReleaseLeadership())) {
            return call.recovered().receipt().getReleased();
        }
        return mutate(call, action().setReleaseLeadership(release)).isPresent();
    }

    @Override
    public synchronized Optional<LeaseEntry> currentHolder(String key) {
        return current(begin(key)).map(this::entry);
    }

    private Optional<LeadershipTerm> current(Call call) {
        var response = call.selected().client().readLeadershipTerm(purpose, call.deadline());
        call.requireLive();
        if (!response.hasObservation()) throw new IllegalStateException("Leadership observation unavailable");
        var cut = response.getObservation();
        if (cut.hasMissing() || cut.getTerm().getReleased()) return Optional.empty();
        var expiry = MetaWireCodec.decodeInstant(cut.getTerm().getExpiresAt());
        if (!expiry.isAfter(MetaWireCodec.decodeInstant(cut.getObservedAt()))) return Optional.empty();
        if (!expiry.isAfter(Instant.now())) throw new IllegalStateException("Expired leadership observation");
        return Optional.of(cut.getTerm());
    }

    private Optional<LeadershipTerm> mutate(Call call, ExecutionOwnerMutationRequest.Builder action) {
        var operation = call.selected().client().begin(action.build(), call.deadline());
        call.requireLive();
        try {
            var result = operation.submit();
            call.requireLive();
            if (result.hasRejected() && result.getRejected().getReason() == ExecutionOwnerRejected.Reason.CONFLICT) {
                return Optional.empty();
            }
            if (!result.hasReceipt()) throw new IllegalStateException("Leadership operation not confirmed");
            var term = result.getReceipt().getLeadership();
            if (!term.getReleased() && !MetaWireCodec.decodeInstant(term.getExpiresAt()).isAfter(Instant.now())) {
                throw new IllegalStateException("Expired leadership grant");
            }
            return Optional.of(term);
        } finally {
            if (operation.unresolved()) unresolved = operation;
        }
    }

    private static ExecutionOwnerMutationRequest.Builder action() {
        return ExecutionOwnerMutationRequest.newBuilder().setOperationId(
                ByteString.copyFromUtf8(UUID.randomUUID().toString()));
    }

    private LeaseEntry entry(LeadershipTerm term) {
        return new LeaseEntry(leaseKey, holder(term.getHolder()), term.getEpoch(),
                MetaWireCodec.decodeInstant(term.getAcquiredAt()), MetaWireCodec.decodeInstant(term.getExpiresAt()));
    }

    private static long millis(Duration duration) {
        long value = duration.toMillis();
        if (value <= 0 || !duration.equals(Duration.ofMillis(value))) {
            throw new IllegalArgumentException("Expected a positive whole millisecond lease");
        }
        return value;
    }
}
