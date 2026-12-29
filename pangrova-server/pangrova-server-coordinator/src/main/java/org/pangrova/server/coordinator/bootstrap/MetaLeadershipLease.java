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
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.Map;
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
    private final Map<String, ExecutionOwnerOperation> pending = new ConcurrentHashMap<>();
    private final Set<String> active = new HashSet<>();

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

    static MetaLeadershipLease tables(Function<MetaCallDeadline, MetaExecutionAnchorStore.Authority> authority) {
        return new MetaLeadershipLease(authority, LeadershipPurpose.TABLE_MAINTENANCE, "table-maintenance:");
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

    private record Call(String key, ByteString tableId, MetaExecutionAnchorStore.Authority selected,
                        Instant deadline, MetaCallDeadline budget,
                        Recovered recovered) {
        void requireLive() {
            selected.requireReady().accept(budget);
            budget.requireLive();
        }
    }

    // A pending operation fences its own table. Never hold a service-wide lock during an RPC.
    private <T> T execute(String key, Function<Call, T> action) {
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var budget = MetaCallDeadline.start(deadline, BUDGET);
        synchronized (active) {
            while (!active.add(key)) {
                try {
                    TimeUnit.NANOSECONDS.timedWait(active, budget.remainingNanos());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting for the original lease", interrupted);
                }
            }
        }
        try {
            budget.requireLive();
            return action.apply(begin(key, deadline, budget));
        } finally {
            synchronized (active) {
                active.remove(key);
                active.notifyAll();
            }
        }
    }

    private Call begin(String key, Instant deadline, MetaCallDeadline budget) {
        ByteString tableId = ByteString.EMPTY;
        if (purpose == LeadershipPurpose.TABLE_MAINTENANCE) {
            tableId = TableMaintenanceIdentity.parse(key, leaseKey);
        } else if (!leaseKey.equals(key)) {
            throw new IllegalArgumentException("Expected " + leaseKey);
        }
        var selected = authority.apply(budget);
        selected.requireReady().accept(budget);
        Recovered recovered = null;
        var unresolved = pending.get(key);
        if (unresolved != null) {
            if (!unresolved.original().getOwner().equals(selected.fence())) {
                throw new IllegalStateException("Unresolved leadership operation belongs to another process");
            }
            var status = unresolved.reconcileOwnership(deadline, selected.membership());
            if (!unresolved.unresolved() && status.hasMissing()) {
                pending.remove(key);
                throw new IllegalStateException("Original leadership deadline passed without a receipt");
            }
            if (!status.hasReceipt()) {
                throw new IllegalStateException("Leadership operation remains unresolved");
            }
            recovered = new Recovered(unresolved.original(), status.getReceipt().getLeadership());
            pending.remove(key);
        }
        var call = new Call(key, tableId, selected, deadline, budget, recovered);
        call.requireLive();
        return call;
    }

    private void requireProcess(Call call, String expected) {
        if (call.tableId().isEmpty() && !holder(call.selected().fence()).equals(expected)) {
            throw new IllegalArgumentException("Wrong leadership process");
        }
    }

    @Override
    public Optional<LeaseEntry> tryAcquire(String key, String owner, Duration duration) {
        long millis = millis(duration);
        return execute(key, call -> acquire(call, owner, millis));
    }

    private Optional<LeaseEntry> acquire(Call call, String owner, long millis) {
        requireProcess(call, owner);
        var acquire = ExecutionAcquireLeadership.newBuilder().setPurpose(purpose).setLeaseMillis(millis);
        if (!call.tableId().isEmpty()) {
            acquire.setTable(TableMaintenanceIdentity.target(call.tableId(), call.selected().fence(), owner));
        }
        var present = current(call);
        if (present.isPresent() && !present.get().getTable().equals(acquire.getTable())) return Optional.empty();
        if (call.recovered() != null && call.recovered().request().hasAcquireLeadership()) {
            return present.filter(call.recovered().receipt()::equals).map(this::entry);
        }
        if (present.isPresent()) {
            return present.filter(term -> term.getHolder().equals(call.selected().fence()))
                    .map(this::entry);
        }
        return mutate(call, action().setAcquireLeadership(acquire)).map(this::entry);
    }

    @Override
    public boolean tryRenew(String key, String owner, long epoch, Duration duration) {
        long millis = millis(duration);
        return execute(key, call -> renew(call, owner, epoch, millis));
    }

    private boolean renew(Call call, String owner, long epoch, long millis) {
        requireProcess(call, owner);
        var builder = ExecutionRenewLeadership.newBuilder().setPurpose(purpose).setEpoch(epoch)
                .setLeaseMillis(millis);
        if (!call.tableId().isEmpty()) {
            builder.setTable(TableMaintenanceIdentity.target(call.tableId(), call.selected().fence(), owner));
        }
        var renewal = builder.build();
        if (call.recovered() != null && renewal.equals(call.recovered().request().getRenewLeadership())) {
            return current(call).filter(call.recovered().receipt()::equals).isPresent();
        }
        return mutate(call, action().setRenewLeadership(renewal)).isPresent();
    }

    @Override
    public boolean release(String key, String owner, long epoch) {
        return execute(key, call -> release(call, owner, epoch));
    }

    private boolean release(Call call, String owner, long epoch) {
        requireProcess(call, owner);
        var builder = ExecutionReleaseLeadership.newBuilder().setPurpose(purpose).setEpoch(epoch);
        if (!call.tableId().isEmpty()) {
            builder.setTable(TableMaintenanceIdentity.target(call.tableId(), call.selected().fence(), owner));
        }
        var release = builder.build();
        if (call.recovered() != null && call.recovered().request().hasReleaseLeadership()
                && release.equals(call.recovered().request().getReleaseLeadership())) {
            return call.recovered().receipt().getReleased();
        }
        return mutate(call, action().setReleaseLeadership(release)).isPresent();
    }

    @Override
    public Optional<LeaseEntry> currentHolder(String key) {
        return execute(key, call -> current(call).map(this::entry));
    }

    private Optional<LeadershipTerm> current(Call call) {
        var client = call.selected().client();
        var response = call.tableId().isEmpty() ? client.readLeadershipTerm(purpose, call.deadline())
                : client.readTableTerm(call.tableId(), call.deadline());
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
            if (operation.unresolved()) pending.put(call.key(), operation);
        }
    }

    private static ExecutionOwnerMutationRequest.Builder action() {
        return ExecutionOwnerMutationRequest.newBuilder().setOperationId(
                ByteString.copyFromUtf8(UUID.randomUUID().toString()));
    }

    private LeaseEntry entry(LeadershipTerm term) {
        String key = term.hasTable()
                ? leaseKey + TableMaintenanceIdentity.uuid(term.getTable().getTableId()) : leaseKey;
        String owner = term.hasTable() ? term.getHolder().getIdentity().getCoordinatorId() + ":"
                + TableMaintenanceIdentity.uuid(term.getTable().getAttemptId()) : holder(term.getHolder());
        return new LeaseEntry(key, owner, term.getEpoch(),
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
