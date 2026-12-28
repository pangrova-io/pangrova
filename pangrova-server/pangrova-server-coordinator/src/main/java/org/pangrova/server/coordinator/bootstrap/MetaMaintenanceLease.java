package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.metastore.client.ExecutionOwnerOperation;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ExecutionAcquireMaintenance;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ExecutionReleaseMaintenance;
import org.pangrova.protocol.meta.v1.ExecutionRenewMaintenance;
import org.pangrova.protocol.meta.v1.MaintenanceTerm;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/** Only maintenance-control. Table and file leases belong to their own publication authorities. */
@org.pangrova.common.concurrency.ThreadSafe
final class MetaMaintenanceLease implements DistributedLease {
    private static final String KEY = "maintenance-control";
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private final Function<MetaCallDeadline, MetaExecutionAnchorStore.Authority> authority;
    private ExecutionOwnerOperation unresolved;

    MetaMaintenanceLease(Function<MetaCallDeadline, MetaExecutionAnchorStore.Authority> authority) {
        this.authority = java.util.Objects.requireNonNull(authority, "authority");
    }

    static String holder(CoordinatorProcessFence process) {
        var id = process.getIdentity();
        return id.getCoordinatorId() + "/" + id.getIncarnation() + "/" + process.getGeneration()
                + "/" + process.getToken();
    }

    private record Recovered(ExecutionOwnerMutationRequest request, MaintenanceTerm receipt) {}

    private record Call(MetaExecutionAnchorStore.Authority selected, Instant deadline, MetaCallDeadline budget,
                        Recovered recovered) {
        void requireLive() {
            selected.requireReady().accept(budget);
            budget.requireLive();
        }
    }

    private Call begin(String key) {
        if (!KEY.equals(key)) throw new IllegalArgumentException("Expected maintenance-control");
        var deadline = MetaCallDeadline.absoluteAfter(BUDGET);
        var budget = MetaCallDeadline.start(deadline, BUDGET);
        var selected = authority.apply(budget);
        selected.requireReady().accept(budget);
        Recovered recovered = null;
        if (unresolved != null) {
            if (!unresolved.original().getOwner().equals(selected.fence())) {
                throw new IllegalStateException("Unresolved maintenance operation belongs to another process");
            }
            var status = unresolved.reconcileOwnership(deadline, selected.membership());
            if (!unresolved.unresolved() && status.hasMissing()) {
                unresolved = null;
                throw new IllegalStateException("Original maintenance deadline passed without a receipt");
            }
            if (!status.hasReceipt()) {
                throw new IllegalStateException("Maintenance operation remains unresolved");
            }
            recovered = new Recovered(unresolved.original(), status.getReceipt().getMaintenance());
            unresolved = null;
        }
        var call = new Call(selected, deadline, budget, recovered);
        call.requireLive();
        return call;
    }

    private Call begin(String key, String expected) {
        var call = begin(key);
        if (!holder(call.selected().fence()).equals(expected)) {
            throw new IllegalArgumentException("Wrong maintenance process");
        }
        return call;
    }

    @Override
    public synchronized Optional<LeaseEntry> tryAcquire(String key, String owner, Duration duration) {
        long millis = millis(duration);
        var call = begin(key, owner);
        var present = current(call);
        if (call.recovered() != null && call.recovered().request().hasAcquireMaintenance()) {
            return present.filter(call.recovered().receipt()::equals).map(MetaMaintenanceLease::entry);
        }
        if (present.isPresent()) {
            return present.filter(term -> term.getHolder().equals(call.selected().fence()))
                    .map(MetaMaintenanceLease::entry);
        }
        return mutate(call, action().setAcquireMaintenance(
                ExecutionAcquireMaintenance.newBuilder().setLeaseMillis(millis))).map(MetaMaintenanceLease::entry);
    }

    @Override
    public synchronized boolean tryRenew(String key, String owner, long epoch, Duration duration) {
        long millis = millis(duration);
        var call = begin(key, owner);
        var renewal = ExecutionRenewMaintenance.newBuilder().setEpoch(epoch).setLeaseMillis(millis).build();
        if (call.recovered() != null && renewal.equals(call.recovered().request().getRenewMaintenance())) {
            return current(call).filter(call.recovered().receipt()::equals).isPresent();
        }
        return mutate(call, action().setRenewMaintenance(renewal)).isPresent();
    }

    @Override
    public synchronized boolean release(String key, String owner, long epoch) {
        var call = begin(key, owner);
        var release = ExecutionReleaseMaintenance.newBuilder().setEpoch(epoch).build();
        if (call.recovered() != null && call.recovered().request().hasReleaseMaintenance()
                && release.equals(call.recovered().request().getReleaseMaintenance())) {
            return call.recovered().receipt().getReleased();
        }
        return mutate(call, action().setReleaseMaintenance(release)).isPresent();
    }

    @Override
    public synchronized Optional<LeaseEntry> currentHolder(String key) {
        return current(begin(key)).map(MetaMaintenanceLease::entry);
    }

    private static Optional<MaintenanceTerm> current(Call call) {
        var response = call.selected().client().readMaintenanceTerm(call.deadline());
        call.requireLive();
        if (!response.hasObservation()) throw new IllegalStateException("Maintenance observation unavailable");
        var cut = response.getObservation();
        if (cut.hasMissing() || cut.getTerm().getReleased()) return Optional.empty();
        var expiry = MetaWireCodec.decodeInstant(cut.getTerm().getExpiresAt());
        if (!expiry.isAfter(MetaWireCodec.decodeInstant(cut.getObservedAt()))) return Optional.empty();
        if (!expiry.isAfter(Instant.now())) throw new IllegalStateException("Expired maintenance observation");
        return Optional.of(cut.getTerm());
    }

    private Optional<MaintenanceTerm> mutate(Call call, ExecutionOwnerMutationRequest.Builder action) {
        var operation = call.selected().client().begin(action.build(), call.deadline());
        call.requireLive();
        try {
            var result = operation.submit();
            call.requireLive();
            if (result.hasRejected() && result.getRejected().getReason() == ExecutionOwnerRejected.Reason.CONFLICT) {
                return Optional.empty();
            }
            if (!result.hasReceipt()) throw new IllegalStateException("Maintenance operation not confirmed");
            var term = result.getReceipt().getMaintenance();
            if (!term.getReleased() && !MetaWireCodec.decodeInstant(term.getExpiresAt()).isAfter(Instant.now())) {
                throw new IllegalStateException("Expired maintenance grant");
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

    private static LeaseEntry entry(MaintenanceTerm term) {
        return new LeaseEntry(KEY, holder(term.getHolder()), term.getEpoch(),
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
