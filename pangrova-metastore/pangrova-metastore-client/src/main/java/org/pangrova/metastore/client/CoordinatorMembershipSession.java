package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorBeginDrain;
import org.pangrova.protocol.meta.v1.CoordinatorCommitInvalidation;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;
import org.pangrova.protocol.meta.v1.WorkerReadCut;
import org.pangrova.protocol.meta.v1.CoordinatorMarkReady;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorRegister;
import org.pangrova.protocol.meta.v1.CoordinatorRegistration;
import org.pangrova.protocol.meta.v1.CoordinatorRenew;
import org.pangrova.protocol.meta.v1.CoordinatorRetire;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;

import static org.pangrova.metastore.client.CoordinatorMembershipClient.HARD_OPERATION_BUDGET;

/** One local Coordinator's original hard lease. This is not the cache-readiness or singleton-control authority. */
@Internal
public final class CoordinatorMembershipSession {
    private final CoordinatorMembershipClient client;
    private final CoordinatorRegistration registration;
    private final long leaseMillis;
    private final LongSupplier monotonicClock;
    @GuardedBy("this")
    private CoordinatorMembershipMutationRequest pending;
    private long pendingEnrollmentCut;
    private long pendingLeaseStartNanos;
    private Instant pendingLeaseStartWall;
    private Instant pendingLeaseLatestWall;
    // The peer check can read the last acknowledged immutable identity without waiting on an RPC.
    private volatile CoordinatorMembershipReceipt current;
    private MetaCallDeadline leaseDeadline;
    private boolean terminal;
    private final AdmissionGate gate = new AdmissionGate();
    @GuardedBy("this")
    private Optional<WorkerWatchPosition> catalogPosition = Optional.empty();
    @GuardedBy("this")
    private WorkerReadCut catalogCut;
    private PendingCatalogInstall pendingCatalogInstall;

    private record PendingCatalogInstall(WorkerReadCut cut, long epoch, CatalogPublication publication) {
        PendingCatalogInstall {
            Objects.requireNonNull(publication, "publication");
        }
    }

    /**
     * One prepared, in-memory snapshot exchange. Only the original successful catalog
     * receipt may publish it. No caller-supplied code executes under the admission monitor.
     */
    public static final class CatalogPublication {
        public static final CatalogPublication UNCHANGED = new CatalogPublication(() -> true);
        private final BooleanSupplier exchange;

        private CatalogPublication(BooleanSupplier exchange) {
            this.exchange = exchange;
        }

        /** Prepares a compare-and-set that runs only when the catalog snapshot is published. */
        public static <T> CatalogPublication replace(AtomicReference<T> target, T expected, T replacement) {
            Objects.requireNonNull(target, "target");
            Objects.requireNonNull(expected, "expected");
            Objects.requireNonNull(replacement, "replacement");
            return new CatalogPublication(() -> target.compareAndSet(expected, replacement));
        }

        /** Returns false if another installation already replaced the prepared base. */
        public boolean publish() {
            return exchange.getAsBoolean();
        }
    }

    CoordinatorMembershipSession(CoordinatorMembershipClient client, CoordinatorRegistration registration,
            Duration lease) {
        this(client, registration, lease, System::nanoTime);
    }

    CoordinatorMembershipSession(CoordinatorMembershipClient client, CoordinatorRegistration registration,
            Duration lease, LongSupplier monotonicClock) {
        this.client = Objects.requireNonNull(client);
        this.monotonicClock = Objects.requireNonNull(monotonicClock);
        this.registration = Objects.requireNonNull(registration);
        CoordinatorMembershipIntentCodec.registrationSha256(registration);
        leaseMillis = Objects.requireNonNull(lease).toMillis();
        if (leaseMillis <= 0) throw new IllegalArgumentException("Invalid Coordinator hard lease");
    }

    /** Single existing bounded hard operation budget for host scheduling and serialized membership. */
    public static Duration hardOperationBudget() {
        return HARD_OPERATION_BUDGET;
    }

    /** Register this new process using the member observed at the authenticated enrollment cut. */
    public synchronized CoordinatorMembershipReceipt register(Instant deadline) {
        requireAvailable();
        if (current != null) throw new IllegalStateException("Coordinator membership already initialized");
        var register = CoordinatorRegister.newBuilder().setRegistration(registration).setLeaseMillis(leaseMillis);
        return enter(base().setRegister(register).build(), deadline);
    }

    /** Read under a fixed complete catalog cut; hard renewals may continue while
     * the original verified descriptors are fetched and installed.
     */
    public VerifiedCoordinatorCatalogBaseline readCatalogBaseline(
            CoordinatorCatalogBaselineClient.Limits limits, Instant deadline) {
        CoordinatorMembershipReceipt member;
        long epoch;
        synchronized (this) {
            requireAvailable();
            requireLive();
            epoch = gate.invalidate();
            member = current;
        }
        return client.readCatalogBaseline(member, limits, deadline).boundToReadEpoch(epoch);
    }

    /** Current original provider policy for an actual fixed baseline, without a fresh workflow anchor. */
    public VerifiedCoordinatorCatalogConfigPolicy readCatalogConfigPolicy(
            VerifiedCoordinatorCatalogBaseline baseline) {
        return readCatalogConfigPolicy(baseline.cut(), baseline.workflowDeadline(), baseline.localReadEpoch());
    }

    /** Same original selected policy for an actual incremental interval. */
    public VerifiedCoordinatorCatalogConfigPolicy readCatalogConfigPolicy(
            VerifiedCoordinatorCatalogInvalidation interval) {
        return readCatalogConfigPolicy(interval.cut(), interval.workflowDeadline(), interval.localReadEpoch());
    }

    /** Fresh actual same-source policy after complete local baseline installation, before MarkReady. */
    public void confirmCatalogConfigPolicy(VerifiedCoordinatorCatalogBaseline baseline,
            VerifiedCoordinatorCatalogConfigPolicy first) {
        CoordinatorCatalogConfigPolicyClient.requireUnchanged(first, readCatalogConfigPolicy(baseline));
    }

    /** Fresh actual same-source policy after exact local incremental installation, before CommitInvalidation. */
    public void confirmCatalogConfigPolicy(VerifiedCoordinatorCatalogInvalidation interval,
            VerifiedCoordinatorCatalogConfigPolicy first) {
        CoordinatorCatalogConfigPolicyClient.requireUnchanged(first, readCatalogConfigPolicy(interval));
    }

    private VerifiedCoordinatorCatalogConfigPolicy readCatalogConfigPolicy(
            WorkerReadCut cut, MetaCallDeadline workflow, long epoch) {
        CoordinatorMembershipReceipt member;
        synchronized (this) {
            requireAvailable();
            requireLive();
            requireCurrentInstall(epoch, workflow::requireLive);
            member = current;
        }
        var result = client.readCatalogConfigPolicy(member, cut, workflow);
        synchronized (this) {
            // A concurrent renewal suspends admission across its RPC. Check its actual
            // outcome and the original workflow after it leaves the mutation monitor.
            requireLive();
            requireCurrentInstall(epoch, workflow::requireLive);
            if (!registeredLeaseLive()
                    || current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED
                    && current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY) {
                throw new IllegalStateException("Current Coordinator hard admission unavailable for catalog config");
            }
            return result;
        }
    }

    /** Only the host's actual cache owner calls this after complete verified local installation. */
    public CoordinatorMembershipReceipt markReady(VerifiedCoordinatorCatalogBaseline installed, Instant deadline) {
        return markReady(installed, deadline, CatalogPublication.UNCHANGED);
    }

    /** Retains the prepared local projection with this exact operation through an unknown result. */
    public synchronized CoordinatorMembershipReceipt markReady(VerifiedCoordinatorCatalogBaseline installed,
            Instant deadline, CatalogPublication publication) {
        requireAvailable();
        requireLive();
        if (current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED
                && current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY) {
            throw new IllegalStateException("Coordinator cannot install a new catalog baseline");
        }
        if (installed.localReadEpoch() != gate.epoch()) {
            throw new IllegalStateException("Superseded local baseline before Coordinator readiness");
        }
        installed.requireLive();
        var complete = installed.complete();
        return enter(base().setMarkReady(CoordinatorMarkReady.newBuilder().setExpected(current.getFence())
                .setBaseline(complete.getBaseline()).setCompletedSeal(complete.getCompletedSeal())).build(),
                boundedDeadline(deadline, installed.cut(), installed.workflowDeadline()),
                () -> requireCurrentInstall(installed.localReadEpoch(), installed::requireLive),
                new PendingCatalogInstall(installed.cut(), installed.localReadEpoch(), publication));
    }

    /** Read only the journal interval selected by the same durable member's installed watermark. */
    public VerifiedCoordinatorCatalogInvalidation readCatalogInvalidation(int maximumBytes, Instant deadline) {
        return readCatalogInvalidation(maximumBytes, deadline, false);
    }

    /**
     * Periodic observation of the installed journal position. A verified empty interval leaves
     * that position and its existing admission unchanged. A change or failed verification fences
     * that local installation before returning to the host. A poll never restores readiness.
     */
    public VerifiedCoordinatorCatalogInvalidation pollCatalogInvalidation(int maximumBytes, Instant deadline) {
        return readCatalogInvalidation(maximumBytes, deadline, true);
    }

    private VerifiedCoordinatorCatalogInvalidation readCatalogInvalidation(int maximumBytes, Instant deadline,
            boolean poll) {
        CoordinatorMembershipReceipt member;
        Optional<WorkerWatchPosition> previous;
        WorkerReadCut previousCut;
        long epoch;
        synchronized (this) {
            requireAvailable();
            requireLive();
            if (catalogCut == null || current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY) {
                throw new IllegalStateException("Exact complete local catalog baseline required");
            }
            epoch = poll ? gate.epoch() : gate.invalidate();
            member = current;
            previous = catalogPosition;
            previousCut = catalogCut;
        }
        try {
            var result = client.readCatalogInvalidation(member, previous, maximumBytes, deadline);
            requireContinuousInterval(previousCut, result);
            if (!poll) return result.boundToReadEpoch(epoch);
            // A renewal can hold the mutation monitor while it waits for an RPC.
            // Fence a changed interval first so that renewal cannot republish
            // the old catalog. The gate never acquires the mutation monitor.
            boolean changed = !result.records().isEmpty();
            if (changed) epoch = gate.fenceChanged(epoch);
            synchronized (this) {
                requireAvailable();
                requireLive();
                result.requireLive();
                if (catalogCut != previousCut) throw new IllegalStateException("Superseded local catalog poll");
                gate.requirePoll(epoch, changed);
                return result.boundToReadEpoch(epoch);
            }
        } catch (RuntimeException failure) {
            if (poll) gate.invalidateIfCurrent(epoch);
            throw failure;
        }
    }

    private static void requireContinuousInterval(WorkerReadCut previousCut,
            VerifiedCoordinatorCatalogInvalidation result) {
        var next = result.cut();
        if (!previousCut.getRoute().equals(next.getRoute()) || previousCut.getGeneration() != next.getGeneration()
                || previousCut.getActivationVersion() != next.getActivationVersion()
                || !MetaWireCodec.covers(previousCut.getApplied(), next.getApplied())) {
            throw new IllegalStateException("Catalog activation changed; complete resync required");
        }
        for (var event : result.records()) {
            var producing = event.getPosition().getProducingLog();
            if (!MetaWireCodec.covers(previousCut.getApplied(), producing)
                    || Long.compareUnsigned(producing.getIndex(), previousCut.getApplied().getIndex()) <= 0) {
                throw new IllegalStateException("Catalog event was already inside the installed previous cut");
            }
        }
    }

    /** Only the original cache owner invokes this after exact local interval installation. */
    public CoordinatorMembershipReceipt commitInvalidation(VerifiedCoordinatorCatalogInvalidation installed,
            Instant deadline) {
        return commitInvalidation(installed, deadline, CatalogPublication.UNCHANGED);
    }

    /** A pending interval owns its local publication until the same original receipt is known. */
    public synchronized CoordinatorMembershipReceipt commitInvalidation(
            VerifiedCoordinatorCatalogInvalidation installed, Instant deadline, CatalogPublication publication) {
        try {
            requireAvailable();
            requireLive();
            if (catalogCut == null || current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                    || installed.localReadEpoch() != gate.epoch()) {
                throw new IllegalStateException("Exact current local invalidation installation required");
            }
            installed.requireLive();
            var page = installed.page();
            return enter(base().setCommitInvalidation(CoordinatorCommitInvalidation.newBuilder()
                    .setExpected(current.getFence()).setProgress(page.getProgress())
                    .setCompletedSeal(page.getCompletedSeal())).build(),
                    boundedDeadline(deadline, installed.cut(), installed.workflowDeadline()),
                    () -> requireCurrentInstall(installed.localReadEpoch(), installed::requireLive),
                    new PendingCatalogInstall(installed.cut(), installed.localReadEpoch(), publication));
        } finally {
            gate.finishInstallation(installed.localReadEpoch());
        }
    }

    private static Instant boundedDeadline(Instant requested, WorkerReadCut cut, MetaCallDeadline workflow) {
        Instant sampled = Instant.now();
        Instant monotonicExpiry = sampled.plusNanos(workflow.remainingNanos());
        Instant expiry = MetaWireCodec.decodeInstant(cut.getExpiresAt());
        if (monotonicExpiry.isBefore(expiry)) expiry = monotonicExpiry;
        return requested.isAfter(expiry) ? expiry : requested;
    }

    /** Close local catalog readiness immediately; never wait on the request serialization monitor. */
    public void invalidateCatalogReadiness() { gate.invalidate(); }

    /**
     * The mutation monitor owns the installed cut and serializes RPCs. This shorter monitor
     * orders invalidation with publication, including when renewal has suspended both readers.
     * It never enters the mutation monitor, consults the lease clock or performs I/O.
     */
    private static final class AdmissionGate {
        private volatile Admission registered;
        private volatile Admission ready;
        @GuardedBy("this")
        private boolean catalogReady;
        @GuardedBy("this")
        private MembershipTransition transition;
        @GuardedBy("this")
        private MembershipTransition registration;
        @GuardedBy("this")
        private long epoch = 1;

        synchronized long epoch() {
            return epoch;
        }

        synchronized long invalidate() {
            ready = null;
            finishTransition();
            catalogReady = false;
            epoch = Math.incrementExact(epoch);
            return epoch;
        }

        synchronized void invalidateIfCurrent(long expected) {
            if (epoch == expected) invalidate();
        }

        synchronized long fenceChanged(long expected) {
            requirePoll(expected, false);
            var previous = ready;
            long selected = invalidate();
            if (previous != null) transition = new MembershipTransition(previous, selected);
            return selected;
        }

        synchronized void requirePoll(long expected, boolean changed) {
            if (epoch != expected || (!changed && !catalogReady)) {
                throw new IllegalStateException("Superseded local catalog poll");
            }
        }

        synchronized void suspendForRpc(boolean renew, boolean drain) {
            if ((renew || drain) && registered != null) {
                registration = new MembershipTransition(registered, 0);
            }
            if (renew && ready != null) transition = new MembershipTransition(ready, 0);
            ready = null;
            registered = null;
        }

        synchronized void finishMembershipChange() {
            if (registration != null) {
                registration.complete(registered);
                registration = null;
            }
            // A renewal concurrent with a changed interval cannot restore the old catalog cut.
            if (transition != null && (transition.installation == 0 || registered == null)) finishTransition();
        }

        synchronized void finishInstallation(long selectedEpoch) {
            if (transition != null && transition.installation == selectedEpoch) finishTransition();
        }

        private void finishTransition() {
            if (transition != null) {
                transition.complete(ready);
                transition = null;
            }
        }

        synchronized boolean publish(Admission member, PendingCatalogInstall install, boolean liveInstall) {
            if (member == null || member.lifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY) {
                catalogReady = false;
            } else if (install != null) {
                catalogReady = liveInstall && install.epoch() == epoch
                        && !Thread.currentThread().isInterrupted() && install.publication().publish();
            }
            registered = member;
            ready = catalogReady ? member : null;
            return catalogReady;
        }
    }

    // A waiter joins only an already selected renewal or a verified nonempty interval.
    // Failure completes it without a grant. Later resolution cannot revive that waiter.
    private static final class MembershipTransition {
        private final Admission previous;
        private final long installation;
        private final CountDownLatch completed = new CountDownLatch(1);
        private Admission confirmed;

        MembershipTransition(Admission previous, long installation) {
            this.previous = previous;
            this.installation = installation;
        }

        void complete(Admission current) {
            confirmed = current;
            completed.countDown();
        }

        Admission await(MetaCallDeadline workflow) {
            long remaining = Math.min(previous.deadline().remainingNanos(), workflow.remainingNanos());
            try {
                if (!completed.await(remaining, TimeUnit.NANOSECONDS)) {
                    throw new IllegalStateException("Coordinator membership transition wait expired");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Coordinator membership transition wait interrupted", interrupted);
            }
            previous.deadline().requireLive();
            if (confirmed == null || !previous.fence().equals(confirmed.fence())
                    || Long.compareUnsigned(confirmed.revision(), previous.revision()) <= 0) {
                throw new IllegalStateException("Original Coordinator membership transition was not confirmed");
            }
            return confirmed;
        }
    }

    private void requireCurrentInstall(long expectedEpoch, Runnable requireDeadline) {
        requireDeadline.run();
        if (expectedEpoch != gate.epoch()) {
            throw new IllegalStateException("Superseded local catalog installation");
        }
    }

    private record Admission(MetaCallDeadline deadline, CoordinatorProcessFence fence,
            CoordinatorMemberLifecycle lifecycle, long revision, Instant clockFloor) {
        boolean live() {
            try {
                deadline.requireLive();
                return true;
            } catch (RuntimeException expired) {
                return false;
            }
        }
    }

    // Execution apply rejects timestamps below the committed registry clock. Observe a single
    // acknowledged lease without taking the mutation monitor while an RPC might be in flight.
    boolean provesExecutionDeadline(ExecutionOwnerClient executions, Instant deadline, long missingRevision) {
        Admission member = gate.registered;
        return member != null
                && (member.lifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                        || member.lifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING)
                && client.sharesSelectedExecutionOwner(executions, member.fence())
                && !member.clockFloor().isBefore(deadline)
                && Long.compareUnsigned(missingRevision, member.revision()) >= 0
                && member.live() && member == gate.registered;
    }

    /** Current hard Ready and the same still-installed local baseline. No network/long monitor. */
    public boolean readyLeaseLive() {
        Admission observed = gate.ready;
        return observed != null && observed.live() && observed == gate.ready;
    }

    /** Recheck Ready for a tenant read or an accepted query, joining at most one selected transition. */
    public void requireConfirmedReady(MetaCallDeadline workflow) {
        requireConfirmedAdmission(workflow, true);
    }

    /** Recheck an existing execution across one hard renewal or drain. Grants no new admission. */
    public void requireConfirmedRegistration(MetaCallDeadline workflow) {
        requireConfirmedAdmission(workflow, false);
    }

    /** Only already entered operations may join an acknowledged drain or its in-flight renewal. */
    public void requireConfirmedDraining(MetaCallDeadline workflow) {
        var member = requireConfirmedAdmission(workflow, false);
        if (member.lifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING) {
            throw new IllegalStateException("Coordinator drain has not been confirmed");
        }
    }

    private Admission requireConfirmedAdmission(MetaCallDeadline workflow, boolean ready) {
        Admission admitted;
        MembershipTransition selected;
        synchronized (gate) {
            admitted = ready ? gate.ready : gate.registered;
            selected = ready ? gate.transition : gate.registration;
        }
        if (admitted == null && selected != null) admitted = selected.await(workflow);
        requireSourceAdmission(admitted, ready, workflow);
        return admitted;
    }

    /**
     * Select exactly one pending-status lookup or a fresh renewal under the current
     * mutation owner. The absolute budget is sampled only after any competing
     * catalog mutation physically exits this same serialization boundary.
     */
    public synchronized Optional<CoordinatorMembershipReceipt> maintainLease() {
        Instant deadline = Instant.now().plus(HARD_OPERATION_BUDGET);
        return pending != null ? resolvePending(deadline) : Optional.of(renew(deadline));
    }

    /** Renew only the live current original process lease. */
    public synchronized CoordinatorMembershipReceipt renew(Instant deadline) {
        requireAvailable();
        requireLive();
        try {
            return enter(base().setRenew(CoordinatorRenew.newBuilder().setExpected(current.getFence())
                    .setLeaseMillis(leaseMillis)).build(), deadline);
        } finally {
            gate.finishMembershipChange();
        }
    }

    /** Stop membership readiness without claiming physical drain. */
    public synchronized CoordinatorMembershipReceipt beginDrain(Instant deadline) {
        requireAvailable();
        requireLive();
        if (current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED
                && current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY) {
            throw new IllegalStateException("Coordinator cannot begin another drain");
        }
        try {
            var drain = CoordinatorBeginDrain.newBuilder().setExpected(current.getFence());
            return enter(base().setBeginDrain(drain).build(), deadline);
        } finally {
            gate.finishMembershipChange();
        }
    }

    /** Retiring the registry member proves no physical query, task or provider drain. */
    public synchronized CoordinatorMembershipReceipt retire(Instant deadline) {
        requireAvailable();
        requireLive();
        if (current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING) {
            throw new IllegalStateException("Coordinator must first enter original drain");
        }
        return enter(base().setRetire(CoordinatorRetire.newBuilder().setExpected(current.getFence())).build(),
                deadline);
    }

    /** Final drain after the host has joined its lease owner. No further maintenance can settle an unknown ACK. */
    public synchronized CoordinatorMembershipReceipt beginDrainForShutdown(Instant deadline) {
        return settleForShutdown(deadline, this::beginDrain);
    }

    /** Final retirement of the original draining member, with no mutation replay or extra budget. */
    public synchronized CoordinatorMembershipReceipt retireForShutdown(Instant deadline) {
        return settleForShutdown(deadline, this::retire);
    }

    private CoordinatorMembershipReceipt settleForShutdown(Instant deadline,
            Function<Instant, CoordinatorMembershipReceipt> mutation) {
        requireAvailable();
        var budget = MetaCallDeadline.start(deadline, HARD_OPERATION_BUDGET);
        try {
            return mutation.apply(deadline);
        } catch (StatusRuntimeException | MissingAcknowledgement failure) {
            if (pending == null || Thread.currentThread().isInterrupted()
                    || failure instanceof StatusRuntimeException transport
                    && transport.getStatus().getCode() != Status.Code.UNAVAILABLE) {
                throw failure;
            }
            // Enrollment and the original lease can only narrow the status deadline.
            // Retain the original request, including its exact action, operation ID and intent.
            Instant original = MetaWireCodec.decodeInstant(pending.getAbsoluteDeadline());
            budget.limit(original);
            Instant cutoff = Instant.now().plusNanos(budget.remainingNanos());
            return resolvePending(cutoff.isBefore(original) ? cutoff : original, budget::requireLive)
                    .orElseThrow(() -> failure);
        }
    }

    private static final class MissingAcknowledgement extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        MissingAcknowledgement() {
            super("Coordinator membership acknowledgement unavailable");
        }
    }

    /** Exact original operation only; missing or unavailable remains suspended and never resends. */
    public synchronized Optional<CoordinatorMembershipReceipt> resolvePending(Instant statusDeadline) {
        return resolvePending(statusDeadline, () -> {});
    }

    private Optional<CoordinatorMembershipReceipt> resolvePending(Instant statusDeadline, Runnable afterRead) {
        if (pending == null || terminal) throw new IllegalStateException("No unresolved Coordinator operation");
        observePendingLease();
        var response = client.resolve(pending, capHardDeadline(statusDeadline, null));
        afterRead.run();
        return response.hasReceipt() ? Optional.of(accept(response.getReceipt())) : Optional.empty();
    }

    /** The exact last acknowledged own identity for fresh private peer correlation, never authorization. */
    public CoordinatorProcessFence expectedPrivatePeerFence() {
        var expected = current;
        if (expected == null) {
            throw new IllegalStateException("No exact acknowledged Coordinator process for private peer verification");
        }
        return expected.getFence();
    }

    /** Only a currently Ready Coordinator with the installed original catalog may produce new query identity. */
    public VerifiedCoordinatorSourceActor requireNewQueryOwner(ExecutionOwnerClient executions,
            ExecutionAnchor expected, MetaCallDeadline workflow) {
        return readSourceActor(executions, expected, workflow, true);
    }

    /** Existing entered operations may finish under a still-live Ready/Draining exact original owner.
     * The actual server must independently validate the original operation and its journal/fence. */
    public VerifiedCoordinatorSourceActor requireExistingExecutionOwner(ExecutionOwnerClient executions,
            ExecutionAnchor expected, MetaCallDeadline workflow) {
        return readSourceActor(executions, expected, workflow, false);
    }

    private VerifiedCoordinatorSourceActor readSourceActor(ExecutionOwnerClient executions,
            ExecutionAnchor expected, MetaCallDeadline workflow, boolean newQuery) {
        Objects.requireNonNull(executions);
        Objects.requireNonNull(expected);
        Objects.requireNonNull(workflow);
        Admission admitted = newQuery ? gate.ready : gate.registered;
        requireSourceAdmission(admitted, newQuery, workflow);
        var identity = admitted.fence().getIdentity();
        if (!expected.ownerId().equals(identity.getCoordinatorId())
                || !expected.ownerIncarnation().equals(identity.getIncarnation())
                || !client.sharesSelectedExecutionOwner(executions, admitted.fence())) {
            throw new IllegalArgumentException("Different original selected Coordinator/ExecutionOwner channel");
        }
        workflow.limit(Instant.now().plusNanos(admitted.deadline().remainingNanos()));
        Instant deadline = capHardDeadline(Instant.now().plusNanos(workflow.remainingNanos()), admitted.deadline());
        var self = client.readEnrollment(deadline);
        if (!self.hasEnrollment() || !self.getEnrollment().getMemberFence().equals(admitted.fence())) {
            throw new IllegalStateException("Current exact Coordinator enrollment unavailable");
        }
        requireSourceAdmission(admitted, newQuery, workflow);
        var observed = executions.read(expected.executionId(), deadline);
        if (!observed.hasObservation() || !observed.getObservation().hasOwner()
                || newQuery && observed.getObservation().getOwner().getRecoveryDrainState() != 0) {
            throw new IllegalStateException("Current exact original execution owner unavailable");
        }
        var observation = observed.getObservation();
        var actual = observation.getOwner().getAnchor();
        Instant acquired = MetaWireCodec.decodeInstant(actual.getAcquiredAt());
        Instant expires = MetaWireCodec.decodeInstant(actual.getExpiresAt());
        Instant sampled = MetaWireCodec.decodeInstant(observation.getObservedAt());
        if (!actual.getExecutionId().equals(expected.executionId())
                || !actual.getOwnerId().equals(expected.ownerId())
                || !actual.getOwnerIncarnation().equals(expected.ownerIncarnation())
                || actual.getFencingToken() != expected.fencingToken() || !acquired.equals(expected.acquiredAt())
                || !expires.isAfter(sampled) || !expires.isAfter(Instant.now())) {
            throw new IllegalStateException("Original execution owner no longer holds the exact live anchor");
        }
        workflow.limit(expires);
        requireSourceAdmission(admitted, newQuery, workflow);
        var selected = self.getEnrollment();
        var owner = new SourceCatalogIntentCodec.DdlOwner(new ExecutionAnchor(actual.getExecutionId(),
                actual.getOwnerId(), actual.getOwnerIncarnation(), actual.getFencingToken(), acquired, expires),
                java.util.HexFormat.of().formatHex(selected.getCertificateSha256().toByteArray()),
                selected.getEnrollmentRevision());
        return new VerifiedCoordinatorSourceActor(owner, () -> requireSourceAdmission(admitted, newQuery, workflow));
    }

    private void requireSourceAdmission(Admission admitted, boolean newQuery, MetaCallDeadline workflow) {
        workflow.requireLive();
        if (admitted == null || !admitted.live()
                || admitted.lifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                        && (newQuery || admitted.lifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING)
                || admitted != (newQuery ? gate.ready : gate.registered)) {
            throw new IllegalStateException("Current exact Coordinator hard admission unavailable");
        }
    }

    /** Identity inputs selected by real current reads, not authorization or proof of an entered effect. */
    public static final class VerifiedCoordinatorSourceActor {
        private final SourceCatalogIntentCodec.DdlOwner owner;
        private final Runnable requireCurrent;

        private VerifiedCoordinatorSourceActor(SourceCatalogIntentCodec.DdlOwner owner, Runnable requireCurrent) {
            this.owner = owner;
            this.requireCurrent = requireCurrent;
        }

        public SourceCatalogIntentCodec.DdlOwner owner() {
            requireCurrent.run();
            return owner;
        }
    }

    /** A known live exact hard lease, not new SQL, task or singleton-control authority. */
    public boolean registeredLeaseLive() {
        Admission observed = gate.registered;
        return observed != null && observed.live() && observed == gate.registered;
    }

    public synchronized boolean hasUnresolvedOperation() {
        return pending != null;
    }

    private CoordinatorMembershipReceipt enter(CoordinatorMembershipMutationRequest action, Instant deadline) {
        return enter(action, deadline, () -> {}, null);
    }

    private CoordinatorMembershipReceipt enter(CoordinatorMembershipMutationRequest action, Instant deadline,
            Runnable beforeMutation, PendingCatalogInstall install) {
        gate.suspendForRpc(action.hasRenew(), action.hasBeginDrain());
        // One cap covers both the exact enrollment round trip and mutation. A catalog workflow
        // may materialize for longer outside this monitor, but cannot monopolize hard renewal here.
        long started = monotonicClock.getAsLong();
        Instant wall = Instant.now();
        deadline = capHardDeadline(deadline, current == null ? null : leaseDeadline);
        var workflow = MetaCallDeadline.fromOriginalSample(deadline, HARD_OPERATION_BUDGET,
                wall, started, wall, Instant::now, monotonicClock);
        var selected = client.readEnrollment(deadline, workflow);
        if (!selected.hasEnrollment()) throw new IllegalStateException("Current Coordinator enrollment unavailable");
        long applied = selected.getEnrollment().getRootApplied().getIndex();
        if (current != null && Long.compareUnsigned(applied, current.getAppliedRevision()) < 0) {
            throw new IllegalStateException("Coordinator enrollment predates its acknowledged membership");
        }
        var original = client.prepare(action, selected.getEnrollment(), deadline);
        if (current != null) requireLive();
        // Freeze before exactly one direct request. A transport exception or
        // unavailable response cannot authorize any alternate operation.
        beforeMutation.run();
        workflow.requireLive();
        // A status read may have its own transport deadline, but it cannot restart this lease.
        long leaseStartNanos = monotonicClock.getAsLong();
        Instant leaseStartWall = Instant.now();
        var response = client.mutate(original, workflow,
                () -> recordDispatch(original, install, applied, leaseStartNanos, leaseStartWall));
        if (response.hasReceipt()) return accept(response.getReceipt());
        if (response.hasRejected()) {
            pending = null;
            pendingCatalogInstall = null;
            var reason = response.getRejected().getReason();
            var superseded = switch (reason) {
                case BASELINE_SUPERSEDED -> true;
                case PERMISSION_DENIED, STALE_ROUTE, CLOCK_REGRESSION, CONFLICT, FENCED, INVALID_TRANSITION,
                        CAPACITY -> false;
                case REJECTION_UNSPECIFIED, UNRECOGNIZED ->
                        throw new IllegalArgumentException("Unknown Coordinator rejection");
            };
            if (superseded && install != null) {
                invalidateCatalogReadiness();
                catalogCut = null;
                gate.publish(currentAdmission(), null, false);
                throw new IllegalStateException("Exact catalog proof superseded; fresh complete baseline required");
            }
            terminal = true;
            current = null;
            leaseDeadline = null;
            throw new IllegalStateException("Coordinator membership rejected: " + reason);
        }
        // Any in-band unavailable result leaves the original submission unproven:
        // only an explicit rejection can establish that nothing was dispatched.
        throw switch (response.getUnavailable().getReason()) {
            case REASON_UNSPECIFIED, NO_QUORUM, UNAVAILABLE, STALE_ROUTE, PERMISSION_DENIED, DEADLINE_EXCEEDED,
                    CAPACITY, UNRECOGNIZED -> new MissingAcknowledgement();
        };
    }

    // Freeze only after the last local dispatch check. The caller still serializes this exact RPC.
    private synchronized void recordDispatch(CoordinatorMembershipMutationRequest original,
            PendingCatalogInstall install, long applied, long leaseStartNanos, Instant leaseStartWall) {
        pendingEnrollmentCut = applied;
        pendingLeaseStartNanos = leaseStartNanos;
        pendingLeaseStartWall = leaseStartWall;
        pendingLeaseLatestWall = leaseStartWall;
        pending = original;
        pendingCatalogInstall = install;
    }

    private static Instant capHardDeadline(Instant requested, MetaCallDeadline currentLease) {
        Instant now = Instant.now();
        Instant bounded = now.plus(HARD_OPERATION_BUDGET);
        if (currentLease != null) {
            Instant leaseExpiry = now.plusNanos(currentLease.remainingNanos());
            if (leaseExpiry.isBefore(bounded)) bounded = leaseExpiry;
        }
        return requested.isBefore(bounded) ? requested : bounded;
    }

    private void observePendingLease() {
        Instant now = Instant.now();
        if (now.isBefore(pendingLeaseLatestWall) || monotonicClock.getAsLong() - pendingLeaseStartNanos < 0) {
            pendingLeaseStartWall = null;
        }
        pendingLeaseLatestWall = now;
    }

    private MetaCallDeadline originalLease(Instant expiry) {
        observePendingLease();
        if (pendingLeaseStartWall == null) return null;
        try {
            return MetaCallDeadline.fromOriginalSample(expiry, Duration.ofMillis(leaseMillis),
                    pendingLeaseStartWall, pendingLeaseStartNanos, pendingLeaseLatestWall,
                    Instant::now, monotonicClock);
        } catch (StatusRuntimeException expired) {
            if (expired.getStatus().getCode() != Status.Code.DEADLINE_EXCEEDED) throw expired;
            // Preserve the exact historical receipt without admitting work under an elapsed lease.
            return null;
        }
    }

    private CoordinatorMembershipReceipt accept(CoordinatorMembershipReceipt receipt) {
        if (pending == null || Long.compareUnsigned(receipt.getAppliedRevision(), pendingEnrollmentCut) <= 0
                || !pending.getOperationId().equals(receipt.getOperationId())
                || !CoordinatorMembershipIntentCodec.digestEquals(pending.getIntentSha256(), receipt.getIntentSha256())
                || !receipt.getFence().getIdentity().equals(registration.getIdentity())) {
            throw new IllegalStateException("Foreign Coordinator receipt");
        }
        if (current != null && (!current.getFence().equals(receipt.getFence())
                || Long.compareUnsigned(receipt.getAppliedRevision(), current.getAppliedRevision()) <= 0
                || current.getMemberVersion() == Long.MAX_VALUE
                || receipt.getMemberVersion() != current.getMemberVersion() + 1
                || receipt.getRegistrationRevision() != current.getRegistrationRevision()
                || !CoordinatorMembershipIntentCodec.digestEquals(receipt.getRegistrationSha256(),
                        current.getRegistrationSha256()))) {
            throw new IllegalStateException("Coordinator receipt changed exact current process or registration");
        }
        // Renew changes the heartbeat, expiry and version only. In particular,
        // it cannot substitute for a committed BeginDrain during shutdown.
        if (pending.hasRenew() && (current == null || receipt.getLifecycle() != current.getLifecycle())) {
            throw new IllegalStateException("Coordinator renewal changed the original lifecycle");
        }
        Instant expiry = MetaWireCodec.decodeInstant(receipt.getExpiresAt());
        Instant oldExpiry = current == null ? null : MetaWireCodec.decodeInstant(current.getExpiresAt());
        if (oldExpiry != null && (expiry.isBefore(oldExpiry)
                || pending.getActionCase() != CoordinatorMembershipMutationRequest.ActionCase.RENEW
                && !expiry.equals(oldExpiry))) {
            throw new IllegalStateException("Coordinator receipt extended retirement or regressed lease");
        }
        if (pending.hasRegister() || pending.hasRenew()) {
            Instant applied = expiry.minusMillis(leaseMillis);
            if (!applied.isBefore(MetaWireCodec.decodeInstant(pending.getAbsoluteDeadline()))
                    || oldExpiry != null && !applied.isBefore(oldExpiry)) {
                throw new IllegalStateException("Coordinator lease started outside the original admission");
            }
        }
        if (!expiry.equals(oldExpiry)) {
            leaseDeadline = originalLease(expiry);
        }
        var install = pendingCatalogInstall;
        terminal = receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED;
        current = terminal ? null : receipt;
        if (terminal) leaseDeadline = null;
        var original = pending;
        pending = null;
        pendingCatalogInstall = null;
        // The deadline has its own monitor. Sample it before the short admission section.
        var member = currentAdmission();
        boolean liveInstall = install != null && member != null && member.live();
        boolean installed = gate.publish(member, install, liveInstall);
        if (install != null) {
            catalogCut = installed ? install.cut() : null;
            if (original.hasMarkReady()) {
                var baseline = original.getMarkReady().getBaseline();
                catalogPosition = baseline.hasNewest() ? Optional.of(baseline.getNewest()) : Optional.empty();
            } else {
                var progress = original.getCommitInvalidation().getProgress();
                catalogPosition = progress.hasTo() ? Optional.of(progress.getTo()) : Optional.empty();
            }
        }
        return receipt;
    }

    private Admission currentAdmission() {
        if (current == null || leaseDeadline == null) return null;
        // Only registration and renewal set expiry. The persisted heartbeat proves whole milliseconds.
        Instant floor = MetaWireCodec.decodeInstant(current.getExpiresAt()).minusMillis(leaseMillis)
                .truncatedTo(ChronoUnit.MILLIS);
        return new Admission(leaseDeadline, current.getFence(), current.getLifecycle(),
                current.getAppliedRevision(), floor);
    }

    private static CoordinatorMembershipMutationRequest.Builder base() {
        return CoordinatorMembershipMutationRequest.newBuilder()
                .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()));
    }

    private void requireAvailable() {
        if (terminal || pending != null) throw new IllegalStateException("Coordinator membership closed or unresolved");
    }

    private void requireLive() {
        // Only mutation-serialized callers use internal last known receipt. A failed enrollment read
        // closes public admission, but may be retried before its exact known lease expires.
        if (terminal || pending != null || current == null || leaseDeadline == null) {
            throw new IllegalStateException("No live exact Coordinator lease");
        }
        leaseDeadline.requireLive();
    }
}
