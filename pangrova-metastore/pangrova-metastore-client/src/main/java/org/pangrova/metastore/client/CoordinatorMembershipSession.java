package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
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
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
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
    private CoordinatorMembershipMutationRequest pending;
    private long pendingLeaseStartNanos;
    private Instant pendingLeaseStartWall;
    private Instant pendingLeaseLatestWall;
    private CoordinatorMembershipReceipt current;
    private MetaCallDeadline leaseDeadline;
    private boolean terminal;
    private final Object admissionMonitor = new Object();
    // Expected own identity only. The actual private peer RPC independently reopens current root/registry authority.
    private volatile CoordinatorProcessFence expectedPrivateFence;
    private volatile Admission registeredAdmission;
    private volatile Admission readyAdmission;
    private boolean catalogReady;
    private long localReadEpoch = 1;
    private Optional<WorkerWatchPosition> catalogPosition = Optional.empty();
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

    /** Explicit initial or original predecessor identity; no locally inferred takeover. */
    public synchronized CoordinatorMembershipReceipt register(Optional<CoordinatorProcessFence> predecessor,
            Instant deadline) {
        requireAvailable();
        if (current != null) throw new IllegalStateException("Coordinator membership already initialized");
        var register = CoordinatorRegister.newBuilder().setRegistration(registration).setLeaseMillis(leaseMillis);
        predecessor.ifPresent(expected -> {
            CoordinatorMembershipIntentCodec.requireFence(expected);
            if (!expected.getIdentity().getCoordinatorId().equals(registration.getIdentity().getCoordinatorId())
                    || expected.getIdentity().equals(registration.getIdentity())) {
                throw new IllegalArgumentException("Invalid explicit original Coordinator predecessor");
            }
            register.setExpected(expected);
        });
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
            epoch = invalidateLocalCatalog();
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
        if (installed.localReadEpoch() != readEpoch()) {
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
            epoch = poll ? readEpoch() : invalidateLocalCatalog();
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
            // the old catalog. Never hold admissionMonitor while acquiring this.
            boolean changed = !result.records().isEmpty();
            long selectedEpoch = changed ? fenceChangedCatalog(epoch) : epoch;
            synchronized (this) {
                requireAvailable();
                requireLive();
                result.requireLive();
                synchronized (admissionMonitor) {
                    if (catalogCut != previousCut || selectedEpoch != localReadEpoch || (!changed && !catalogReady)) {
                        throw new IllegalStateException("Superseded local catalog poll");
                    }
                    return result.boundToReadEpoch(selectedEpoch);
                }
            }
        } catch (RuntimeException failure) {
            synchronized (admissionMonitor) {
                if (poll && epoch == localReadEpoch) invalidateLocalCatalog();
            }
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
        requireAvailable();
        requireLive();
        if (catalogCut == null || current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                || installed.localReadEpoch() != readEpoch()) {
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
    }

    private static Instant boundedDeadline(Instant requested, WorkerReadCut cut, MetaCallDeadline workflow) {
        Instant sampled = Instant.now();
        Instant monotonicExpiry = sampled.plusNanos(workflow.remainingNanos());
        Instant expiry = MetaWireCodec.decodeInstant(cut.getExpiresAt());
        if (monotonicExpiry.isBefore(expiry)) expiry = monotonicExpiry;
        return requested.isAfter(expiry) ? expiry : requested;
    }

    /** Close local catalog readiness immediately; never wait on the request serialization monitor. */
    public void invalidateCatalogReadiness() { invalidateLocalCatalog(); }

    private long fenceChangedCatalog(long epoch) {
        synchronized (admissionMonitor) {
            if (!catalogReady || epoch != localReadEpoch) {
                throw new IllegalStateException("Superseded local catalog poll");
            }
            return invalidateLocalCatalog();
        }
    }

    private long invalidateLocalCatalog() {
        synchronized (admissionMonitor) {
            readyAdmission = null;
            catalogReady = false;
            localReadEpoch = Math.incrementExact(localReadEpoch);
            return localReadEpoch;
        }
    }

    private long readEpoch() {
        synchronized (admissionMonitor) {
            return localReadEpoch;
        }
    }

    private void requireCurrentInstall(long expectedEpoch, Runnable requireDeadline) {
        requireDeadline.run();
        if (expectedEpoch != readEpoch()) {
            throw new IllegalStateException("Superseded local catalog installation");
        }
    }

    private void suspendForRpc() {
        synchronized (admissionMonitor) {
            readyAdmission = null;
            registeredAdmission = null;
        }
    }

    private record Admission(MetaCallDeadline deadline, CoordinatorProcessFence fence,
            CoordinatorMemberLifecycle lifecycle) {
        boolean live() {
            try {
                deadline.requireLive();
                return true;
            } catch (RuntimeException expired) {
                return false;
            }
        }
    }

    /** Current hard Ready and the same still-installed local baseline. No network/long monitor. */
    public boolean readyLeaseLive() {
        Admission observed = readyAdmission;
        return observed != null && observed.live() && observed == readyAdmission;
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
        return enter(base().setRenew(CoordinatorRenew.newBuilder().setExpected(current.getFence())
                .setLeaseMillis(leaseMillis)).build(), deadline);
    }

    /** Stop membership readiness without claiming physical drain. */
    public synchronized CoordinatorMembershipReceipt beginDrain(Instant deadline) {
        requireAvailable();
        requireLive();
        if (current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED
                && current.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY) {
            throw new IllegalStateException("Coordinator cannot begin another drain");
        }
        return enter(base().setBeginDrain(CoordinatorBeginDrain.newBuilder().setExpected(current.getFence())).build(),
                deadline);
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
        var expected = expectedPrivateFence;
        if (expected == null) {
            throw new IllegalStateException("No exact acknowledged Coordinator process for private peer verification");
        }
        return expected;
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
        Admission admitted = newQuery ? readyAdmission : registeredAdmission;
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
        if (!self.hasEnrollment() || !self.getEnrollment().getIdentity().equals(identity)) {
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
                || admitted != (newQuery ? readyAdmission : registeredAdmission)) {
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
        Admission observed = registeredAdmission;
        return observed != null && observed.live() && observed == registeredAdmission;
    }

    public synchronized boolean hasUnresolvedOperation() {
        return pending != null;
    }

    private CoordinatorMembershipReceipt enter(CoordinatorMembershipMutationRequest action, Instant deadline) {
        return enter(action, deadline, () -> {}, null);
    }

    private CoordinatorMembershipReceipt enter(CoordinatorMembershipMutationRequest action, Instant deadline,
            Runnable beforeMutation, PendingCatalogInstall install) {
        suspendForRpc();
        // One cap covers both the exact enrollment round trip and mutation. A catalog workflow
        // may materialize for longer outside this monitor, but cannot monopolize hard renewal here.
        long started = monotonicClock.getAsLong();
        Instant wall = Instant.now();
        deadline = capHardDeadline(deadline, current == null ? null : leaseDeadline);
        var workflow = MetaCallDeadline.fromOriginalSample(deadline, HARD_OPERATION_BUDGET,
                wall, started, wall, Instant::now, monotonicClock);
        var selected = client.readEnrollment(deadline, workflow);
        if (!selected.hasEnrollment()) throw new IllegalStateException("Current Coordinator enrollment unavailable");
        var original = client.prepare(action, selected.getEnrollment(), deadline);
        if (current != null) requireLive();
        // Freeze before exactly one direct request. A transport exception or
        // unavailable response cannot authorize any alternate operation.
        beforeMutation.run();
        workflow.requireLive();
        // A status read may have its own transport deadline, but it cannot restart this lease.
        long leaseStartNanos = monotonicClock.getAsLong();
        Instant leaseStartWall = Instant.now();
        var response = client.mutate(original, workflow, () -> {
            // Local validation and deadline checks can still fail before dispatch.
            // Once the transport takes over, retain the original even on timeout.
            pendingLeaseStartNanos = leaseStartNanos;
            pendingLeaseStartWall = leaseStartWall;
            pendingLeaseLatestWall = leaseStartWall;
            pending = original;
            pendingCatalogInstall = install;
        });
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
                synchronized (admissionMonitor) {
                    publishAdmission();
                }
                throw new IllegalStateException("Exact catalog proof superseded; fresh complete baseline required");
            }
            terminal = true;
            expectedPrivateFence = null;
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
        if (pending == null || !pending.getOperationId().equals(receipt.getOperationId())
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
        if (!expiry.equals(oldExpiry)) {
            leaseDeadline = originalLease(expiry);
        }
        var install = pendingCatalogInstall;
        // The deadline has its own monitor. Sample it before the short admission section.
        boolean liveInstall = install != null && leaseDeadline != null
                && new Admission(leaseDeadline, receipt.getFence(), receipt.getLifecycle()).live();
        synchronized (admissionMonitor) {
            if (install != null) {
                catalogReady = liveInstall && install.epoch() == localReadEpoch
                        && receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                        && !Thread.currentThread().isInterrupted() && install.publication().publish();
                catalogCut = catalogReady ? install.cut() : null;
                pendingCatalogInstall = null;
                if (pending.getActionCase() == CoordinatorMembershipMutationRequest.ActionCase.MARK_READY) {
                    var baseline = pending.getMarkReady().getBaseline();
                    catalogPosition = baseline.hasNewest() ? Optional.of(baseline.getNewest()) : Optional.empty();
                } else {
                    var progress = pending.getCommitInvalidation().getProgress();
                    catalogPosition = progress.hasTo() ? Optional.of(progress.getTo()) : Optional.empty();
                }
            }
            current = receipt;
            pending = null;
            terminal = receipt.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED;
            expectedPrivateFence = terminal ? null : receipt.getFence();
            if (terminal) leaseDeadline = null;
            if (receipt.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY) catalogReady = false;
            publishAdmission();
        }
        return receipt;
    }

    /** Caller holds only the short admission monitor (and the existing mutation serialization monitor). */
    private void publishAdmission() {
        registeredAdmission = terminal || pending != null || current == null || leaseDeadline == null
                ? null : new Admission(leaseDeadline, current.getFence(), current.getLifecycle());
        readyAdmission = catalogReady && current != null
                && current.getLifecycle() == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                ? registeredAdmission : null;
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
