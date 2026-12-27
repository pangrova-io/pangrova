package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.GuardedBy;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.BeginWorkerDrain;
import org.pangrova.protocol.meta.v1.MarkWorkerReady;
import org.pangrova.protocol.meta.v1.RegisterWorker;
import org.pangrova.protocol.meta.v1.RenewWorker;
import org.pangrova.protocol.meta.v1.ReplaceWorker;
import org.pangrova.protocol.meta.v1.ResolveWorkerOperationRequest;
import org.pangrova.protocol.meta.v1.UnregisterWorker;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerMutationReceipt;
import org.pangrova.protocol.meta.v1.WorkerMutationRequest;
import org.pangrova.protocol.meta.v1.WorkerMutationResponse;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerRegistration;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** One process's hard membership on the selected authenticated Meta client. */
public final class WorkerMembershipSession {
    private final MetaClient client;
    private final MetaRoute route;
    private final WorkerRegistration registration;
    private final long leaseMillis;
    @GuardedBy("this")
    private WorkerMutationRequest pending;
    private Instant pendingStartWall;
    private Instant pendingLatestWall;
    private long pendingStartNanos;
    private boolean pendingClockFailed;
    private WorkerLease current;
    private RegistrationEvidence admittedRegistration;
    private MetaCallDeadline leaseDeadline;
    private boolean terminal;
    // Task admission never waits on the membership RPC monitor.

    private record RegistrationEvidence(Instant registeredAt, ByteString payloadSha256, Optional<String> pool) {}

    private record LiveMember(WorkerLease lease, MetaCallDeadline deadline) {}

    private volatile LiveMember admission;

    WorkerMembershipSession(MetaClient client, MetaRoute route, WorkerRegistration registration, Duration lease) {
        this.client = Objects.requireNonNull(client);
        this.route = Objects.requireNonNull(route);
        this.registration = Objects.requireNonNull(registration);
        WorkerRegistryIntentCodec.registrationPayload(registration);
        leaseMillis = Objects.requireNonNull(lease).toMillis();
        if (leaseMillis <= 0) throw new IllegalArgumentException("invalid hard Worker lease");
    }

    /** Replacement needs an explicitly supplied original enrolled predecessor, never an inferred one. */
    public synchronized WorkerLease register(Optional<WorkerProcessFence> predecessor, Instant deadline) {
        requireAvailable();
        if (current != null) throw new IllegalStateException("membership already initialized");
        var request = base(deadline);
        if (predecessor.isPresent()) {
            var expected = predecessor.orElseThrow();
            if (!expected.getIdentity().getWorkerId().equals(registration.getIdentity().getWorkerId())
                    || expected.getIdentity().equals(registration.getIdentity())) {
                throw new IllegalArgumentException("invalid explicit Worker predecessor");
            }
            request.setReplace(ReplaceWorker.newBuilder().setExpectedPredecessor(expected)
                    .setRegistration(registration).setLeaseMillis(leaseMillis));
        } else {
            request.setRegister(RegisterWorker.newBuilder().setRegistration(registration).setLeaseMillis(leaseMillis));
        }
        return enter(request);
    }

    /** Mark ready only with the exact committed registration revision and digest. */
    public synchronized WorkerLease markReady(Instant deadline) {
        requireAvailable();
        requireLive();
        if (current.getLifecycle() != WorkerLifecycle.WORKER_REGISTERED) {
            throw new IllegalStateException("Worker is not registered");
        }
        return enter(base(deadline).setMarkReady(MarkWorkerReady.newBuilder().setExpected(current.getFence())
                .setRegistrationRevision(current.getRegistrationRevision())
                .setRegistrationRecordSha256(current.getRegistrationRecordSha256())));
    }

    /** Renew only the live exact process lease, never an expired incarnation. */
    public synchronized WorkerLease renew(Instant deadline) {
        requireAvailable();
        requireLive();
        return enter(base(deadline).setRenew(RenewWorker.newBuilder().setExpected(current.getFence())
                .setLeaseMillis(leaseMillis)));
    }

    public synchronized WorkerLease beginDrain(Instant deadline) {
        requireAvailable();
        requireCurrent();
        return enter(base(deadline).setBeginDrain(BeginWorkerDrain.newBuilder().setExpected(current.getFence())));
    }

    /** Membership retirement is not evidence of physical task drain. */
    public synchronized WorkerLease unregister(Instant deadline) {
        requireAvailable();
        requireCurrent();
        return enter(base(deadline).setUnregister(UnregisterWorker.newBuilder().setExpected(current.getFence())));
    }

    /** Only the exact entered operation may be resolved. Missing and unavailable are both suspended. */
    public synchronized Optional<WorkerLease> resolvePending(Instant deadline) {
        if (pending == null || terminal) throw new IllegalStateException("no unresolved Worker operation");
        samplePendingClock();
        var response = client.resolveWorkerOperation(route, ResolveWorkerOperationRequest.newBuilder()
                .setRoute(pending.getRoute()).setOperationId(pending.getOperationId())
                .setIntentSha256(pending.getIntentSha256())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build());
        if (!response.hasReceipt()) return Optional.empty();
        return Optional.of(accept(response.getReceipt()));
    }

    /** Local fail-closed hard-lease gate; an unresolved mutation always suspends admission. */
    public boolean admissionOpen() {
        return admissionReadyLease().isPresent();
    }

    /** Atomic local Ready snapshot; never waits on the membership RPC monitor. */
    Optional<WorkerLease> admissionReadyLease() {
        return liveMembership().filter(lease -> lease.getLifecycle() == WorkerLifecycle.WORKER_READY);
    }

    /** Only a membership observation: a task still needs an exact active admission and a current owner proof. */
    Optional<WorkerLease> existingMembership(WorkerLease originallyReady) {
        if (originallyReady.getLifecycle() != WorkerLifecycle.WORKER_READY || !originallyReady.hasFence()
                || !originallyReady.hasRegistrationRevision() || originallyReady.getRegistrationRevision() == 0
                || originallyReady.getRegistrationRecordSha256().size() != 32) return Optional.empty();
        return liveMembership().filter(lease -> lease.getFence().equals(originallyReady.getFence())
                && lease.getRegistrationRevision() == originallyReady.getRegistrationRevision()
                && lease.getRegistrationRecordSha256().equals(originallyReady.getRegistrationRecordSha256()));
    }

    private Optional<WorkerLease> liveMembership() {
        LiveMember observed = admission;
        if (observed == null) return Optional.empty();
        try {
            observed.deadline().requireLive();
            return admission == observed ? Optional.of(observed.lease()) : Optional.empty();
        } catch (RuntimeException unavailable) {
            return Optional.empty();
        }
    }

    /** Same original committed lease cut, including when a renewal outcome is unresolved. */
    public synchronized boolean currentLeaseLive() {
        if (leaseDeadline == null || terminal) return false;
        try {
            leaseDeadline.requireLive();
            return true;
        } catch (RuntimeException expired) {
            return false;
        }
    }

    public synchronized Optional<WorkerLease> current() { return Optional.ofNullable(current); }
    public synchronized boolean unresolved() { return pending != null; }
    public synchronized boolean terminal() { return terminal; }

    private WorkerLease enter(WorkerMutationRequest.Builder request) {
        Instant startWall = Instant.now();
        long startNanos = System.nanoTime();
        var original = client.prepareWorkerMutation(route, request.build());
        var response = client.mutateWorker(route, original, () -> recordDispatch(original, startWall, startNanos));
        if (!response.hasReceipt()) throw new IllegalStateException("Worker operation outcome is unknown");
        return accept(response.getReceipt());
    }

    // MetaUnaryInvoker calls this synchronously after the final local checks and before transport handoff.
    private synchronized void recordDispatch(WorkerMutationRequest original, Instant startWall, long startNanos) {
        admission = null;
        pendingStartWall = startWall;
        pendingLatestWall = startWall;
        pendingStartNanos = startNanos;
        pendingClockFailed = false;
        pending = original;
    }

    private WorkerLease accept(WorkerMutationReceipt receipt) {
        var entered = pending;
        if (entered == null || !entered.getOperationId().equals(receipt.getOperationId())
                || !entered.getIntentSha256().equals(receipt.getIntentSha256())) {
            throw new IllegalStateException("foreign Worker operation receipt");
        }
        // Resolve carries only original op/digest. Reuse the same exact action
        // receipt checks as Mutate before adopting the historically committed result.
        RegistryReplyCodec.mutation(entered, WorkerMutationResponse.newBuilder().setReceipt(receipt).build());
        if (!receipt.hasMember()) {
            // A definite negative never grants admission. The process must not
            // continue from a possibly displaced old hard lease.
            terminal = true;
            pending = null;
            throw new IllegalStateException("Worker membership operation not admitted: " + receipt.getOutcomeCase());
        }
        var member = receipt.getMember();
        var next = member.getLease();
        var evidence = new RegistrationEvidence(MetaWireCodec.decodeInstant(member.getRegisteredAt()),
                member.getRegistrationPayloadSha256(),
                WorkerRegistryIntentCodec.qualifiedPool(member.hasQualifiedWorkerPoolId(),
                        member.getQualifiedWorkerPoolId()));
        if (!next.getFence().getIdentity().equals(registration.getIdentity())
                || current != null && (!next.getFence().equals(current.getFence())
                || Long.compareUnsigned(next.getRevision(), current.getRevision()) <= 0
                || !evidence.equals(admittedRegistration)
                || next.getRegistrationRevision() != current.getRegistrationRevision()
                || !next.getRegistrationRecordSha256().equals(current.getRegistrationRecordSha256()))) {
            // A contradictory positive is not a confirmed rejection. Admission
            // stays closed and only this pending operation may be resolved.
            throw new IllegalStateException("Worker receipt has foreign or nonprogressing process fence");
        }
        Instant expiry = MetaWireCodec.decodeInstant(next.getCommittedExpiresAt());
        Instant previous = current == null ? null : MetaWireCodec.decodeInstant(current.getCommittedExpiresAt());
        // Only renewal can advance expiry. Renewal itself cannot make a registered or draining process Ready.
        if (previous != null && (entered.hasRenew()
                ? next.getLifecycle() != current.getLifecycle() || expiry.isBefore(previous)
                : !expiry.equals(previous))) {
            throw new IllegalStateException("Worker receipt contradicts the original lifecycle or lease");
        }
        // A recovered historic positive never extends a previous same expiry.
        samplePendingClock();
        if (pendingClockFailed) {
            leaseDeadline = null;
        } else if (!expiry.equals(previous)) {
            leaseDeadline = null;
            try {
                leaseDeadline = MetaCallDeadline.fromOriginalSample(expiry, Duration.ofMillis(leaseMillis),
                        pendingStartWall, pendingStartNanos, pendingLatestWall, Instant::now, System::nanoTime);
            } catch (RuntimeException expired) {
                // Positive historical receipt remains known, but no lease admission is restored.
            }
        }
        current = next;
        admittedRegistration = evidence;
        pending = null;
        terminal = current.getLifecycle() == WorkerLifecycle.WORKER_RETIRED;
        if (!terminal && (current.getLifecycle() == WorkerLifecycle.WORKER_READY
                || current.getLifecycle() == WorkerLifecycle.WORKER_DRAINING) && leaseDeadline != null) {
            admission = new LiveMember(current, leaseDeadline);
        } else {
            admission = null;
        }
        return current;
    }

    private void samplePendingClock() {
        Instant now = Instant.now();
        if (pendingLatestWall == null || now.isBefore(pendingLatestWall)
                || System.nanoTime() - pendingStartNanos < 0) pendingClockFailed = true;
        if (pendingLatestWall == null || now.isAfter(pendingLatestWall)) pendingLatestWall = now;
    }

    private WorkerMutationRequest.Builder base(Instant deadline) {
        return WorkerMutationRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(route))
                .setOperationId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
    }

    private void requireAvailable() {
        if (terminal || pending != null) throw new IllegalStateException("Worker membership terminal or unresolved");
    }

    private void requireCurrent() {
        if (current == null) throw new IllegalStateException("no exact Worker membership");
    }

    private void requireLive() {
        requireCurrent();
        if (leaseDeadline == null) throw new IllegalStateException("Worker committed lease expired");
        synchronized (leaseDeadline) {
            leaseDeadline.requireLive();
        }
    }
}
