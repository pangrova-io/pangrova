package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerLifecycle;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/** One actual Worker process's authoritative Meta registration and hard lease renewal. */
public final class WorkerHardMembership implements AutoCloseable {
    private final WorkerMembershipSession session;
    private final Duration callCap;
    private final Duration renewal;
    private final ScheduledExecutorService executor;
    private final AtomicBoolean draining = new AtomicBoolean();
    private final AtomicBoolean permanentlyFenced = new AtomicBoolean();
    // Serializes only the two local task checks with a single in-flight renewal.
    // The authority RPC and the nonblocking health gate never hold this lock.
    private final ReentrantLock renewalGate = new ReentrantLock();
    private ScheduledFuture<?> task;

    /** Bind the original hard session and its bounded renewal cadence. */
    public WorkerHardMembership(WorkerMembershipSession session, Duration lease, Duration callCap,
            Duration renewal, ScheduledExecutorService executor) {
        this.session = Objects.requireNonNull(session);
        this.callCap = Objects.requireNonNull(callCap);
        this.renewal = Objects.requireNonNull(renewal);
        this.executor = Objects.requireNonNull(executor);
        if (lease.isNegative() || lease.isZero() || callCap.isNegative() || callCap.isZero()
                || callCap.compareTo(Duration.ofSeconds(5)) > 0 || renewal.isNegative() || renewal.isZero()
                || renewal.plus(callCap).compareTo(lease) >= 0 || renewal.toMillis() == 0) {
            throw new IllegalArgumentException("Invalid original Worker hard lease bounds");
        }
    }

    /** Only actual listeners ready; an unknown Register can resolve the exact receipt, not retry. */
    public synchronized WorkerLease registerReady(Optional<WorkerProcessFence> predecessor) {
        if (draining.get() || task != null || session.current().isPresent()) {
            throw new IllegalStateException("Original Worker hard membership already used");
        }
        var registered = enter(() -> session.register(predecessor, deadline()));
        if (registered.getLifecycle() != WorkerLifecycle.WORKER_REGISTERED) {
            throw new IllegalStateException("Unexpected original Worker registered state");
        }
        var ready = enter(() -> session.markReady(deadline()));
        if (ready.getLifecycle() != WorkerLifecycle.WORKER_READY || !session.admissionOpen()) {
            throw new IllegalStateException("Original Worker not ready under committed hard lease");
        }
        return ready;
    }

    /** Start one original lease-renewal owner after selected Ready. */
    public synchronized void startRenewal(Runnable permanentFence) {
        Objects.requireNonNull(permanentFence);
        if (!admissionOpen() || task != null) throw new IllegalStateException("Original Ready Worker required");
        task = executor.scheduleWithFixedDelay(() -> renew(permanentFence), renewal.toMillis(),
                renewal.toMillis(), TimeUnit.MILLISECONDS);
    }

    private synchronized void renew(Runnable permanentFence) {
        if (permanentlyFenced.get() || session.terminal()) return;
        try {
            if (session.unresolved()) {
                if (session.resolvePending(deadline()).isEmpty()) return;
            } else {
                renewalGate.lock();
                try {
                    session.renew(deadline());
                } finally {
                    renewalGate.unlock();
                }
            }
        } catch (RuntimeException unavailable) {
            // A local rejection keeps the existing lease deadline. After dispatch,
            // admission stays closed until the original operation is resolved.
        } finally {
            if (session.terminal() || !session.currentLeaseLive()) {
                if (permanentlyFenced.compareAndSet(false, true)) permanentFence.run();
            }
        }
    }

    public boolean admissionOpen() {
        return !draining.get() && !permanentlyFenced.get() && session.admissionOpen();
    }

    /** A soft sample may join the bounded hard renewal. The nonblocking admission gate stays independent. */
    public synchronized Optional<WorkerLease> sampleLease() {
        if (draining.get() || permanentlyFenced.get()) return Optional.empty();
        return session.admissionReadyLease();
    }

    void requireCompactionSeal(WorkerExecutionAuthorityClient authority, TaskAdmissionSealRequest seal) {
        var end = MetaCallDeadline.absoluteAfter(callCap);
        var budget = new WorkerExecutionAuthorityClient.SelectionBudget(end, MetaCallDeadline.start(end, callCap));
        var lease = selectedReady(budget, null);
        authority.requireCompactionSeal(seal, lease, budget);
        selectedReady(budget, lease);
        budget.workflow().requireLive();
    }

    WorkerExecutionAuthorityClient.SelectedTask readSelection(WorkerExecutionAuthorityClient authority,
            TaskAdmissionSealRequest seal, ByteString approval) {
        var budget = WorkerExecutionAuthorityClient.SelectionBudget.start(seal, callCap);
        var lease = selectedReady(budget, null);
        var selected = authority.read(seal, lease, budget, approval);
        selectedReady(budget, lease);
        selected.requireFresh();
        return selected;
    }

    private WorkerLease selectedReady(WorkerExecutionAuthorityClient.SelectionBudget budget, WorkerLease original) {
        if (draining.get() || permanentlyFenced.get()) {
            throw new IllegalStateException("Original Worker is draining or fenced");
        }
        try {
            if (!renewalGate.tryLock(budget.workflow().remainingNanos(), TimeUnit.NANOSECONDS)) {
                throw io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException();
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw io.grpc.Status.CANCELLED.withCause(interrupted).asRuntimeException();
        }
        try {
            budget.workflow().requireLive();
            if (original != null) requireSameMembership(original);
            return currentReadyLease();
        } finally {
            renewalGate.unlock();
        }
    }

    /** The exact currently committed Ready lease, never a startup-only copy. */
    public WorkerLease currentReadyLease() {
        requireLive();
        var current = session.admissionReadyLease().orElseThrow(
                () -> new IllegalStateException("Original Worker hard Meta lease not ready"));
        requireLive();
        return current;
    }

    /** Same ongoing process membership; never sufficient to accept new work or to prove task ownership. */
    public WorkerLease requireSameMembership(WorkerLease originallyReady) {
        if (permanentlyFenced.get()) throw new IllegalStateException("Original Worker registration is fenced");
        var lease = session.existingMembership(originallyReady)
                .orElseThrow(() -> new IllegalStateException("Original Worker registration is no longer current"));
        if (permanentlyFenced.get()) throw new IllegalStateException("Original Worker registration is fenced");
        return lease;
    }

    public void requireLive() {
        if (!admissionOpen()) throw new IllegalStateException("Original Worker hard Meta lease not ready");
    }

    /** Stop new work before physical owner drain. Unknown membership cannot become a positive receipt. */
    public void beginDrain() {
        draining.set(true);
        drainMembership();
    }

    private synchronized void drainMembership() {
        // Keep the same hard lease alive through the real physical drain.
        if (session.current().isEmpty() && !session.unresolved()) return;
        resolveKnown();
        if (session.terminal()) return;
        if (session.current().orElseThrow().getLifecycle() != WorkerLifecycle.WORKER_DRAINING) {
            enter(() -> session.beginDrain(deadline()));
        }
    }

    /** Caller must have joined actual local physical work; this method does not claim that join. */
    public synchronized void unregisterAfterDrain() {
        if (!draining.get()) throw new IllegalStateException("Original Worker must begin drain first");
        if (task != null) task.cancel(false);
        resolveKnown();
        if (session.current().isPresent() && !session.terminal()) {
            var retired = enter(() -> session.unregister(deadline()));
            if (retired.getLifecycle() != WorkerLifecycle.WORKER_RETIRED) {
                throw new IllegalStateException("Original Worker retirement not committed");
            }
        }
    }

    private WorkerLease enter(Supplier<WorkerLease> original) {
        try {
            return original.get();
        } catch (RuntimeException unavailable) {
            if (!session.unresolved()) throw unavailable;
            return session.resolvePending(deadline()).orElseThrow(() -> unavailable);
        }
    }

    private void resolveKnown() {
        if (session.unresolved() && session.resolvePending(deadline()).isEmpty()) {
            throw new IllegalStateException("Original Worker hard membership outcome unresolved");
        }
    }

    private Instant deadline() { return Instant.now().plus(callCap).truncatedTo(ChronoUnit.MICROS); }

    @Override
    public synchronized void close() {
        if (!draining.get() || session.unresolved() || session.current().isPresent() && !session.terminal()) {
            throw new IllegalStateException("Original Worker lease not positively retired; retain custody");
        }
        if (task != null) task.cancel(false);
    }
}
