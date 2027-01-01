package org.pangrova.testing.nativefixture;

import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.membership.WorkerMembership;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.util.Optional;

/** Observes one Native process lifecycle at the Meta membership port. Cannot authorize tasks. */
public final class NativeWorkerMembership implements WorkerMembership {
    /** Lifecycle tests must construct a status reporter but never issue a task. */
    public static final String UNUSED_REPORTER_URL = "http://127.0.0.1:0";

    private WorkerExecutionIdentity identity;
    private WorkerRegistrationRequest registration;
    private boolean renewing;
    private boolean draining;
    private boolean retired;
    private boolean closed;

    public void install(WorkerBootstrap worker) {
        worker.configureMetaMembership(process -> {
            var owner = process.identity();
            return open(new WorkerExecutionIdentity(owner.ownershipDomainId(), owner.incarnationId()));
        });
    }

    private synchronized NativeWorkerMembership open(WorkerExecutionIdentity owner) {
        if (identity != null) throw new AssertionError("Membership already belongs to another process");
        identity = owner;
        return this;
    }

    @Override
    public synchronized void register(WorkerRegistrationRequest request, Optional<WorkerProcessFence> predecessor) {
        if (registration != null || draining || predecessor.isPresent()
                || !request.workerExecutionIdentity().equals(identity)) {
            throw new AssertionError("Expected one registration for the current incarnation");
        }
        registration = request;
    }

    @Override
    public synchronized void startRenewal(Runnable permanentFence) {
        if (registration == null || renewing || draining) throw new AssertionError("Unexpected renewal");
        renewing = true;
    }

    public synchronized Optional<WorkerRegistrationRequest> activeRegistration() {
        return admissionOpen() ? Optional.of(registration) : Optional.empty();
    }

    public synchronized boolean retiredAndClosed() {
        return registration != null && retired && closed;
    }

    @Override
    public synchronized boolean admissionOpen() {
        return renewing && !draining;
    }

    @Override
    public synchronized void requireLive() {
        if (!admissionOpen()) throw new IllegalStateException("No live Worker registration");
    }

    @Override
    public Optional<WorkerLease> sampleLease() {
        return Optional.empty();
    }

    @Override
    public WorkerLease currentReadyLease() {
        throw new IllegalStateException("Lifecycle tests cannot issue a lease");
    }

    @Override
    public ReportWorkerSoftTelemetryRequest reportSoftTelemetry(WorkerLease expected, WorkerSoftTelemetry sample) {
        throw new AssertionError("No telemetry without a lease");
    }

    @Override
    public TaskAdmissionProof verify(TaskAdmissionSealRequest seal) {
        throw new AssertionError("Lifecycle tests cannot authorize tasks");
    }

    @Override
    public synchronized void beginDrain() {
        draining = true;
    }

    @Override
    public synchronized void unregisterAfterDrain() {
        if (!draining || retired) throw new AssertionError("Expected one retirement after local drain");
        retired = true;
    }

    @Override
    public synchronized void close() {
        if (!retired || closed) throw new AssertionError("Expected one close after retirement");
        closed = true;
    }
}
