package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.metastore.client.WorkerExecutionAuthorityClient;
import org.pangrova.metastore.client.WorkerMetaMembershipDeployment;
import org.pangrova.server.bootstrap.MetaClientDeployment;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;
import org.pangrova.worker.bootstrap.membership.WorkerMembership;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

/** Production Worker hard-membership adapter over the sole typed Meta mTLS channel. */
final class WorkerMetaMembership implements WorkerMembership, TaskAdmissionAuthority.TableFree {
    static final Duration LEASE = Duration.ofSeconds(30);
    static final Duration CALL_CAP = Duration.ofSeconds(5);
    static final Duration RENEWAL = Duration.ofSeconds(10);

    private final MetaClientDeployment deployment;
    private final ScheduledExecutorService scheduler;
    private final WorkerMetaMembershipDeployment membership;
    private final WorkerExecutionAuthorityClient executionAuthority;
    private boolean closed;

    WorkerMetaMembership(MetaDeploymentSettings.WorkerIdentity selected, ProcessIncarnationStore process) {
        Objects.requireNonNull(selected, "selected");
        Objects.requireNonNull(process, "process");
        this.deployment = new MetaClientDeployment(selected.deployment());
        ScheduledExecutorService created = null;
        try {
            deployment.client().requireLocalLeafSha256(selected.leafSha256());
            created = ManagedExecutorFactory.newSingleThreadScheduledExecutor("worker-meta-membership");
            this.scheduler = created;
            this.membership = new WorkerMetaMembershipDeployment(deployment.client(), deployment.route(),
                    process, LEASE, CALL_CAP, RENEWAL, created);
            this.executionAuthority = deployment.client().workerExecutionAuthority(
                    deployment.route(), membership.workerRegistryRoute());
        } catch (RuntimeException failure) {
            if (created != null) {
                created.shutdownNow();
            }
            deployment.close();
            throw failure;
        }
    }

    @Override
    public void register(WorkerRegistrationRequest request, Optional<WorkerProcessFence> predecessor) {
        membership.register(request, predecessor);
    }

    @Override
    public void startRenewal(Runnable permanentFence) {
        membership.startRenewal(permanentFence);
    }

    @Override
    public boolean admissionOpen() {
        return membership.admissionOpen();
    }

    @Override
    public WorkerLease currentReadyLease() {
        return membership.currentReadyLease();
    }

    @Override
    public ReportWorkerSoftTelemetryRequest reportSoftTelemetry(WorkerLease expected, WorkerSoftTelemetry sample) {
        return membership.reportSoftTelemetry(expected, sample);
    }

    @Override
    public TaskAdmissionProof verify(TaskAdmissionSealRequest seal) {
        return readSelection(seal, ByteString.EMPTY);
    }

    @Override
    public TaskAdmissionProof verifyTableFree(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || approval.isEmpty()) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Table-free Worker task approval is required");
        }
        return readSelection(seal, approval);
    }

    private TaskAdmissionProof readSelection(TaskAdmissionSealRequest seal, ByteString approval) {
        Objects.requireNonNull(seal, "seal");
        try {
            var lease = membership.currentReadyLease();
            var selected = executionAuthority.read(seal, lease, CALL_CAP, approval);
            selected.requireFresh();
            membership.requireSameMembership(lease);
            membership.currentReadyLease();
            return new TaskAdmissionProof(selected.originalControlEpoch(), selected.expiresAt());
        } catch (io.grpc.StatusRuntimeException failure) {
            throw authorityFailure(failure);
        } catch (IllegalStateException unavailable) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.UNAVAILABLE,
                    "Original Worker hard Meta membership is not ready for task admission", unavailable);
        } catch (IllegalArgumentException invalid) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.UNAVAILABLE,
                    "Original Worker task selection request is invalid", invalid);
        }
    }

    static TaskAdmissionAuthorityException authorityFailure(
            io.grpc.StatusRuntimeException failure) {
        var code = failure.getStatus().getCode();
        if (code == io.grpc.Status.Code.PERMISSION_DENIED) {
            return new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Meta task selection denied for this Worker incarnation", failure);
        }
        return new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.UNAVAILABLE,
                "Meta task admission authority unavailable: " + code, failure);
    }

    @Override
    public void requireLive() {
        membership.requireLive();
    }

    @Override
    public void beginDrain() {
        membership.beginDrain();
    }

    @Override
    public void unregisterAfterDrain() {
        membership.unregisterAfterDrain();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        RuntimeException failure = null;
        try {
            membership.close();
        } catch (RuntimeException e) {
            failure = e;
        }
        scheduler.shutdownNow();
        try {
            deployment.close();
        } catch (RuntimeException e) {
            if (failure == null) {
                failure = e;
            } else {
                failure.addSuppressed(e);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
