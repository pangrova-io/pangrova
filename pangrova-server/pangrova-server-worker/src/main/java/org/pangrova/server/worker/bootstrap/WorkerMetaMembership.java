package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.protocol.meta.v1.ReportWorkerSoftTelemetryRequest;
import org.pangrova.protocol.meta.v1.WorkerLease;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.server.bootstrap.WorkerMetaSession;
import org.pangrova.worker.bootstrap.membership.WorkerMembership;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

/** Production Worker hard-membership adapter over the sole typed Meta mTLS channel. */
final class WorkerMetaMembership implements WorkerMembership, TaskAdmissionAuthority.TableFree,
        TaskAdmissionAuthority.Embedding, TaskAdmissionAuthority.IcebergCdc,
        TaskAdmissionAuthority.PaimonRead,
        TaskAdmissionAuthority.ExternalLance, TaskAdmissionAuthority.Iceberg, TaskAdmissionAuthority.Quality,
        TaskAdmissionAuthority.IcebergWrite, TaskAdmissionAuthority.PaimonWrite,
        TaskAdmissionAuthority.Materialization, TaskAdmissionAuthority.MaterializationReader,
        TaskAdmissionAuthority.RealtimeEvent,
        TaskAdmissionAuthority.LanceOrdinary, TaskAdmissionAuthority.RemoteShuffle,
        org.pangrova.worker.task.OriginalSourceTerminal {
    static final Duration LEASE = Duration.ofSeconds(30);
    static final Duration CALL_CAP = Duration.ofSeconds(5);
    static final Duration RENEWAL = Duration.ofSeconds(10);

    private final ScheduledExecutorService scheduler;
    private final WorkerMetaSession membership;
    private final org.pangrova.filesystem.api.object.ObjectLocation originalFrameLocation;

    WorkerMetaMembership(MetaDeploymentSettings.WorkerIdentity selected, ProcessIncarnationStore process) {
        this(selected, process, null);
    }

    WorkerMetaMembership(MetaDeploymentSettings.WorkerIdentity selected, ProcessIncarnationStore process,
            org.pangrova.filesystem.api.object.ObjectLocation originalFrameLocation) {
        this.originalFrameLocation = originalFrameLocation;
        scheduler = ManagedExecutorFactory.newSingleThreadScheduledExecutor("worker-meta-membership");
        try {
            membership = new WorkerMetaSession(selected, process, LEASE, CALL_CAP, RENEWAL, scheduler);
        } catch (RuntimeException failure) {
            scheduler.shutdownNow();
            throw failure;
        }
    }

    @Override
    public void nativeStageResult(org.pangrova.protocol.v2.LanceBlobStageControlRequest stage, String invocation,
            int action, Integer ordinal, com.google.protobuf.ByteString bytes) {
        membership.recordOriginalStageResult(stage.getExecutionId(), stage.getPublicationIntentSha256(), invocation,
                action, ordinal, bytes, java.time.Instant.ofEpochMilli(stage.getDeadlineEpochMs()));
    }

    @Override
    public Runnable retain(org.pangrova.protocol.v2.TaskRequest issued, org.pangrova.protocol.rest.task.TaskStatusReport report) {
        if (originalFrameLocation == null) throw new IllegalStateException("Original Worker source frame provider is not configured");
        return new WorkerOriginalSourceTerminal(membership, originalFrameLocation, issued, report);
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
    public Optional<WorkerLease> sampleLease() {
        return membership.sampleLease();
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
    public TaskAdmissionProof verifyRemoteShuffle(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected a remote Shuffle partition approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyLanceOrdinary(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.LANCE_ORDINARY_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected an ordinary Lance approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyIcebergCdc(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.ICEBERG_CDC_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected an Iceberg CDC approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyRealtimeEvent(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.REALTIME_EVENT_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected a realtime event approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyMaterialization(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected a materialization approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyIcebergWrite(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected an Iceberg INSERT approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyExternalLance(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected an external Lance read approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyPaimonRead(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.PAIMON_READ_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected a Paimon managed read approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyPaimonWrite(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.PAIMON_WRITE_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected a Paimon INSERT approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyMaterializationReader(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.MATERIALIZATION_READER_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected the exact original materialization reader approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyIceberg(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !SubmitTaskRequest.isIcebergRead(approval)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected an Iceberg read approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyEmbedding(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.EMBEDDING_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected an embedding task approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyQuality(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.QUALITY_READ_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected a manual quality read approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyTableFree(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || approval.isEmpty() || SubmitTaskRequest.isIcebergRead(approval)
                || approval.startsWith(SubmitTaskRequest.PAIMON_READ_PREFIX)
                || approval.startsWith(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX)
                || approval.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX)
                || approval.startsWith(SubmitTaskRequest.PAIMON_WRITE_PREFIX)
                || approval.startsWith(SubmitTaskRequest.EMBEDDING_PREFIX)
                || approval.startsWith(SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX)
                || approval.startsWith(SubmitTaskRequest.LANCE_ORDINARY_PREFIX)
                || org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval)
                || approval.startsWith(SubmitTaskRequest.REALTIME_EVENT_PREFIX)
                || approval.startsWith(SubmitTaskRequest.QUALITY_READ_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Table-free Worker task approval is required");
        }
        return readSelection(seal, approval);
    }

    private TaskAdmissionProof readSelection(TaskAdmissionSealRequest seal, ByteString approval) {
        Objects.requireNonNull(seal, "seal");
        try {
            var selected = membership.readSelection(seal, approval);
            return new TaskAdmissionProof(selected.originalControlEpoch(), selected.expiresAt(), selected.writeHead(),
                    selected.materializationReader().map(original -> new TaskAdmissionProof.MaterializationReaderEvidence(
                            original.canonicalMembership(), original.canonicalGeneration())),
                    selected.materializationEmptyDeclaration(),selected.materializationNativeInput());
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
        membership.close();
        scheduler.shutdownNow();
    }
}
