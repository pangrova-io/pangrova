package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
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
import org.pangrova.worker.task.admission.LanceReadBinding;
import org.pangrova.worker.task.admission.OrdinaryLanceOriginal;
import org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

/** Production Worker hard-membership adapter over the sole typed Meta mTLS channel. */
final class WorkerMetaMembership implements WorkerMembership, TaskAdmissionAuthority.TableFree,
        TaskAdmissionAuthority.Embedding, TaskAdmissionAuthority.IcebergCdc,
        TaskAdmissionAuthority.Placement, TaskAdmissionAuthority.CompactionExit, TaskAdmissionAuthority.PaimonRead,
        TaskAdmissionAuthority.Generation, TaskAdmissionAuthority.DatasetSnapshotScan,TaskAdmissionAuthority.DatasetBlobFlight,TaskAdmissionAuthority.OrdinaryLance,TaskAdmissionAuthority.LanceQuality, TaskAdmissionAuthority.ProtectedLance, TaskAdmissionAuthority.ExternalLance, TaskAdmissionAuthority.Iceberg, TaskAdmissionAuthority.Quality,
        TaskAdmissionAuthority.IcebergWrite, TaskAdmissionAuthority.PaimonWrite,
        TaskAdmissionAuthority.Materialization, TaskAdmissionAuthority.MaterializationReader,
        TaskAdmissionAuthority.RealtimeEvent,
        TaskAdmissionAuthority.LanceOrdinary, TaskAdmissionAuthority.RemoteShuffle,
        org.pangrova.worker.task.OriginalSourceTerminal {
    @Override public void advanceOriginalBlobReadControl(org.pangrova.protocol.catalog.OriginalBlobReadControlCommand c,ByteString ticket,ByteString joined){
        membership.advanceOriginalBlobReadControl(c,ticket,joined);
    }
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
    public void requireCompactionSeal(TaskAdmissionSealRequest seal) {
        try {
            membership.requireCompactionSeal(seal);
        } catch (io.grpc.StatusRuntimeException failure) {
            throw authorityFailure(failure);
        } catch (IllegalArgumentException | IllegalStateException failure) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.UNAVAILABLE,
                    "Original compaction exit is unresolved", failure);
        }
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
    public com.google.protobuf.ByteString verifyOrdinaryScalarManifest(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        return membership.verifyOrdinaryScalarManifest(request);
    }

    @Override
    public com.google.protobuf.ByteString verifyQualityManifest(org.pangrova.protocol.v2.DatasetScanPartitionsRequest request) {
        return membership.verifyQualityManifest(request);
    }

    @Override
    public org.pangrova.worker.task.admission.LanceQualityOriginal originalLanceQuality(SubmitTaskRequest request){
        var task=request.taskRequest();var approval=request.taskApproval();
        org.pangrova.protocol.catalog.LanceQualityTaskContract.require(task,approval);
        if(request.copySourceRead()!=null)throw new SecurityException("Different protected task purpose");
        var seal=org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(task);
        var lease=membership.currentReadyLease();var selected=verifyLanceQuality(seal,approval);
        var raw=selected.lanceQuality().orElseThrow();selected.requireFresh();
        Runnable live=()->{
            membership.requireSameMembership(lease);
            if(task.getDeadlineEpochMs()<=System.currentTimeMillis())throw new SecurityException("Protected SQL task expired");
            var current=verifyLanceQuality(seal,approval);current.requireFresh();
            if(current.originalControlEpoch()!=selected.originalControlEpoch() || !current.lanceQuality().filter(raw::equals).isPresent())
                throw new SecurityException("Original protected task, policy or source was replaced");
        };
        live.run();
        var pin = org.pangrova.protocol.catalog.LanceQualityPin.decode(
                task.getSplits(0).getFileDetail().getScanPartition().getLanceQualityPin());
        var original = readLanceFrames(pin.blob(), live, frames ->
                org.pangrova.metastore.client.LanceQualityTask.evidence(task, approval, raw, frames, live));
        String prefix = java.net.URI.create(task.getSplits(0).getOpaqueLocation()).getRawPath().substring(1) + "/";
        var binding = new LanceReadBinding(seal, approval, original.generation(),
                ByteString.copyFrom(java.util.HexFormat.of().parseHex(original.scope())), original.projected(),
                ProtocolChecksums.sha256(raw).getDigest(),
                lanceReceipt(prefix, original.manifest().revision(), original.manifest().contentSha256()),
                original.data().stream().map(f -> lanceReceipt(prefix, f.revision(), f.contentSha256())).toList());
        live.run();
        return new org.pangrova.worker.task.admission.LanceQualityOriginal(binding, live);
    }

    @FunctionalInterface
    private interface FrameSelection<T> {
        T select(org.pangrova.metastore.client.LanceProtectedScalarSource.ExactFrameReader reader)
                throws java.io.IOException;
    }

    private <T> T readLanceFrames(boolean blob, Runnable live, FrameSelection<T> selection) {
        try {
            if (!blob) return selection.select(ref -> {
                throw new SecurityException("Ordinary Lance tasks cannot open Blob history");
            });
            if (originalFrameLocation == null) throw new SecurityException("Missing original source frame provider");
            live.run();
            try (var stores = org.pangrova.worker.file.ObjectStoreAccessorFactory.discover()) {
                var accessor = stores.accessor(originalFrameLocation.profile());
                return selection.select(ref -> org.pangrova.filesystem.api.object.ExactObjectRangeTransfer.readVerified(
                        accessor, originalFrameLocation, ref.revision(), ref.contentSha256(), 400L << 10, live));
            }
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException("Cannot authenticate original Lance source frames", failure);
        }
    }

    @Override
    public TaskAdmissionProof verifyLanceQuality(TaskAdmissionSealRequest seal,ByteString approval) {
        if(approval==null || !approval.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing protected Lance task approval");
        return readSelection(seal,approval);
    }

    private static LanceReadObjectReceipt lanceReceipt(String prefix, ExactObjectRevision revision, String digest) {
        String key = revision.objectKey();
        if (!key.startsWith(prefix)) throw new SecurityException("Different original physical namespace");
        return LanceReadObjectReceipt.newBuilder().setRelativePath(key.substring(prefix.length()))
                .setRevision(ObjectRevisionCodec.encode(revision))
                .setContentSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(java.util.HexFormat.of().parseHex(digest))))
                .build();
    }

    @Override
    public OrdinaryLanceOriginal originalOrdinaryLance(SubmitTaskRequest request) {
        var task=request.taskRequest();var approval=request.taskApproval();
        org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.require(task,approval);
        if(request.copySourceRead()!=null)throw new SecurityException("Different protected task purpose");
        var seal=org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(task);
        var lease = membership.currentReadyLease();
        var selected = verifyOrdinaryLance(request);
        var raw=selected.ordinaryScalar().orElseThrow();selected.requireFresh();
        Runnable live=()->{
            membership.requireSameMembership(lease);
            if(task.getDeadlineEpochMs()<=System.currentTimeMillis())throw new SecurityException("Protected SQL task expired");
            var current = readSelection(seal, approval);
            current.requireFresh();
            if(current.originalControlEpoch()!=selected.originalControlEpoch() || !current.ordinaryScalar().filter(raw::equals).isPresent())
                throw new SecurityException("Original protected task, policy or source was replaced");
        };
        live.run();
        if (OrdinaryLanceScalarTaskContract.ossBtree(task)) {
            return new OrdinaryLanceOriginal.Btree(task, approval, live);
        }
        var original = org.pangrova.metastore.client.LanceScalarTask.evidence(task, approval, raw);
        String prefix = java.net.URI.create(task.getSplits(0).getOpaqueLocation()).getRawPath().substring(1) + "/";
        var binding = new LanceReadBinding(seal, approval, original.generation(),
                ByteString.copyFrom(java.util.HexFormat.of().parseHex(original.scope())), original.projected(),
                ProtocolChecksums.sha256(raw).getDigest(),
                lanceReceipt(prefix, original.manifest().revision(), original.manifest().contentSha256()),
                original.data().stream().map(f -> lanceReceipt(prefix, f.revision(), f.contentSha256())).toList());
        live.run();
        return new OrdinaryLanceOriginal.Table(binding, live);
    }

    @Override
    public TaskAdmissionProof verifyOrdinaryLance(SubmitTaskRequest request) {
        var task = request.taskRequest();
        var approval = request.taskApproval();
        if (request.copySourceRead() != null || !approval.startsWith(OrdinaryLanceScalarTaskContract.MARKER)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Missing protected Lance task approval");
        }
        OrdinaryLanceScalarTaskContract.require(task, approval);
        var seal = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(task);
        var proof = readSelection(seal, approval);
        if (OrdinaryLanceScalarTaskContract.ossBtree(task)) {
            var raw = proof.ordinaryScalar().orElseThrow(() -> new TaskAdmissionAuthorityException(
                    TaskAdmissionAuthorityReason.DENIED, "Missing original OSS B-tree membership"));
            try {
                org.pangrova.metastore.client.LanceScalarTask.requireBtreeEvidence(task, approval, raw);
            } catch (IllegalArgumentException | SecurityException invalid) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "OSS B-tree receipts differ from the admitted read", invalid);
            }
        }
        proof.requireFresh();
        return proof;
    }

    @Override
    public org.pangrova.worker.task.admission.ProtectedLanceOriginal originalProtectedLance(SubmitTaskRequest request){
        var task=request.taskRequest();var approval=request.taskApproval();
        org.pangrova.protocol.catalog.ProtectedLanceTaskContract.require(task,approval);
        if(request.copySourceRead()!=null)throw new SecurityException("Different protected task purpose");
        var seal=org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(task);
        var lease=membership.currentReadyLease();var selected=verifyProtectedLance(seal,approval);
        var raw=selected.protectedLance().orElseThrow();selected.requireFresh();
        var original=org.pangrova.metastore.client.LanceProtectedTask.evidence(task,approval,raw);
        Runnable live=()->{
            membership.requireSameMembership(lease);
            if(task.getDeadlineEpochMs()<=System.currentTimeMillis())throw new SecurityException("Protected SQL task expired");
            var current=verifyProtectedLance(seal,approval);current.requireFresh();
            if(current.originalControlEpoch()!=selected.originalControlEpoch() || !current.protectedLance().filter(raw::equals).isPresent())
                throw new SecurityException("Original protected task, policy or source was replaced");
        };
        var source=original.policy().policy().source();
        live.run();
        var members = original.history().isEmpty() ? original.data() : readLanceFrames(true, live, frames ->
                org.pangrova.metastore.client.LanceProtectedScalarSource.selected(task, approval, raw, frames, live));
        String prefix = java.net.URI.create(source.datasetUri()).getRawPath().substring(1) + "/";
        var policy = original.policy().policy();
        var fields = policy.fields().stream().collect(java.util.stream.Collectors.toUnmodifiableMap(
                org.pangrova.metastore.client.LanceProtectedRead.Field::name,
                org.pangrova.metastore.client.LanceProtectedRead.Field::id));
        var projection = org.pangrova.protocol.catalog.ProtectedLancePlan.physicalProjection(
                task.getSubstraitPlan(), task.getSplits(0).getSourceId(), policy.originalIsBlob() ? 2 : 1,
                fields, policy.equals().name());
        var binding = new LanceReadBinding(seal, approval, source.generation(),
                ByteString.copyFrom(java.util.HexFormat.of().parseHex(source.exactStorageScopeSha256())), projection,
                ProtocolChecksums.sha256(raw).getDigest(),
                lanceReceipt(prefix, original.manifest().revision(), original.manifest().contentSha256()),
                members.stream().map(f -> lanceReceipt(prefix, f.revision(), f.contentSha256())).toList());
        live.run();
        return new org.pangrova.worker.task.admission.ProtectedLanceOriginal(binding, fields, live);
    }

    @Override
    public TaskAdmissionProof verifyGeneration(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !approval.startsWith(SubmitTaskRequest.GENERATION_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "Missing generation approval");
        }
        return readSelection(seal, approval);
    }

    @Override public TaskAdmissionProof verifyDatasetSnapshotScan(TaskAdmissionSealRequest seal,ByteString approval) {
        if(approval==null||!approval.startsWith(SubmitTaskRequest.DATASET_SNAPSHOT_SCAN_PREFIX))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing original Dataset SDK scan approval");
        return readSelection(seal,approval);
    }

    @Override
    public TaskAdmissionProof verifyDatasetBlobFlight(TaskAdmissionSealRequest seal, ByteString approval) {
        if(approval==null || !approval.startsWith(SubmitTaskRequest.DATASET_BLOB_FLIGHT_PREFIX))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing original Dataset Flight approval");
        return readSelection(seal,approval);
    }

    @Override
    public TaskAdmissionProof verifyProtectedLance(TaskAdmissionSealRequest seal,ByteString approval) {
        if(approval==null || !approval.startsWith(SubmitTaskRequest.PROTECTED_LANCE_READ_PREFIX))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing protected Lance task approval");
        return readSelection(seal,approval);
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
        if (approval == null || !SubmitTaskRequest.isPaimonRead(approval)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Expected a Paimon managed read approval");
        }
        return readSelection(seal, approval);
    }

    @Override
    public TaskAdmissionProof verifyPaimonWrite(TaskAdmissionSealRequest seal, ByteString approval) {
        if (approval == null || !SubmitTaskRequest.isPaimonWrite(approval)) {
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
                || SubmitTaskRequest.isPaimonRead(approval)
                || approval.startsWith(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX)
                || approval.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX)
                || SubmitTaskRequest.isPaimonWrite(approval)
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
                    selected.materializationEmptyDeclaration(),selected.materializationNativeInput(),selected.protectedLanceInput(),selected.ordinaryScalarInput(),selected.lanceQualityInput(),
                    selected.shuffleIcebergNativeInput());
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
