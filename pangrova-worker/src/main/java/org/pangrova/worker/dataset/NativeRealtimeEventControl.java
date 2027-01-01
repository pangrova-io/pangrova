package org.pangrova.worker.dataset;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.NativeRealtimeEventInitializationCodec;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.MergedBase;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.LanceRealtimeMergedBase;
import org.pangrova.protocol.v2.LanceRealtimeEventPublishRequest;
import org.pangrova.protocol.v2.LanceRealtimeMergeRequest;
import org.pangrova.protocol.v2.LanceRealtimeEventPublishResult;
import org.pangrova.protocol.v2.LanceRealtimeEventStoreObserveRequest;
import org.pangrova.protocol.v2.LanceRealtimeEventStoreObserveResult;
import org.pangrova.protocol.v2.ObserveRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.ObserveRealtimeEventInitializationResult;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;
import org.pangrova.worker.exception.ControlAdmissionRejectedException;
import org.pangrova.worker.exception.ControlDeadlineExceededException;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.memory.AllocationListener;
import org.pangrova.worker.task.TaskManager;

import java.util.Objects;
import java.util.Optional;

/** Separately enrolled synchronous official event control; not an ordinary Native dataset write. */
@Internal
public final class NativeRealtimeEventControl implements AutoCloseable {
    private static final long MAX_FRAGMENT = 16L * 1024 * 1024;
    private static final long MAX_MEMORY = 64L * 1024 * 1024;
    private static final long MAX_READ_GRANT = 256L * 1024 * 1024;
    private static final long OBSERVATION_MEMORY = 8L * 1024 * 1024;

    /** Confirms the actual current original accepted source or pending event journal over the enrolled Worker port. */
    @FunctionalInterface
    public interface OriginalProof {
        void requireOriginal(RuntimeCommand command, long deadlineEpochMs);
    }

    private final String workerId;
    private final NativeDatasetTaskAuthority taskAuthority;
    private final WorkerCatalogRuntime catalogs;
    private final AllocationListener allocation;
    private final OriginalProof authority;
    private final NativeRealtimeMergeControl merge;
    private boolean closed;

    /** Uses the installed original registered proof and shared Native allocation owner. */
    public NativeRealtimeEventControl(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener allocation, OriginalProof authority) {
        if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Worker identity required");
        this.workerId = workerId;
        this.taskAuthority = new NativeDatasetTaskAuthority(tasks);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.allocation = Objects.requireNonNull(allocation);
        this.authority = Objects.requireNonNull(authority);
        this.merge = new NativeRealtimeMergeControl(catalogs, allocation, this::confirmMerge, this::requireMergeFence,
                tasks::scheduleControlCleanup);
    }

    /** No envelope, original-proof, catalog lease or resource grant can be supplied by a generic external caller. */
    synchronized byte[] execute(RuntimeCommand command, boolean publish) throws InvalidProtocolBufferException {
        requireOriginalEnvelope(command);
        return publish ? publish(command, command.getPayload().unpack(LanceRealtimeEventPublishRequest.class))
                : observe(command, command.getPayload().unpack(LanceRealtimeEventStoreObserveRequest.class));
    }

    synchronized byte[] executeMerge(RuntimeCommand command) throws InvalidProtocolBufferException {
        requireOriginalEnvelope(command);
        return merge.execute(command);
    }

    private void confirmMerge(RuntimeCommand command, LanceRealtimeMergeRequest request) {
        var plan = request.getPlan();
        var worker = request.hasObserve() ? request.getObserve().getObserverWorkerId() : plan.getTargetWorkerId();
        var identity = request.hasObserve() ? request.getObserve().getObserverWorker() : plan.getTargetWorker();
        confirmOriginal(command, worker, identity, plan.getDeadlineEpochMs(), plan.getControlEpoch());
    }

    private void requireMergeFence(LanceRealtimeMergeRequest request) {
        var plan = request.getPlan();
        var worker = request.hasObserve() ? request.getObserve().getObserverWorkerId() : plan.getTargetWorkerId();
        var identity = request.hasObserve() ? request.getObserve().getObserverWorker() : plan.getTargetWorker();
        requireMaintenanceFence(plan.getExecutionId(), plan.getExecutionOwner(), plan.getControlEpoch(),
                worker, identity, plan.getDeadlineEpochMs());
    }

    private void requireOriginalEnvelope(RuntimeCommand command) {
        if (closed || !CanonicalProtocolIdentity.current().equals(command.getProtocol()) || command.hasAttempt()
                || command.getWorkerLocalStorageBindingsCount() != 0
                || !command.getUnknownFields().asMap().isEmpty()
                || !command.getPayload().getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Original event command requires its canonical local-free envelope");
        }
    }

    /** The same registered private role independently proves the already issued empty-table operation. */
    synchronized byte[] executeInitialization(RuntimeCommand command, boolean prepare)
            throws InvalidProtocolBufferException {
        requireOriginalEnvelope(command);
        if (prepare) {
            var request = command.getPayload().unpack(PrepareRealtimeEventInitializationRequest.class);
            NativeRealtimeEventInitializationCodec.requireRequest(request);
            confirmOriginal(command, request.getTargetWorkerId(), request.getTargetWorker(),
                    request.getDeadlineEpochMs(), request.getControlEpoch());
            requireMaintenanceFence(request.getExecutionId(), request.getExecutionOwner(), request.getControlEpoch(),
                    request.getTargetWorkerId(), request.getTargetWorker(), request.getDeadlineEpochMs());
            var base = request.getSource().getAcceptedSnapshot();
            try (var lease = catalogs.leaseConfirmedRealtimeInitialization(base, request.getSecurity())) {
                lease.requireDatasetLocation(
                        base.getDatasetUri() + "/" + request.getBaseTransaction().getRelativePath());
                long granted = allocation.reserve(Math.multiplyExact(request.getStageBytes(), 2L));
                try {
                    if (granted != Math.multiplyExact(request.getStageBytes(), 2L)) {
                        throw new ControlAdmissionRejectedException();
                    }
                    var response = callNative(command, lease);
                    var result = response(command, response).getPayload()
                            .unpack(PrepareRealtimeEventInitializationResult.class);
                    NativeRealtimeEventInitializationCodec.requireCandidate(request, result);
                    requireMaintenanceFence(request.getExecutionId(), request.getExecutionOwner(),
                            request.getControlEpoch(), request.getTargetWorkerId(), request.getTargetWorker(),
                            request.getDeadlineEpochMs());
                    return response;
                } finally {
                    if (granted > 0) allocation.unreserve(granted);
                }
            }
        }
        var request = command.getPayload().unpack(ObserveRealtimeEventInitializationRequest.class);
        NativeRealtimeEventInitializationCodec.requireObservationRequest(request);
        var original = request.getPreparation();
        confirmOriginal(command, request.getTargetWorkerId(), request.getTargetWorker(),
                request.getDeadlineEpochMs(), request.getControlEpoch());
        requireMaintenanceFence(original.getExecutionId(), request.getExecutionOwner(), request.getControlEpoch(),
                request.getTargetWorkerId(), request.getTargetWorker(), request.getDeadlineEpochMs());
        var base = original.getSource().getAcceptedSnapshot();
        try (var lease = catalogs.leaseConfirmedRealtimeInitialization(base, original.getSecurity())) {
            lease.requireDatasetLocation(base.getDatasetUri() + "/" + request.getCandidateManifest().getRelativePath());
            lease.requireDatasetLocation(
                    base.getDatasetUri() + "/" + request.getCandidateTransaction().getRelativePath());
            long requested = Math.multiplyExact(original.getSource().getMetadataBudgetBytes(), 2L);
            long granted = allocation.reserve(requested);
            try {
                if (granted != requested) throw new ControlAdmissionRejectedException();
                var response = callNative(command, lease);
                var result = response(command, response).getPayload()
                        .unpack(ObserveRealtimeEventInitializationResult.class);
                NativeRealtimeEventInitializationCodec.requireObservationResult(request, result);
                requireMaintenanceFence(original.getExecutionId(), request.getExecutionOwner(),
                        request.getControlEpoch(), request.getTargetWorkerId(), request.getTargetWorker(),
                        request.getDeadlineEpochMs());
                return response;
            } finally {
                if (granted > 0) allocation.unreserve(granted);
            }
        }
    }

    // A newly enrolled observer need not have received a task. Only the exact command echoed over
    // its authenticated original-proof channel may establish an epoch before the first admission.
    private void confirmOriginal(RuntimeCommand command, String target, WorkerExecutionIdentity identity,
            long deadline, long epoch) {
        requireTarget(target, identity, deadline);
        taskAuthority.confirmOriginalCommand(() -> authority.requireOriginal(command, deadline), deadline, epoch);
    }

    synchronized void confirmGenesis(RuntimeCommand command,
            org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest request) {
        requireOriginalEnvelope(command);
        org.pangrova.protocol.catalog.NativeRealtimeGenesisCodec.requireRequest(request);
        var input = request.getEventGenesis();
        confirmOriginal(command, input.getTargetWorkerId(), input.getTargetWorker(),
                request.getDeadlineEpochMs(), input.getControlEpoch());
        requireGenesis(command, request);
    }

    synchronized void requireGenesis(RuntimeCommand command,
            org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest request) {
        requireOriginalEnvelope(command);
        org.pangrova.protocol.catalog.NativeRealtimeGenesisCodec.requireRequest(request);
        var input = request.getEventGenesis();
        requireMaintenanceFence(input.getExecutionId(), input.getExecutionOwner(), input.getControlEpoch(),
                input.getTargetWorkerId(), input.getTargetWorker(), request.getDeadlineEpochMs());
    }

    private void requireMaintenanceFence(String executionId, org.pangrova.protocol.v2.ExecutionOwnerIdentity owner,
            long epoch, String worker, WorkerExecutionIdentity identity, long deadline) {
        requireTarget(worker, identity, deadline);
        taskAuthority.verifyControlEpochForAdmission(epoch);
        taskAuthority.verifyExecutionOwnerForControl(executionId, owner);
    }

    private byte[] observe(RuntimeCommand command, LanceRealtimeEventStoreObserveRequest request)
            throws InvalidProtocolBufferException {
        requireTarget(request.getTargetWorkerId(), request.getTargetWorker(), request.getDeadlineEpochMs());
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasAcceptedBase() || !request.hasSecurity()
                || request.getWriteAuthorizationScope().isEmpty()) {
            throw new IllegalArgumentException("Original event observation requires its exact accepted source");
        }
        var base = request.getAcceptedBase();
        if (base.getSizeBytes() <= 0 || base.getSizeBytes() > OBSERVATION_MEMORY) {
            throw new IllegalArgumentException("Original event store observation exceeds its bounded metadata grant");
        }
        authority.requireOriginal(command, request.getDeadlineEpochMs());
        try (var lease = lease(base, request.getSecurity())) {
            long extra = reserveBaseBytes(lease, base, request.hasMergedBase(), request.getMergedBase(), false);
            return callObserved(command, request, lease, Math.addExact(OBSERVATION_MEMORY, extra));
        }
    }

    private byte[] callObserved(RuntimeCommand command, LanceRealtimeEventStoreObserveRequest request,
            CatalogControlLease lease, long requested) throws InvalidProtocolBufferException {
        long granted = allocation.reserve(requested);
        try {
            if (granted != requested) throw new ControlAdmissionRejectedException();
            requireTarget(request.getTargetWorkerId(), request.getTargetWorker(), request.getDeadlineEpochMs());
            byte[] response = callNative(command, lease);
            var result = response(command, response).getPayload().unpack(LanceRealtimeEventStoreObserveResult.class);
            if (!ProtocolChecksums.sha256(request.toByteArray()).getDigest().equals(result.getRequestSha256())
                    || result.getEventStoreIncarnation().isBlank()
                    || result.getEventStoreIncarnation().length() > 1024) {
                throw new IllegalStateException("Official event observation returned a different original source");
            }
            requireTarget(request.getTargetWorkerId(), request.getTargetWorker(), request.getDeadlineEpochMs());
            return response;
        } finally {
            if (granted > 0) allocation.unreserve(granted);
        }
    }

    private byte[] publish(RuntimeCommand command, LanceRealtimeEventPublishRequest request)
            throws InvalidProtocolBufferException {
        requireTarget(request.getTargetWorkerId(), request.getTargetWorker(), request.getDeadlineEpochMs());
        var stage = request.getStage();
        var revision = stage.getOriginalRevision();
        long size = revision.getSizeBytes();
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasOutput() || !request.hasStage()
                || !request.hasCurrentOwner() || !request.hasSecurity() || stage.getEmpty()
                || !stage.hasOriginalRevision()
                || !validRetainedVersion(request)
                || size <= 0 || size > MAX_FRAGMENT || request.getOriginalObjectReadBytes() < size
                || request.getOriginalObjectReadBytes() > MAX_READ_GRANT
                || request.getNativeMemoryBytes() < size || request.getNativeMemoryBytes() > MAX_MEMORY) {
            throw new IllegalArgumentException("Original event publication requires its bounded VERIFIED fragment");
        }
        confirmOriginal(command, request.getTargetWorkerId(), request.getTargetWorker(),
                request.getDeadlineEpochMs(), request.getControlEpoch());
        requireFence(request);
        var base = request.getOutput().getAcceptedBase();
        try (var lease = lease(base, request.getSecurity())) {
            lease.requireDatasetLocation(base.getDatasetUri() + "/" + stage.getRelativePath());
            long extra = reserveBaseBytes(lease, base, request.hasMergedBase(), request.getMergedBase(), true);
            long requested = Math.addExact(request.getNativeMemoryBytes(), Math.addExact(size, extra));
            return callPublish(command, request, lease, requested);
        }
    }

    private static long reserveBaseBytes(CatalogControlLease lease, AcceptedSourceSnapshotRef base,
            boolean present, LanceRealtimeMergedBase merged, boolean publish) {
        MergedBase.requireWire(SourceSnapshotCodec.decode(base, base.getCatalog()),
                present ? Optional.of(merged) : Optional.empty());
        if (!present) return 0;
        lease.requireDatasetLocation(base.getDatasetUri() + "/" + merged.getManifest().getRelativePath());
        lease.requireDatasetLocation(base.getDatasetUri() + "/" + merged.getData().getRelativePath());
        // Frozen metadata and its decode buffer coexist with one checksum chunk or SDK range.
        long range = publish ? Math.min(merged.getData().getRevision().getSizeBytes(), OBSERVATION_MEMORY)
                : 64L * 1024;
        return Math.addExact(Math.multiplyExact(2L, base.getSizeBytes()), Math.max(range, 64L * 1024));
    }

    private byte[] callPublish(RuntimeCommand command, LanceRealtimeEventPublishRequest request,
            CatalogControlLease lease, long requested) throws InvalidProtocolBufferException {
        long granted = allocation.reserve(requested);
        try {
            if (granted != requested) throw new ControlAdmissionRejectedException();
            requireFence(request);
            byte[] response = callNative(command, lease);
            var result = response(command, response).getPayload().unpack(LanceRealtimeEventPublishResult.class);
            if (!ProtocolChecksums.sha256(request.toByteArray()).getDigest().equals(result.getRequestSha256())
                    || !request.getStage().getContentSha256().equals(result.getFragmentSha256())
                    || request.getOutput().getAcceptedBase().getVersion() != result.getBaseVersion()
                    || request.getStage().getRows() != result.getMatchedRows()
                    || result.getInsertedRows() < 0 || result.getInsertedRows() > result.getMatchedRows()
                    || result.getShardVersion() <= 0 || result.getWriterEpoch() <= 0
                    || !matchesRetainedVersion(request, result)) {
                throw new IllegalStateException("Official event publication did not prove the original complete stage");
            }
            requireFence(request);
            return response;
        } finally {
            if (granted > 0) allocation.unreserve(granted);
        }
    }

    private static boolean validRetainedVersion(LanceRealtimeEventPublishRequest request) {
        return (request.getRetainedShardVersion() == 0 && request.getRetainedWriterEpoch() == 0)
                || (request.getRetainedShardVersion() > 0 && request.getRetainedWriterEpoch() > 0);
    }

    private static boolean matchesRetainedVersion(LanceRealtimeEventPublishRequest request,
            LanceRealtimeEventPublishResult result) {
        return request.getRetainedShardVersion() == 0
                || (request.getRetainedShardVersion() == result.getShardVersion()
                    && request.getRetainedWriterEpoch() == result.getWriterEpoch() && result.getInsertedRows() == 0);
    }

    private CatalogControlLease lease(AcceptedSourceSnapshotRef base, SecurityContext security) {
        var lease = catalogs.leaseControl(base.getCatalog(), security, Optional.empty());
        boolean accepted = false;
        try {
            lease.requireDatasetLocation(base.getDatasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(base, lease.storageBinding());
            accepted = true;
            return lease;
        } finally {
            if (!accepted) lease.close();
        }
    }

    private void requireTarget(String target, WorkerExecutionIdentity identity, long deadlineEpochMs) {
        if (deadlineEpochMs <= System.currentTimeMillis()) throw new ControlDeadlineExceededException();
        if (!workerId.equals(target) || !taskAuthority.workerExecutionIdentity().toProto().equals(identity)) {
            throw new IllegalArgumentException("Original event command targets a different registered Worker");
        }
    }

    private void requireFence(LanceRealtimeEventPublishRequest request) {
        requireTarget(request.getTargetWorkerId(), request.getTargetWorker(), request.getDeadlineEpochMs());
        taskAuthority.verifyControlEpochForAdmission(request.getControlEpoch());
        taskAuthority.verifyExecutionOwnerForControl(request.getExecutionId(), request.getCurrentOwner());
    }

    static byte[] callNative(RuntimeCommand command, CatalogControlLease lease) {
        return NativeRuntime.nativeCommand(0, command.toBuilder()
                .addWorkerLocalStorageBindings(lease.storageBinding()).build().toByteArray());
    }

    static RuntimeCommandResponse response(RuntimeCommand command, byte[] bytes)
            throws InvalidProtocolBufferException {
        if (bytes == null || bytes.length == 0 || bytes.length > NativeDatasetControlService.MAX_REQUEST_BYTES) {
            throw new IllegalStateException("Original Native event response exceeds its control envelope");
        }
        var response = RuntimeCommandResponse.parseFrom(bytes);
        if (!response.getSuccess() || !response.hasPayload() || response.hasError()
                || !response.getUnknownFields().asMap().isEmpty()) {
            // Retain the original PENDING journal. No offset can be acknowledged by this failure.
            // The SDK diagnostic can contain object names or provider configuration.
            // Return only the local operation and the bounded protocol classification.
            String failure = response.hasError() && !response.getSuccess() && !response.hasPayload()
                    && ("native-realtime-event-control".equals(response.getError().getFailedComponent())
                        || "native-realtime-merge".equals(response.getError().getFailedComponent()))
                    ? response.getError().getErrorClass().name() : "INVALID_RESPONSE";
            throw new IllegalStateException("Original Native event outcome remains unconfirmed for "
                    + command.getCommandType().name() + " (" + failure + ")");
        }
        return response;
    }

    @Override public synchronized void close() {
        closed = true;
        merge.close();
    }
}
