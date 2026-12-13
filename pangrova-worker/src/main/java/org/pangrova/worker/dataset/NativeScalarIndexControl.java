package org.pangrova.worker.dataset;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutRequest;
import org.pangrova.protocol.v2.LanceScalarIndexMemberPutResult;
import org.pangrova.protocol.v2.LanceScalarIndexObserveRequest;
import org.pangrova.protocol.v2.LanceScalarIndexObserveResult;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareRequest;
import org.pangrova.protocol.v2.LanceScalarIndexPrepareResult;
import org.pangrova.protocol.v2.LanceScalarIndexRetireRequest;
import org.pangrova.protocol.v2.LanceScalarIndexRetireResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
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

/** Private, independently enrolled scalar stage control. Never installed by default. */
@Internal
@ThreadSafe
public final class NativeScalarIndexControl implements AutoCloseable {
    private static final long DECODED_BYTES = 64L * 1024 * 1024;
    private static final long INDEX_BYTES = 64L * 1024 * 1024;
    private static final long METADATA_BYTES = 8L * 1024 * 1024;

    /** Reopens the exact original invocation through the qualified registered Worker control channel. */
    @FunctionalInterface
    public interface OriginalProof {
        void requireOriginal(RuntimeCommand command, long deadlineEpochMs);
    }

    private final String workerId;
    private final NativeDatasetTaskAuthority taskAuthority;
    private final WorkerCatalogRuntime catalogs;
    private final AllocationListener allocation;
    private final OriginalProof authority;
    private final java.util.function.Consumer<RuntimeCommandType> requireRole;
    private Active active;
    private Held unconfirmedObservation;
    private Retirement retired;

    /** Production startup binds an explicit role and the observed Native process inventory. */
    public NativeScalarIndexControl(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener allocation, OriginalProof authority,
            org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification qualification,
            org.pangrova.protocol.v2.CapabilityInventory actual) {
        this(workerId, tasks, catalogs, allocation, authority, qualifiedCommands(qualification, actual));
    }

    private static java.util.function.Consumer<RuntimeCommandType> qualifiedCommands(
            org.pangrova.protocol.catalog.LanceScalarIndexWorkerQualification qualification,
            org.pangrova.protocol.v2.CapabilityInventory actual) {
        qualification.requireInventory(actual);
        return qualification::requireCommand;
    }

    private NativeScalarIndexControl(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener allocation, OriginalProof authority,
            java.util.function.Consumer<RuntimeCommandType> requireRole) {
        if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Worker identity required");
        this.workerId = workerId;
        this.taskAuthority = new NativeDatasetTaskAuthority(tasks);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.allocation = Objects.requireNonNull(allocation);
        this.authority = Objects.requireNonNull(authority);
        this.requireRole = Objects.requireNonNull(requireRole);
    }

    static boolean isCommand(RuntimeCommandType type) {
        return switch (type) {
            case RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX, RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_SCALAR_INDEX,
                    RUNTIME_COMMAND_TYPE_PUT_LANCE_SCALAR_INDEX_MEMBER,
                    RUNTIME_COMMAND_TYPE_RETIRE_LANCE_SCALAR_INDEX -> true;
            default -> false;
        };
    }

    synchronized byte[] execute(RuntimeCommand command) throws InvalidProtocolBufferException {
        if (!CanonicalProtocolIdentity.current().equals(command.getProtocol()) || command.hasAttempt()
                || command.getWorkerLocalStorageBindingsCount() != 0
                || !command.getUnknownFields().asMap().isEmpty()
                || !command.getPayload().getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Original scalar command must have its canonical local-free envelope");
        }
        requireRole.accept(command.getCommandType());
        if (unconfirmedObservation != null) throw new IllegalStateException("Independent scalar drain is unconfirmed");
        return switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_PREPARE_LANCE_SCALAR_INDEX -> prepare(command,
                    command.getPayload().unpack(LanceScalarIndexPrepareRequest.class));
            case RUNTIME_COMMAND_TYPE_PUT_LANCE_SCALAR_INDEX_MEMBER -> member(command,
                    command.getPayload().unpack(LanceScalarIndexMemberPutRequest.class));
            case RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_SCALAR_INDEX -> observe(command,
                    command.getPayload().unpack(LanceScalarIndexObserveRequest.class));
            case RUNTIME_COMMAND_TYPE_RETIRE_LANCE_SCALAR_INDEX -> retire(command,
                    command.getPayload().unpack(LanceScalarIndexRetireRequest.class));
            default -> throw new IllegalArgumentException("Not an original scalar stage command");
        };
    }

    private byte[] prepare(RuntimeCommand command, LanceScalarIndexPrepareRequest original)
            throws InvalidProtocolBufferException {
        if (active != null) throw new ControlAdmissionRejectedException();
        requireOriginal(command, original, original.getTargetWorkerId(), original.getTargetWorker(),
                original.getExecutionOwner(), original.getControlEpoch(), original.getDeadlineEpochMs());
        var held = acquire(original, Math.addExact(DECODED_BYTES, original.getMetadataBudgetBytes()));
        boolean entered = false;
        try {
            requireFence(original.getExecutionId(), original.getExecutionOwner(),
                    original.getControlEpoch(), original.getDeadlineEpochMs());
            active = new Active(original, held);
            retired = null;
            // Keep the real catalog and memory owner until the actual local stage retires or drains.
            entered = true;
            byte[] response = call(command, held.lease());
            var envelope = response(response);
            if (envelope.getSuccess()) {
                var result = envelope.getPayload().unpack(LanceScalarIndexPrepareResult.class);
                if (!result.getSdkJoined() || !result.getProposalFingerprint().equals(original.getProposalFingerprint())
                        || !result.getPrepareRequestSha256().equals(ProtocolChecksums.sha256(original.toByteArray()))) {
                    throw new IllegalStateException("Original scalar preparation returned a different stage");
                }
            }
            return response;
        } finally {
            if (!entered) release(held);
        }
    }

    private byte[] member(RuntimeCommand command, LanceScalarIndexMemberPutRequest request)
            throws InvalidProtocolBufferException {
        var original = request.getOriginal();
        requireOriginal(command, original, original.getTargetWorkerId(), original.getTargetWorker(),
                request.getExecutionOwner(), request.getControlEpoch(), request.getDeadlineEpochMs());
        var held = active(original);
        held.lease().requireDatasetLocation(original.getAcceptedSource().getDatasetUri()
                + "/" + request.getMember().getRelativePath());
        requireFence(original.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        byte[] response = call(command, held.lease());
        var envelope = response(response);
        if (envelope.getSuccess()) {
            var result = envelope.getPayload().unpack(LanceScalarIndexMemberPutResult.class);
            if (!result.getProposalFingerprint().equals(original.getProposalFingerprint())
                    || !result.getPrepareResponseSha256().equals(request.getPrepareResponseSha256())
                    || !result.getReservationId().equals(request.getReservationId())
                    || result.getOrdinal() != request.getOrdinal()
                    || !result.getContentSha256().equals(request.getMember().getContentSha256())
                    || !result.hasRevision()
                    || (request.hasAcknowledgedRevision()
                            && !result.getRevision().equals(request.getAcknowledgedRevision()))) {
                throw new IllegalStateException("Original scalar member did not return its actual version receipt");
            }
            // A real ACK is returned even if the actual body owner has not joined.
        }
        return response;
    }

    private byte[] observe(RuntimeCommand command, LanceScalarIndexObserveRequest request)
            throws InvalidProtocolBufferException {
        var original = request.getOriginal();
        requireOriginal(command, original, request.getObserverWorkerId(), request.getObserverWorker(),
                request.getExecutionOwner(), request.getControlEpoch(), request.getDeadlineEpochMs());
        var held = acquire(original, Math.addExact(DECODED_BYTES, original.getMetadataBudgetBytes()));
        boolean joined = true;
        try {
            String root = original.getAcceptedSource().getDatasetUri();
            held.lease().requireDatasetLocation(root + "/" + request.getManifest().getRelativePath());
            held.lease().requireDatasetLocation(root + "/" + request.getTransaction().getRelativePath());
            for (var member : request.getIndexMembersList()) {
                held.lease().requireDatasetLocation(root + "/" + member.getRelativePath());
            }
            requireFence(original.getExecutionId(), request.getExecutionOwner(),
                    request.getControlEpoch(), request.getDeadlineEpochMs());
            joined = false;
            byte[] response = call(command, held.lease());
            var envelope = response(response);
            if (envelope.getSuccess()) {
                var result = envelope.getPayload().unpack(LanceScalarIndexObserveResult.class);
                if (!result.getSdkJoined() || !result.getCompleteCoverage()
                        || !result.getProposalFingerprint().equals(original.getProposalFingerprint())
                        || !result.getPrepareResponseSha256().equals(request.getPrepareResponseSha256())
                        || !result.getObserveRequestSha256().equals(ProtocolChecksums.sha256(request.toByteArray()))) {
                    throw new IllegalStateException("Independent scalar observation returned a different closure");
                }
                joined = true;
            }
            return response;
        } finally {
            if (joined) release(held);
            else unconfirmedObservation = held;
        }
    }

    private byte[] retire(RuntimeCommand command, LanceScalarIndexRetireRequest request)
            throws InvalidProtocolBufferException {
        var original = request.getObservation().getOriginal();
        requireOriginal(command, original, original.getTargetWorkerId(), original.getTargetWorker(),
                request.getExecutionOwner(), request.getControlEpoch(), request.getDeadlineEpochMs());
        if (active == null && retired != null && retired.matches(request)) {
            return retired.response().clone();
        }
        var held = active(original);
        requireFence(original.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        byte[] response = call(command, held.lease());
        var envelope = response(response);
        if (envelope.getSuccess()) {
            var result = envelope.getPayload().unpack(LanceScalarIndexRetireResult.class);
            if (!result.getSdkRetired() || !result.getProposalFingerprint().equals(original.getProposalFingerprint())
                    || !result.getPrepareResponseSha256().equals(request.getObservation().getPrepareResponseSha256())
                    || !result.getObservationResponseSha256().equals(request.getObservationResponseSha256())) {
                throw new IllegalStateException("Original scalar retirement has not confirmed local cleanup");
            }
            retired = new Retirement(request.getObservation(), request.getObserved(), response.clone());
            active = null;
            release(held);
        }
        return response;
    }

    private Held active(LanceScalarIndexPrepareRequest original) {
        if (active == null || !active.original().equals(original)) {
            throw new IllegalStateException("Original scalar stage has no matching retained owner");
        }
        return active.held();
    }

    private Held acquire(LanceScalarIndexPrepareRequest original, long requested) {
        var lease = catalogs.leaseControl(original.getCatalog(), original.getSecurity(), Optional.empty());
        long granted = 0;
        boolean acquired = false;
        try {
            String root = original.getAcceptedSource().getDatasetUri();
            lease.requireDatasetLocation(root);
            if (!lease.storageBinding().hasS3() || lease.storageBinding().hasOss()
                    || original.getAcceptedSource().getExactRevisionScopeSha256().size() != 32) {
                throw new IllegalArgumentException("Original scalar storage must have its exact S3 revision scope");
            }
            WorkerStorageRevisionScope.requireSourceSnapshot(original.getAcceptedSource(), lease.storageBinding());
            lease.requireDatasetLocation(root + "/" + original.getExactReceipts().getManifest().getRelativePath());
            for (var object : original.getExactReceipts().getObjectsList()) {
                lease.requireDatasetLocation(root + "/" + object.getRelativePath());
            }
            granted = allocation.reserve(requested);
            if (granted != requested) throw new ControlAdmissionRejectedException();
            acquired = true;
            return new Held(lease, granted);
        } finally {
            if (!acquired) release(new Held(lease, granted));
        }
    }

    private void requireOriginal(RuntimeCommand command, LanceScalarIndexPrepareRequest original,
            String target, org.pangrova.protocol.v2.WorkerExecutionIdentity identity,
            org.pangrova.protocol.v2.ExecutionOwnerIdentity owner, long epoch, long deadline) {
        if (!workerId.equals(target) || !taskAuthority.workerExecutionIdentity().toProto().equals(identity)
                || original.getSourceReadBudgetBytes() <= 0
                || original.getIndexWriteBudgetBytes() <= 0 || original.getIndexWriteBudgetBytes() > INDEX_BYTES
                || original.getMetadataBudgetBytes() <= 0 || original.getMetadataBudgetBytes() > METADATA_BYTES) {
            throw new IllegalArgumentException("Scalar stage requires its exact qualified Worker and bounded cohort");
        }
        requireFence(original.getExecutionId(), owner, epoch, deadline);
        authority.requireOriginal(command, deadline);
        requireFence(original.getExecutionId(), owner, epoch, deadline);
    }

    private void requireFence(String execution, org.pangrova.protocol.v2.ExecutionOwnerIdentity owner,
            long epoch, long deadline) {
        if (deadline <= System.currentTimeMillis()) throw new ControlDeadlineExceededException();
        taskAuthority.verifyControlEpochForAdmission(epoch);
        taskAuthority.verifyExecutionOwnerForControl(execution, owner);
    }

    private static byte[] call(RuntimeCommand command, CatalogControlLease lease) {
        return NativeRuntime.nativeCommand(0, command.toBuilder()
                .addWorkerLocalStorageBindings(lease.storageBinding()).build().toByteArray());
    }

    private static RuntimeCommandResponse response(byte[] bytes) throws InvalidProtocolBufferException {
        if (bytes == null || bytes.length == 0 || bytes.length > NativeDatasetControlService.MAX_REQUEST_BYTES) {
            throw new IllegalStateException("Original scalar response exceeds its canonical envelope");
        }
        var response = RuntimeCommandResponse.parseFrom(bytes);
        if (!response.getSuccess() && !response.hasError()) {
            throw new IllegalStateException("Original scalar response has no outcome");
        }
        return response;
    }

    private void release(Held held) {
        try {
            if (held.granted() > 0) allocation.unreserve(held.granted());
        } finally {
            held.lease().close();
        }
    }

    @Override
    public synchronized void close() {
        if (active != null) {
            var drain = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DRAIN_LANCE_SCALAR_INDEX_LOCAL).build();
            try {
                if (!response(NativeRuntime.nativeCommand(0, drain.toByteArray())).getSuccess()) {
                    throw new IllegalStateException("Original scalar local drain remains unconfirmed");
                }
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Original scalar local drain has no canonical result", malformed);
            }
            var held = active.held();
            active = null;
            release(held);
        }
        retired = null;
        // The local stage drain is not independent observer release evidence.
        if (unconfirmedObservation != null) {
            throw new IllegalStateException("Independent scalar observation drain remains unconfirmed");
        }
    }

    private record Held(CatalogControlLease lease, long granted) {}

    private record Active(LanceScalarIndexPrepareRequest original, Held held) {}

    private record Retirement(LanceScalarIndexObserveRequest observation,
            LanceScalarIndexObserveResult observed, byte[] response) {
        boolean matches(LanceScalarIndexRetireRequest request) {
            return observation.equals(request.getObservation()) && observed.equals(request.getObserved())
                    && request.getObservationResponseSha256().equals(ProtocolChecksums.sha256(observed.toByteArray()));
        }
    }
}
