package org.pangrova.worker.dataset;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.catalog.LanceOfficialIndexQualification;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import org.pangrova.protocol.v2.LanceOfficialIndexMemberPutRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexMemberPutResult;
import org.pangrova.protocol.v2.LanceOfficialIndexObserveRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexObserveResult;
import org.pangrova.protocol.v2.LanceOfficialIndexPrepareRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexPrepareResult;
import org.pangrova.protocol.v2.LanceOfficialIndexRetireRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexRetireResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;
import org.pangrova.worker.exception.ControlAdmissionRejectedException;
import org.pangrova.worker.exception.ControlDeadlineExceededException;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.memory.AllocationListener;
import org.pangrova.worker.task.TaskManager;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;

/** Private, independently enrolled official index stage control. Never installed by default. */
@Internal
@ThreadSafe
public final class NativeOfficialIndexControl implements AutoCloseable {
    private static final long DECODED_BYTES = 64L * 1024 * 1024;
    private static final long INDEX_BYTES = 64L * 1024 * 1024;
    private static final long METADATA_BYTES = 8L * 1024 * 1024;
    private static final int MAX_VECTOR_DIMENSIONS = 4096;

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
    private final Predicate<LanceOfficialIndexSpec> buildProfile;
    private final Predicate<LanceOfficialIndexSpec> observeProfile;
    private Active active;
    private Held unconfirmedObservation;
    private Retirement retired;

    /** Installs the independently accepted build and observe profiles of this registered Worker. */
    public NativeOfficialIndexControl(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener allocation, OriginalProof authority,
            Optional<LanceOfficialIndexQualification> build, Optional<LanceOfficialIndexQualification> observe,
            CapabilityInventory actualRegisteredInventory) {
        this(workerId, tasks, catalogs, allocation, authority,
                requireProfile(build, LanceIndexQualificationRole.BUILD, actualRegisteredInventory),
                requireProfile(observe, LanceIndexQualificationRole.INDEPENDENT_OBSERVE,
                        actualRegisteredInventory));
    }

    /** The isolated fixture also supplies explicitly independent exact profiles and original proof. */
    public NativeOfficialIndexControl(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener allocation, OriginalProof authority, Predicate<LanceOfficialIndexSpec> buildProfile,
            Predicate<LanceOfficialIndexSpec> observeProfile) {
        if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Worker identity required");
        this.workerId = workerId;
        this.taskAuthority = new NativeDatasetTaskAuthority(tasks);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.allocation = Objects.requireNonNull(allocation);
        this.authority = Objects.requireNonNull(authority);
        this.buildProfile = Objects.requireNonNull(buildProfile);
        this.observeProfile = Objects.requireNonNull(observeProfile);
    }

    private static Predicate<LanceOfficialIndexSpec> requireProfile(Optional<LanceOfficialIndexQualification> evidence,
            LanceIndexQualificationRole role, CapabilityInventory actualRegisteredInventory) {
        var actual = NativeCapabilityLoader.loadInventory().inventory();
        if (!actual.equals(actualRegisteredInventory)) {
            throw new IllegalStateException("Official index requires its actual registered Native inventory");
        }
        if (evidence.isEmpty()) return spec -> false;
        var qualification = evidence.orElseThrow();
        qualification.requireRole(role);
        qualification.requireInventory(actual);
        return qualification::supports;
    }

    static boolean isCommand(RuntimeCommandType type) {
        return switch (type) {
            case RUNTIME_COMMAND_TYPE_PREPARE_LANCE_OFFICIAL_INDEX, RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_OFFICIAL_INDEX,
                    RUNTIME_COMMAND_TYPE_PUT_LANCE_OFFICIAL_INDEX_MEMBER,
                    RUNTIME_COMMAND_TYPE_RETIRE_LANCE_OFFICIAL_INDEX -> true;
            default -> false;
        };
    }

    synchronized byte[] execute(RuntimeCommand command) throws InvalidProtocolBufferException {
        if (!CanonicalProtocolIdentity.current().equals(command.getProtocol()) || command.hasAttempt()
                || command.getWorkerLocalStorageBindingsCount() != 0
                || !command.getUnknownFields().asMap().isEmpty()
                || !command.getPayload().getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException(
                    "Original official index command must have its canonical local-free envelope");
        }
        if (unconfirmedObservation != null) {
            throw new IllegalStateException("Independent official index drain is unconfirmed");
        }
        return switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_PREPARE_LANCE_OFFICIAL_INDEX -> prepare(command,
                    command.getPayload().unpack(LanceOfficialIndexPrepareRequest.class));
            case RUNTIME_COMMAND_TYPE_PUT_LANCE_OFFICIAL_INDEX_MEMBER -> member(command,
                    command.getPayload().unpack(LanceOfficialIndexMemberPutRequest.class));
            case RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_OFFICIAL_INDEX -> observe(command,
                    command.getPayload().unpack(LanceOfficialIndexObserveRequest.class));
            case RUNTIME_COMMAND_TYPE_RETIRE_LANCE_OFFICIAL_INDEX -> retire(command,
                    command.getPayload().unpack(LanceOfficialIndexRetireRequest.class));
            default -> throw new IllegalArgumentException("Not an original official index stage command");
        };
    }

    private byte[] prepare(RuntimeCommand command, LanceOfficialIndexPrepareRequest original)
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
                var result = envelope.getPayload().unpack(LanceOfficialIndexPrepareResult.class);
                if (!result.getSdkJoined() || !result.getProposalFingerprint().equals(original.getProposalFingerprint())
                        || !result.getPrepareRequestSha256().equals(ProtocolChecksums.sha256(original.toByteArray()))
                        || !result.hasSpec() || !result.getSpec().equals(original.getSpec())
                        || !result.hasIndexDetailsSha256()
                        || result.getIndexDetailsSha256().getDigest().size() != 32) {
                    throw new IllegalStateException("Original official index preparation returned a different stage");
                }
            }
            return response;
        } finally {
            if (!entered) release(held);
        }
    }

    private byte[] member(RuntimeCommand command, LanceOfficialIndexMemberPutRequest request)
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
            var result = envelope.getPayload().unpack(LanceOfficialIndexMemberPutResult.class);
            if (!result.getProposalFingerprint().equals(original.getProposalFingerprint())
                    || !result.getPrepareResponseSha256().equals(request.getPrepareResponseSha256())
                    || !result.getReservationId().equals(request.getReservationId())
                    || result.getOrdinal() != request.getOrdinal()
                    || !result.getContentSha256().equals(request.getMember().getContentSha256())
                    || !result.hasRevision()
                    || (request.hasAcknowledgedRevision()
                            && !result.getRevision().equals(request.getAcknowledgedRevision()))) {
                throw new IllegalStateException(
                        "Original official index member did not return its actual version receipt");
            }
            // A real ACK is returned even if the actual body owner has not joined.
        }
        return response;
    }

    private byte[] observe(RuntimeCommand command, LanceOfficialIndexObserveRequest request)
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
                var result = envelope.getPayload().unpack(LanceOfficialIndexObserveResult.class);
                if (!result.getSdkJoined() || !result.getCompleteCoverage()
                        || !result.getProposalFingerprint().equals(original.getProposalFingerprint())
                        || !result.getPrepareResponseSha256().equals(request.getPrepareResponseSha256())
                        || !result.getObserveRequestSha256().equals(ProtocolChecksums.sha256(request.toByteArray()))
                        || !result.hasSpec() || !result.getSpec().equals(original.getSpec())
                        || !result.hasIndexDetailsSha256()
                        || result.getIndexDetailsSha256().getDigest().size() != 32) {
                    throw new IllegalStateException(
                            "Independent official index observation returned a different closure");
                }
                joined = true;
            }
            return response;
        } finally {
            if (joined) release(held);
            else unconfirmedObservation = held;
        }
    }

    private byte[] retire(RuntimeCommand command, LanceOfficialIndexRetireRequest request)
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
            var result = envelope.getPayload().unpack(LanceOfficialIndexRetireResult.class);
            if (!result.getSdkRetired() || !result.getProposalFingerprint().equals(original.getProposalFingerprint())
                    || !result.getPrepareResponseSha256().equals(request.getObservation().getPrepareResponseSha256())
                    || !result.getObservationResponseSha256().equals(request.getObservationResponseSha256())) {
                throw new IllegalStateException("Original official index retirement has not confirmed local cleanup");
            }
            retired = new Retirement(request.getObservation(), request.getObserved(), response.clone());
            active = null;
            release(held);
        }
        return response;
    }

    private Held active(LanceOfficialIndexPrepareRequest original) {
        if (active == null || !active.original().equals(original)) {
            throw new IllegalStateException("Original official index stage has no matching retained owner");
        }
        return active.held();
    }

    private Held acquire(LanceOfficialIndexPrepareRequest original, long requested) {
        var lease = catalogs.leaseControl(original.getCatalog(), original.getSecurity(), Optional.empty());
        long granted = 0;
        boolean acquired = false;
        try {
            String root = original.getAcceptedSource().getDatasetUri();
            lease.requireDatasetLocation(root);
            if (!lease.storageBinding().hasS3() || lease.storageBinding().hasOss()
                    || original.getAcceptedSource().getExactRevisionScopeSha256().size() != 32) {
                throw new IllegalArgumentException(
                        "Original official index storage must have its exact S3 revision scope");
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

    private void requireOriginal(RuntimeCommand command, LanceOfficialIndexPrepareRequest original,
            String target, org.pangrova.protocol.v2.WorkerExecutionIdentity identity,
            org.pangrova.protocol.v2.ExecutionOwnerIdentity owner, long epoch, long deadline) {
        if (!workerId.equals(target) || !taskAuthority.workerExecutionIdentity().toProto().equals(identity)
                || !original.hasSpec()
                || original.getSpec().getRowDomainValue() != 1
                || (!original.getSpec().hasVector() && !original.getSpec().hasText())
                || (original.getSpec().hasVector()
                        && (original.getSpec().getVector().getDimensions() <= 0
                            || original.getSpec().getVector().getDimensions() > MAX_VECTOR_DIMENSIONS))
                || (original.getSpec().hasText()
                        && original.getSpec().getText().getTokenizerProfileValue() != 1)
                || original.getSourceReadBudgetBytes() <= 0
                || original.getIndexWriteBudgetBytes() <= 0 || original.getIndexWriteBudgetBytes() > INDEX_BYTES
                || original.getMetadataBudgetBytes() <= 0 || original.getMetadataBudgetBytes() > METADATA_BYTES) {
            throw new IllegalArgumentException(
                    "Official index stage requires its exact qualified Worker and bounded cohort");
        }
        var profile = command.getCommandType() == RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_LANCE_OFFICIAL_INDEX
                ? observeProfile : buildProfile;
        if (!profile.test(original.getSpec())) {
            throw new IllegalStateException("Original official index role is not independently qualified");
        }
        if (original.getExactReceipts().getObjectsList().stream().anyMatch(
                receipt -> receipt.getRelativePath().startsWith("_indices/"))) {
            // Existing exact single-index role proofs cannot open a retained-index publication.
            throw new IllegalStateException("Retained official index CREATE has no joint release qualification");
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
            throw new IllegalStateException("Original official index response exceeds its canonical envelope");
        }
        var response = RuntimeCommandResponse.parseFrom(bytes);
        if (!response.getSuccess() && !response.hasError()) {
            throw new IllegalStateException("Original official index response has no outcome");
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
                    .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DRAIN_LANCE_OFFICIAL_INDEX_LOCAL).build();
            try {
                if (!response(NativeRuntime.nativeCommand(0, drain.toByteArray())).getSuccess()) {
                    throw new IllegalStateException("Original official index local drain remains unconfirmed");
                }
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException(
                        "Original official index local drain has no canonical result", malformed);
            }
            var held = active.held();
            active = null;
            release(held);
        }
        retired = null;
        // The local stage drain is not independent observer release evidence.
        if (unconfirmedObservation != null) {
            throw new IllegalStateException("Independent official index observation drain remains unconfirmed");
        }
    }

    private record Held(CatalogControlLease lease, long granted) {}

    private record Active(LanceOfficialIndexPrepareRequest original, Held held) {}

    private record Retirement(LanceOfficialIndexObserveRequest observation,
            LanceOfficialIndexObserveResult observed, byte[] response) {
        boolean matches(LanceOfficialIndexRetireRequest request) {
            return observation.equals(request.getObservation()) && observed.equals(request.getObserved())
                    && request.getObservationResponseSha256().equals(ProtocolChecksums.sha256(observed.toByteArray()));
        }
    }
}
