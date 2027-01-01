package org.pangrova.worker.dataset;

import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.catalog.LanceScalarIndexReadQualification;
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.LanceScalarIndexReadControlRequest;
import org.pangrova.protocol.v2.LanceScalarIndexReadPlanResult;
import org.pangrova.protocol.v2.QualifiedLanceScalarRead;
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

/** Independently qualified, private original retained query metadata planner. */
@Internal
@ThreadSafe
public final class NativeScalarIndexReadControl implements AutoCloseable {
    private static final long DECODED_BYTES = 64L * 1024 * 1024;
    private final String workerId;
    private final NativeDatasetTaskAuthority taskAuthority;
    private final WorkerCatalogRuntime catalogs;
    private final AllocationListener allocation;
    private final NativeScalarIndexReadProfile profile;
    private final Optional<NativeScalarIndexControl.OriginalProof> original;
    private CatalogControlLease unconfirmed;

    /** Must be installed only by the independent scalar retained-read qualification host. */
    public NativeScalarIndexReadControl(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener allocation, Optional<NativeScalarIndexControl.OriginalProof> original,
            LanceScalarIndexReadQualification qualification,
            org.pangrova.protocol.v2.CapabilityInventory actual) {
        Objects.requireNonNull(qualification).requireInventory(actual);
        if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Actual Worker ID required");
        this.workerId = workerId;
        this.taskAuthority = new NativeDatasetTaskAuthority(tasks);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.allocation = Objects.requireNonNull(allocation);
        this.profile = qualification.profile();
        this.original = Objects.requireNonNull(original);
        if (profile == NativeScalarIndexReadProfile.OSS_SINGLE && original.isEmpty()) {
            throw new IllegalArgumentException("OSS scalar planning requires the original command authority");
        }
    }

    synchronized byte[] plan(RuntimeCommand command) throws InvalidProtocolBufferException {
        if (unconfirmed != null) throw new IllegalStateException("Original scalar planning drain is unconfirmed");
        var request = requireRequest(command);
        var plan = request.getPlan();
        var source = NativeScalarIndexReadCodec.requirePlan(plan, request.getCatalog(), profile);
        boolean oss = profile == NativeScalarIndexReadProfile.OSS_SINGLE;
        if (oss) {
            long deadline = plan.getDeadlineEpochMs();
            taskAuthority.confirmOriginalCommand(() -> original.orElseThrow().requireOriginal(command, deadline),
                    deadline, request.getControlEpoch());
        }
        requireCurrent(request);
        var lease = oss
                ? catalogs.leaseQualifiedOssScalar(plan.getAcceptedSnapshot(), request.getSecurity(),
                        QualifiedLanceScalarRead.newBuilder().setExactContributors(profile.contributors())
                                .setMetadataRequestSha256(ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                                .build())
                : catalogs.leaseControl(request.getCatalog(), request.getSecurity(), Optional.empty());
        long granted = 0;
        boolean joined = true;
        try {
            if (lease.storageBinding().hasS3() == oss || lease.storageBinding().hasOss() != oss) {
                throw new IllegalArgumentException("Scalar planning requires its original provider deployment");
            }
            lease.requireDatasetLocation(source.datasetUri());
            if (!oss) {
                WorkerStorageRevisionScope.requireSourceSnapshot(plan.getAcceptedSnapshot(), lease.storageBinding());
            }
            lease.requireDatasetLocation(source.datasetUri() + "/" + source.manifestRelativePath());
            long requested = Math.addExact(plan.getMetadataBudgetBytes(), DECODED_BYTES);
            granted = allocation.reserve(requested);
            if (granted != requested) throw new ControlAdmissionRejectedException();
            requireCurrent(request);
            joined = false;
            var storage = lease.storageBinding().toBuilder();
            if (profile.contributors() > 1) {
                storage.setQualifiedLanceScalarRead(QualifiedLanceScalarRead.newBuilder()
                        .setMetadataRequestSha256(ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                        .setExactContributors(profile.contributors())
                        .setExactResidual(profile == NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL));
            }
            byte[] bytes = NativeRuntime.nativeCommand(0, command.toBuilder()
                    .addWorkerLocalStorageBindings(storage).build().toByteArray());
            if (bytes == null || bytes.length == 0 || bytes.length > NativeDatasetControlService.MAX_REQUEST_BYTES) {
                throw new IllegalStateException("Scalar planning response exceeds its canonical bound");
            }
            var response = RuntimeCommandResponse.parseFrom(bytes);
            if (response.getSuccess()) {
                var result = response.getPayload().unpack(LanceScalarIndexReadPlanResult.class);
                NativeScalarIndexReadCodec.requireResult(plan, result, profile);
                joined = result.getSdkJoined();
                requireCurrent(request);
            } else if (!response.hasError()) {
                throw new IllegalStateException("Scalar planning result has no joined outcome");
            }
            return bytes;
        } finally {
            if (joined) {
                try {
                    if (granted > 0) allocation.unreserve(granted);
                } finally {
                    lease.close();
                }
            } else {
                unconfirmed = lease;
            }
        }
    }

    private LanceScalarIndexReadControlRequest requireRequest(RuntimeCommand command)
            throws InvalidProtocolBufferException {
        if (!CanonicalProtocolIdentity.current().equals(command.getProtocol()) || command.hasAttempt()
                || command.getCommandType() != RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_SCALAR_INDEX_READ_PLAN
                || command.getWorkerLocalStorageBindingsCount() != 0 || command.hasOriginalBlobReadControlSha256()
                || !command.getPayload().getUnknownFields().asMap().isEmpty()
                || !command.getUnknownFields().asMap().isEmpty()
                || !command.getPayload().getTypeUrl().equals("type.googleapis.com/"
                        + LanceScalarIndexReadControlRequest.getDescriptor().getFullName())) {
            throw new IllegalArgumentException("Scalar planning requires its original canonical query envelope");
        }
        var request = command.getPayload().unpack(LanceScalarIndexReadControlRequest.class);
        var plan = request.getPlan();
        var source = NativeScalarIndexReadCodec.requirePlan(plan, request.getCatalog(), profile);
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasTargetWorker()
                || request.getExecutionId().isBlank() || !request.hasExecutionOwner()
                || !workerId.equals(request.getTargetWorkerId())
                || !taskAuthority.workerExecutionIdentity().toProto().equals(request.getTargetWorker())
                || !request.getSecurity().getTenantId().equals(source.tenant())
                || request.getSecurity().getPrincipal().isBlank()) {
            throw new IllegalArgumentException("Scalar planning differs from the actual retained Worker/query");
        }
        return request;
    }

    private void requireCurrent(LanceScalarIndexReadControlRequest request) {
        if (request.getPlan().getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new ControlDeadlineExceededException();
        }
        taskAuthority.verifyControlEpochForAdmission(request.getControlEpoch());
        taskAuthority.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
    }

    @Override
    public synchronized void close() {
        if (unconfirmed != null) {
            throw new IllegalStateException("Original scalar metadata planner has not confirmed its drain");
        }
    }
}
