package org.pangrova.worker.dataset;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceOfficialIndexQualification;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.LanceOfficialIndexReadControlRequest;
import org.pangrova.protocol.v2.LanceOfficialIndexReadPlanResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;
import org.pangrova.worker.exception.ControlAdmissionRejectedException;
import org.pangrova.worker.exception.ControlDeadlineExceededException;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;
import java.util.function.Predicate;
import org.pangrova.worker.memory.AllocationListener;
import org.pangrova.worker.task.TaskManager;

import java.util.Objects;
import java.util.Optional;

/** Independently qualified, private original retained query metadata planner. */
@Internal
@ThreadSafe
public final class NativeOfficialIndexReadControl implements AutoCloseable {
    private static final long DECODED_BYTES = 64L * 1024 * 1024;
    private final String workerId;
    private final NativeDatasetTaskAuthority taskAuthority;
    private final WorkerCatalogRuntime catalogs;
    private final AllocationListener allocation;
    private final Predicate<LanceOfficialIndexSpec> profile;
    private CatalogControlLease unconfirmed;

    /** Installs the original independent selected-read release role of this registered Worker. */
    public NativeOfficialIndexReadControl(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener allocation, LanceOfficialIndexQualification qualification,
            CapabilityInventory actualRegisteredInventory) {
        this(workerId, tasks, catalogs, allocation, qualifiedProfile(qualification, actualRegisteredInventory));
    }

    /** Must be installed only by the independent official ranked-read qualification host. */
    public NativeOfficialIndexReadControl(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener allocation, Predicate<LanceOfficialIndexSpec> profile) {
        if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Actual Worker ID required");
        this.workerId = workerId;
        this.taskAuthority = new NativeDatasetTaskAuthority(tasks);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.allocation = Objects.requireNonNull(allocation);
        this.profile = Objects.requireNonNull(profile);
        var actual = NativeCapabilityLoader.loadInventory().inventory();
        if (!CanonicalProtocolIdentity.current().equals(actual.getProtocol())) {
            throw new IllegalStateException(
                    "Official ranked planner requires its actual same-version Native inventory");
        }
    }

    private static Predicate<LanceOfficialIndexSpec> qualifiedProfile(LanceOfficialIndexQualification qualification,
            CapabilityInventory actualRegisteredInventory) {
        var actual = NativeCapabilityLoader.loadInventory().inventory();
        if (!actual.equals(actualRegisteredInventory)) {
            throw new IllegalStateException("Official ranked read requires its actual registered Native inventory");
        }
        qualification.requireRole(LanceIndexQualificationRole.SELECTED_READ);
        qualification.requireInventory(actual);
        return qualification::supports;
    }

    synchronized byte[] plan(RuntimeCommand command) throws InvalidProtocolBufferException {
        if (unconfirmed != null) {
            throw new IllegalStateException("Original official ranked planning drain is unconfirmed");
        }
        var request = requireRequest(command);
        var plan = request.getPlan();
        var source = NativeOfficialIndexReadCodec.requirePlan(plan, request.getCatalog());
        if (!profile.test(plan.getSpec())) {
            throw new IllegalStateException("Original official ranked profile is not independently qualified");
        }
        requireCurrent(request);
        var lease = catalogs.leaseControl(request.getCatalog(), request.getSecurity(), Optional.empty());
        long granted = 0;
        boolean joined = true;
        try {
            if (!lease.storageBinding().hasS3() || lease.storageBinding().hasOss()) {
                throw new IllegalArgumentException("Official ranked planning requires its original S3 deployment");
            }
            lease.requireDatasetLocation(source.datasetUri());
            WorkerStorageRevisionScope.requireSourceSnapshot(plan.getAcceptedSnapshot(), lease.storageBinding());
            lease.requireDatasetLocation(source.datasetUri() + "/" + source.manifestRelativePath());
            long requested = Math.addExact(plan.getMetadataBudgetBytes(), DECODED_BYTES);
            granted = allocation.reserve(requested);
            if (granted != requested) throw new ControlAdmissionRejectedException();
            requireCurrent(request);
            joined = false;
            byte[] bytes = NativeRuntime.nativeCommand(0, command.toBuilder()
                    .addWorkerLocalStorageBindings(lease.storageBinding()).build().toByteArray());
            if (bytes == null || bytes.length == 0 || bytes.length > NativeDatasetControlService.MAX_REQUEST_BYTES) {
                throw new IllegalStateException("Official ranked planning response exceeds its canonical bound");
            }
            var response = RuntimeCommandResponse.parseFrom(bytes);
            if (response.getSuccess()) {
                var result = response.getPayload().unpack(LanceOfficialIndexReadPlanResult.class);
                NativeOfficialIndexReadCodec.requireResult(plan, result);
                joined = result.getSdkJoined();
                requireCurrent(request);
            } else if (!response.hasError()) {
                throw new IllegalStateException("Official ranked planning result has no joined outcome");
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

    private LanceOfficialIndexReadControlRequest requireRequest(RuntimeCommand command)
            throws InvalidProtocolBufferException {
        if (!CanonicalProtocolIdentity.current().equals(command.getProtocol()) || command.hasAttempt()
                || command.getWorkerLocalStorageBindingsCount() != 0
                || !command.getUnknownFields().asMap().isEmpty()
                || !command.getPayload().getTypeUrl().equals("type.googleapis.com/"
                        + LanceOfficialIndexReadControlRequest.getDescriptor().getFullName())) {
            throw new IllegalArgumentException(
                    "Official ranked planning requires its original canonical query envelope");
        }
        var request = command.getPayload().unpack(LanceOfficialIndexReadControlRequest.class);
        var plan = request.getPlan();
        var source = NativeOfficialIndexReadCodec.requirePlan(plan, request.getCatalog());
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasTargetWorker()
                || !workerId.equals(request.getTargetWorkerId())
                || !taskAuthority.workerExecutionIdentity().toProto().equals(request.getTargetWorker())
                || !request.getSecurity().getTenantId().equals(source.tenant())
                || request.getSecurity().getPrincipal().isBlank()) {
            throw new IllegalArgumentException(
                    "Official ranked planning differs from the actual retained Worker/query");
        }
        return request;
    }

    private void requireCurrent(LanceOfficialIndexReadControlRequest request) {
        if (request.getPlan().getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new ControlDeadlineExceededException();
        }
        taskAuthority.verifyControlEpochForAdmission(request.getControlEpoch());
        taskAuthority.verifyExecutionOwnerForControl(request.getExecutionId(), request.getExecutionOwner());
    }

    @Override
    public synchronized void close() {
        if (unconfirmed != null) {
            throw new IllegalStateException("Original official ranked metadata planner has not confirmed its drain");
        }
    }
}
