package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Message;
import org.pangrova.coordinator.query.task.OriginalSourceTaskSelection;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Production Coordinator Meta original SourceAuthority task-selection
 * registrar. It derives the exact request/seal/write-binding/authority/roster
 * from the original query trackers, uploads only the two immutable frames to
 * the configured source frame provider route, and submits one exact typed
 * registration through the sole selected Meta mTLS channel. Every unavailable,
 * denied, mismatched or lost response fails closed before Worker dispatch.
 */
final class CoordinatorMetaOriginalSourceTaskRegistrar implements CoordinatorMetaTaskSelectionRegistrar {
    private static final Duration MAX_CALL_BUDGET = Duration.ofSeconds(10);
    private static final Duration MAX_FRAME_IO_BUDGET = Duration.ofSeconds(30);

    private final ObjectLocation frameLocation;
    private final ObjectStoreAccessorProvider frameAccessor;
    private final CoordinatorTaskTracker taskTracker;
    private final NativeWriteCommitTracker writeTracker;

    CoordinatorMetaOriginalSourceTaskRegistrar(ObjectLocation frameLocation,
            ObjectStoreAccessorProvider frameAccessor, CoordinatorTaskTracker taskTracker,
            NativeWriteCommitTracker writeTracker) {
        this.frameLocation = frameLocation;
        this.frameAccessor = frameAccessor;
        this.taskTracker = Objects.requireNonNull(taskTracker, "taskTracker");
        this.writeTracker = Objects.requireNonNull(writeTracker, "writeTracker");
    }

    @Override
    public void ensureOriginalTaskSelection(CoordinatorMetaRuntime runtime, SubmitTaskRequest exactRequest,
            TaskAdmissionSealRequest canonicalSeal, WorkerInfo worker) {
        Objects.requireNonNull(runtime, "runtime");
        Objects.requireNonNull(exactRequest, "exactRequest");
        Objects.requireNonNull(canonicalSeal, "canonicalSeal");
        Objects.requireNonNull(worker, "worker");
        var task = exactRequest.taskRequest();
        var attempt = task.getAttempt();
        String executionId = attempt.getQueryOrJobId();
        String taskId = attempt.getTaskId();
        if (!attempt.hasWorkerExecutionIdentity() || !attempt.hasExecutionOwner()
                || worker.workerId() == null || worker.workerId().isBlank()
                || !attempt.getWorkerExecutionIdentity().equals(worker.workerExecutionIdentity().toProto())) {
            throw new IllegalStateException(
                    "Meta original source task selection requires the exact selected Worker identity");
        }
        if (task.getDeadlineEpochMs() <= 0) {
            throw new IllegalStateException("Meta original source task selection requires an exact task deadline");
        }
        runtime.requireLive();
        long authorityEpoch = runtime.executionAuthorityEpoch();
        var processFence = runtime.currentProcessFence();
        var identity = processFence.getIdentity();
        var owner = attempt.getExecutionOwner();
        if (authorityEpoch <= 0 || attempt.getControlEpoch() != authorityEpoch
                || owner.getFencingToken() <= 0
                || !owner.getOwnerId().equals(identity.getCoordinatorId())
                || !owner.getOwnerIncarnation().equals(identity.getIncarnation())) {
            throw new IllegalStateException(
                    "Meta original source task selection owner fence or control epoch "
                            + "differs from the selected process");
        }
        TaskAdmissionSealRequest expectedSeal;
        try {
            expectedSeal = CanonicalTaskAdmissionSeals.create(task);
            CanonicalTaskAdmissionSeals.validate(canonicalSeal, taskId);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalStateException("Meta original source task request is not canonical", invalid);
        }
        if (!expectedSeal.equals(canonicalSeal)
                || !canonicalSeal.getAttempt().equals(attempt)
                || canonicalSeal.getDeadlineEpochMs() != task.getDeadlineEpochMs()) {
            throw new IllegalStateException(
                    "Meta original source task admission seal differs from the exact bound task request");
        }
        if (!exactRequest.equals(taskTracker.getTaskRequest(taskId))) {
            throw new IllegalStateException(
                    "Meta original source task selection requires the exact retained issued task request");
        }
        if (frameLocation == null || frameAccessor == null) {
            throw new IllegalStateException(
                    "Meta original source task selection requires the configured "
                            + "meta.source-frame-provider.storage.* provider route");
        }
        var arena = runtime.sourceRoute();
        var sourceClient = runtime.sourcePublicationAuthority();
        var deadline = Instant.ofEpochMilli(task.getDeadlineEpochMs());
        Instant now = Instant.now();
        if (!deadline.isAfter(now)) {
            throw new IllegalStateException("Meta original source task selection deadline already expired");
        }
        MetaCallDeadline workflow = MetaCallDeadline.start(deadline, MAX_CALL_BUDGET);
        var selection = OriginalSourceTaskSelection.resolve(exactRequest, writeTracker, taskTracker);
        byte[] taskBytes = canonicalBytes(task);
        byte[] sealBytes = canonicalBytes(canonicalSeal);
        byte[] writeBytes = selection.originalWriteBinding();
        var partitions = selection.partitions();
        try {
            SourcePublicationAuthorityClient.OriginalTaskRegistration.requireInputs(
                    executionId, taskId, worker.workerId(), taskBytes, sealBytes, writeBytes, partitions, deadline);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalStateException("Invalid original source task registration inputs", invalid);
        }
        Runnable live = () -> {
            runtime.requireLive();
            workflow.requireLive();
            if (!runtime.sourceRoute().equals(arena)
                    || runtime.executionAuthorityEpoch() != authorityEpoch
                    || !runtime.currentProcessFence().getIdentity().equals(identity)) {
                throw new IllegalStateException(
                        "Meta execution route or process fence changed during original task selection");
            }
        };
        try {
            var writeFrame = CoordinatorMetaSourceFrameObjects.upload(
                    writeBytes, executionId, null,
                    CoordinatorMetaSourceFrameObjects.Role.LOGICAL, frameLocation, frameAccessor, live,
                    frameBudget(workflow));
            var requestFrame = CoordinatorMetaSourceFrameObjects.upload(
                    taskBytes, executionId, taskId,
                    CoordinatorMetaSourceFrameObjects.Role.REQUEST, frameLocation, frameAccessor, live,
                    frameBudget(workflow));
            var registration = new SourcePublicationAuthorityClient.OriginalTaskRegistration(
                    executionId, taskId, worker.workerId(), taskBytes, sealBytes,
                    writeBytes, selection.authorizationReceiptSha256(),
                    writeFrame, requestFrame, partitions, deadline);
            var selected = writeTracker.managedInserts().isPresent()
                    ? writeTracker.managedApproval(executionId, writeTracker.peekWriteState(executionId)) : null;
            if (selected instanceof org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobExtentApproval sql) {
                MetaLanceInsert.accepted(sql).attestOriginalTaskPlan(runtime,task,registration,workflow);
            }
            var result = sourceClient.registerOriginalTask(registration, workflow);
            if (result instanceof SourcePublicationAuthorityClient.Unavailable unavailable) {
                throw new IllegalStateException(
                        "Meta original SourceAuthority task selection was denied or unavailable: "
                                + unavailable.reason());
            }
            if (!(result instanceof SourcePublicationAuthorityClient.TaskRegistered registered)
                    || registered.receipt().getTaskProgress().getAction() != 5) {
                throw new IllegalStateException(
                        "Meta original SourceAuthority task registration returned a different receipt");
            }
            live.run();
            if (selected instanceof org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobExtentApproval sql) {
                MetaLanceInsert.accepted(sql).registeredGenesis(task,registration,new MetaSourceObjects(frameLocation,frameAccessor));
            } else if (task.getExecutionOptions().getWrite().getOutputBinding().getLance().getExpectedReadVersion()==0) {
                throw new SecurityException("No exact original empty statement after task registration");
            }
        } catch (IOException failure) {
            throw new IllegalStateException("Meta original source frame upload failed", failure);
        } catch (IllegalStateException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw new IllegalStateException("Meta original SourceAuthority task selection failed closed", failure);
        }
    }

    private static Duration frameBudget(MetaCallDeadline workflow) {
        long remaining = workflow.remainingNanos();
        return Duration.ofNanos(Math.min(remaining, MAX_FRAME_IO_BUDGET.toNanos()));
    }

    private static byte[] canonicalBytes(Message message) {
        try {
            var buffer = new ByteArrayOutputStream();
            var coded = CodedOutputStream.newInstance(buffer);
            coded.useDeterministicSerialization();
            message.writeTo(coded);
            coded.flush();
            return buffer.toByteArray();
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot encode canonical task control message", failure);
        }
    }
}
