package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.scheduler.MetaTaskSelectionEmitter;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * Production Coordinator Meta task-selection boundary. It derives the exact
 * canonical admission seal from the original fully bound network request,
 * requires the Meta execution-route authority epoch and exact Worker
 * incarnation, then selects the original source write registration,
 * sealed window or generation page approval. Missing prerequisites fail closed before any HTTP
 * task submission; no legacy epoch or synthetic proof is substituted.
 */
final class CoordinatorMetaTaskSelectionEmitter implements MetaTaskSelectionEmitter {
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final CoordinatorMetaTaskSelectionRegistrar registrar;
    private final CoordinatorReadTaskApproval approvalIssuer;
    private final CoordinatorBlobTaskSelection blobs = new CoordinatorBlobTaskSelection();

    CoordinatorMetaTaskSelectionEmitter(Supplier<CoordinatorMetaRuntime> runtime,
            CoordinatorMetaTaskSelectionRegistrar registrar, CoordinatorReadTaskApproval approvalIssuer) {
        this.approvalIssuer = approvalIssuer;
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        this.registrar = registrar;
        if (approvalIssuer != null) approvalIssuer.tasks().addQueryRetirementListener(blobs::retire);
    }

    CoordinatorMetaRuntime selectedRuntime() {
        return Objects.requireNonNull(runtime.get());
    }

    /** Commit the admission seal and reserve its durable slot before the dispatch cohort can send. */
    void reserve(TaskStateEvent event, WorkerInfo worker) {
        var request = approvalIssuer.tasks().getTaskRequest(event.taskId());
        if (worker == null || request == null || event.issuance() == null
                || event.issuance().drainIdentity() == null
                || !usesWindow(request)) {
            throw new IllegalStateException("SQL issuance requires the original bound output task");
        }
        if (event.issuance().drainIdentity().remoteShuffle()
                != org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(request.taskRequest())
                || !event.equals(approvalIssuer.issuance(request, worker))) {
            throw new IllegalStateException("SQL issuance differs from the original task allocation");
        }
        var selection = select(request, worker);
        approvalIssuer.reserve(selection.runtime(), request, selection.seal(), worker, event);
    }

    boolean blob(TaskStateEvent event) {
        var request = approvalIssuer == null ? null : approvalIssuer.tasks().getTaskRequest(event.taskId());
        return request != null && CoordinatorReadTaskApproval.blobSource(request.taskRequest());
    }

    /** Blob writes use the source plan and its issued partitions, never a parallel SQL output window. */
    void reserveBlob(java.util.List<TaskStateEvent> cohort, java.util.function.Function<String, WorkerInfo> workers) {
        var originals = new java.util.ArrayList<CoordinatorBlobTaskSelection.Original>();
        var operations = new java.util.HashMap<String, Runnable>();
        for (var event : cohort) {
            var worker = workers.apply(event.workerId());
            var request = approvalIssuer.tasks().getTaskRequest(event.taskId());
            if (worker == null || request == null || !CoordinatorReadTaskApproval.blobSource(request.taskRequest())
                    || event.issuance().physicalWrite() == null || event.issuance().drainIdentity() == null
                    || event.issuance().drainIdentity().remoteShuffle()
                    || !event.equals(approvalIssuer.issuance(request, worker))) {
                throw new SecurityException("Missing or changed Blob task issuance");
            }
            var selection = select(request, worker);
            var lease = approvalIssuer.blob(selection.runtime(), request);
            originals.add(new CoordinatorBlobTaskSelection.Original(event, selection.seal(), lease));
            operations.put(event.taskId(), () -> registerWrite(selection.runtime(), request, selection.seal(), worker));
        }
        blobs.reserve(originals, item -> operations.get(item.event().taskId()).run());
    }

    /** All allocations are reconstructed from the actual bound dispatches before the first external effect. */
    void reservePaimon(java.util.List<TaskStateEvent> cohort, java.util.function.Function<String,WorkerInfo> workers) {
        var members = new java.util.ArrayList<org.pangrova.protocol.catalog.PaimonInsertRoster.Issued>();
        var requests = new java.util.ArrayList<SubmitTaskRequest>();
        var targets = new java.util.ArrayList<WorkerInfo>();
        for (var event : cohort) {
            var worker = workers.apply(event.workerId());
            var request = approvalIssuer.tasks().getTaskRequest(event.taskId());
            if (worker == null || request == null || !CoordinatorReadTaskApproval.paimonInsert(request.taskRequest())
                    || !usesWindow(request) || !event.equals(approvalIssuer.issuance(request, worker))) {
                throw new IllegalStateException("Lost original Paimon dispatch");
            }
            members.add(approvalIssuer.paimonMember(request, event));
            requests.add(request); targets.add(worker);
        }
        var group = new CoordinatorReadTaskWindows.PaimonGroup(new org.pangrova.protocol.catalog.PaimonInsertRoster(members));
        for (int i = 0; i < cohort.size(); i++) {
            var selected = select(requests.get(i), targets.get(i));
            approvalIssuer.reserve(selected.runtime(), requests.get(i), selected.seal(), targets.get(i), cohort.get(i), group, i);
        }
        group.verify();
    }

    void requireDispatched(TaskStateEvent event) {
        if (!blobs.terminal(event)) approvalIssuer.windows().requireDispatched(event);
    }

    void retire(String queryId) {
        blobs.retire(queryId);
        approvalIssuer.windows().retire(queryId);
    }

    @Override
    public com.google.protobuf.ByteString emit(SubmitTaskRequest exactRequest, WorkerInfo worker) {
        var selection = select(exactRequest, worker);
        var selected = selection.runtime();
        var canonicalSeal = selection.seal();
        var identity = selected.currentProcessFence().getIdentity();
        com.google.protobuf.ByteString approval;
        if (org.pangrova.protocol.catalog.GenerationTaskContract.candidate(exactRequest.taskRequest())) {
            approval = CoordinatorReadTaskApproval.generation(selected, exactRequest.taskRequest(), canonicalSeal, worker);
        } else if (approvalIssuer != null && CoordinatorReadTaskApproval.blobSource(exactRequest.taskRequest())) {
            var owner = approvalIssuer.blob(selected, exactRequest);
            owner.requireSubmittedBlob(exactRequest.taskRequest(), worker.workerId());
            blobs.dispatch(canonicalSeal, worker, owner);
            approval = com.google.protobuf.ByteString.EMPTY;
        } else if (usesWindow(exactRequest)) {
            if (approvalIssuer == null) throw new IllegalStateException("Missing table-free read authority");
            approval = approvalIssuer.windows().dispatch(selected, canonicalSeal, worker);
        } else {
            registerWrite(selected, exactRequest, canonicalSeal, worker);
            approval = com.google.protobuf.ByteString.EMPTY;
        }
        var attempt = exactRequest.taskRequest().getAttempt();
        if (!canonicalSeal.getAttempt().equals(attempt)
                || selected.executionAuthorityEpoch() != attempt.getControlEpoch()
                || !selected.currentProcessFence().getIdentity().equals(identity)) {
            throw new IllegalStateException("Meta task selection changed while emitting the exact task");
        }
        return approval;
    }

    private boolean usesWindow(SubmitTaskRequest request) {
        var task = request.taskRequest();
        return task.getTaskKind() == org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ
                || approvalIssuer != null && (approvalIssuer.managedInsert(task)
                        || task.getTaskKind() == org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST);
    }

    private record Selection(CoordinatorMetaRuntime runtime, TaskAdmissionSealRequest seal) { }

    private Selection select(SubmitTaskRequest exactRequest, WorkerInfo worker) {
        Objects.requireNonNull(exactRequest, "exactRequest");
        Objects.requireNonNull(worker, "worker");
        var task = exactRequest.taskRequest();
        var attempt = task.getAttempt();
        if (!attempt.hasExecutionOwner() || !attempt.hasWorkerExecutionIdentity()) {
            throw new IllegalStateException(
                    "Meta task selection requires bound execution owner and Worker execution identity");
        }
        var stampedWorker = attempt.getWorkerExecutionIdentity();
        if (!stampedWorker.equals(worker.workerExecutionIdentity().toProto())) {
            throw new IllegalStateException("Meta task selection Worker differs from the bound task attempt");
        }
        CoordinatorMetaRuntime selected = runtime.get();
        if (selected == null) {
            throw new IllegalStateException("Coordinator Meta task selection requires an initialized Meta runtime");
        }
        long authorityEpoch = selected.executionAuthorityEpoch();
        if (authorityEpoch <= 0 || attempt.getControlEpoch() != authorityEpoch) {
            throw new IllegalStateException(
                    "Meta task selection control epoch does not equal the selected execution-route authority epoch");
        }
        var identity = selected.currentProcessFence().getIdentity();
        var owner = attempt.getExecutionOwner();
        if (!owner.getOwnerId().equals(identity.getCoordinatorId())
                || !owner.getOwnerIncarnation().equals(identity.getIncarnation())) {
            throw new IllegalStateException(
                    "Meta task selection execution owner differs from the current Coordinator process");
        }
        TaskAdmissionSealRequest canonicalSeal;
        try {
            canonicalSeal = CanonicalTaskAdmissionSeals.create(task);
            CanonicalTaskAdmissionSeals.validate(canonicalSeal, attempt.getTaskId());
        } catch (IllegalArgumentException invalid) {
            throw new IllegalStateException("Meta task selection request is not canonical", invalid);
        }
        if (owner.getFencingToken() <= 0) {
            throw new IllegalStateException("Meta task selection requires a positive execution fencing token");
        }
        return new Selection(selected, canonicalSeal);
    }

    private void registerWrite(CoordinatorMetaRuntime selected, SubmitTaskRequest exactRequest,
            TaskAdmissionSealRequest canonicalSeal, WorkerInfo worker) {
        var attempt = canonicalSeal.getAttempt();
        if (registrar == null) {
            throw new IllegalStateException(
                    "Meta task selection requires externally provisioned original SourceAuthority task records "
                            + "(source head/catalog/ACL/admission/subject, signed source qualification and exact "
                            + "task plan/frame/task/partition) for execution " + attempt.getQueryOrJobId());
        }
        registrar.ensureOriginalTaskSelection(selected, exactRequest, canonicalSeal, worker);
    }
}
