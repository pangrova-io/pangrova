package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.coordinator.query.statement.CompactionIssuance;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningDispatch;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningIssuance;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.coordinator.query.statement.CompactionStageJournal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.CompactionWindow;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.TaskWindowRecovery;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.metastore.client.task.TaskWindowChecks;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowMutationResponse;
import org.pangrova.common.crypto.Sha256Digests;

import com.google.protobuf.InvalidProtocolBufferException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;

/** A table group has one original dispatch. Stage output stays separate from the physical release. */
record MetaCompactionStages(CoordinatorMetaRuntime runtime, TaskWindowObjects windows, MetaSourceObjects objects,
        Path admission, MetaCompactionPages pages) implements CompactionStageJournal, IssuedCompactionStages.Source,
        LanceRecordedPlanningDispatch.Journal {
    private static final Duration CALL = Duration.ofSeconds(5);

    private static CompactionWindow group(CompactionStageCodec.Work work) {
        var run = work.attempt().plan().run();
        return new CompactionWindow(run.tableId(), run.runId(), run.epoch(), work.pageOrdinal(),
                work.attempt().group().ordinal());
    }

    private static CompactionWindow planning(CompactionPlanningRequest request) {
        var run = request.run();
        return CompactionWindow.planning(run.tableId(), run.runId(), run.epoch());
    }

    @Override
    public void issue(CompactionPlanningRequest request, LanceRecordedPlanningIssuance issued) throws IOException {
        var group = planning(request);
        var event = issued.event();
        var call = new Call(Instant.ofEpochMilli(request.deadlineEpochMs()));
        call.ready();
        if (call.client.compaction(group, event.taskId(), call.deadline).isPresent()) {
            throw new IllegalStateException("Original Lance planner already has a dispatch");
        }
        var custody = call.custody(group, "planning");
        var bytes = issued.seal().toByteArray();
        var roster = windows.put(custody, request.tenant(), event.queryId(),
                TaskWindowObjects.Purpose.COMPACTION, bytes, call.workflow, call::ready);
        var window = call.client.readOutput(org.pangrova.metastore.client.ReadTaskWindow.Source.compaction(group),
                issued.seal(), roster.revision(), roster.sha256(), Instant.ofEpochMilli(request.deadlineEpochMs()));
        call.commit(window.open(operation(), call.deadline), custody);
        call.commit(window.reserve(operation(), call.deadline), custody);
        call.commit(window.dispatch(operation(), call.deadline, event.workerId(),
                event.issuance().workerHost(), event.issuance().workerHttpPort()), custody);
        var dispatch = call.client.dispatched(group, event.taskId(), call.deadline);
        if (!dispatch.roster().equals(roster.revision()) || !dispatch.rosterSha256().equals(roster.sha256())
                || !dispatch.worker().getWorkerId().equals(event.workerId())) {
            throw new IllegalStateException("Original Lance planner custody changed");
        }
        dispatch.requireSeal(issued.seal());
        call.ready();
    }

    LanceCompactionAuthority.AssignedPlanningSource assigned(CompactionPlanningRequest request,
            LanceRecordedPlanningCommand locator, LanceCompactionAuthority.StageSource source,
            String workerId, WorkerExecutionIdentity worker) {
        var group = planning(request);
        var call = new Call(Instant.ofEpochMilli(request.deadlineEpochMs()));
        call.ready();
        var dispatch = call.client.dispatched(group, locator.taskId(), call.deadline);
        call.workflow.limit(dispatch.expiry());
        if (!workerId.equals(dispatch.worker().getWorkerId())) {
            throw new SecurityException("Lance planner is assigned to a different Worker");
        }
        var bytes = call.readObject(dispatch.roster(), dispatch.rosterSha256(), 64 * 1024);
        var owner = runtime.currentReadOwner(group.runId().toString(), call.deadline, call.workflow);
        var selected = LanceCompactionAuthority.AssignedPlanningSource.fromJournal(source, bytes, locator, owner,
                new LanceCompactionFinalWorkerLease.Target(workerId, worker), request.deadlineEpochMs());
        dispatch.requireSeal(selected.seal());
        if (!Arrays.equals(bytes, selected.seal().toByteArray())) {
            throw new IllegalStateException("Noncanonical Lance planning original");
        }
        call.ready();
        return selected;
    }

    @Override
    public void release(CompactionPlanningRequest request, LanceRecordedPlanningIssuance issued, byte[] joined)
            throws IOException {
        var group = planning(request);
        var call = new Call(null);
        var current = call.client.compaction(group, issued.event().taskId(), call.deadline).orElseThrow();
        var dispatch = current.dispatch();
        dispatch.requireSeal(issued.seal());
        if (current.drained() || !Arrays.equals(issued.seal().toByteArray(),
                call.readObject(dispatch.roster(), dispatch.rosterSha256(), 64 * 1024))) {
            throw new IllegalStateException("Missing or previously settled Lance planner");
        }
        var custody = call.custody(group, "planning-drain");
        call.commit(call.client.releaseLancePlanner(group, issued.seal(), joined, operation(), call.deadline), custody);
    }

    private static ByteString operation() {
        return ByteString.copyFromUtf8(UUID.randomUUID().toString());
    }

    @Override
    public boolean enroll(CompactionIssuance issuance) {
        var task = issuance.request();
        var original = issuance.event();
        var group = group(CompactionStageCodec.decodeTask(task));
        var call = new Call(Instant.ofEpochMilli(task.getDeadlineEpochMs()));
        call.ready();
        if (call.client.compaction(group, original.taskId(), call.deadline).isPresent()) return false;
        try {
            var custody = call.custody(group, "schedule");
            var roster = windows.put(custody, task.getSecurity().getTenantId(), original.queryId(),
                    TaskWindowObjects.Purpose.COMPACTION, issuance.roster(), call.workflow, call::ready);
            var window = call.client.compaction(group, task, original.context().timestampMs(),
                    roster.revision(), roster.sha256());
            call.commit(window.open(operation(), call.deadline), custody);
            call.commit(window.reserve(operation(), call.deadline), custody);
            call.commit(window.dispatch(operation(), call.deadline, original.workerId(),
                    original.issuance().workerHost(), original.issuance().workerHttpPort()), custody);
            var result = call.client.dispatched(group, original.taskId(), call.deadline);
            if (!roster.revision().equals(result.roster()) || !roster.sha256().equals(result.rosterSha256())) {
                throw new IllegalStateException("Original compaction roster changed during dispatch");
            }
            result.requireOriginal(task);
            call.ready();
            return true;
        } catch (IOException failure) {
            throw new IllegalStateException("Could not preserve original compaction issuance", failure);
        }
    }

    @Override
    public IssuedCompactionStages.Dispatched live(CompactionStageLocator locator) {
        var group = new CompactionWindow(locator.tableId(), locator.run(), locator.epoch(),
                locator.page(), locator.group());
        var call = new Call(null);
        call.ready();
        var dispatch = call.client.dispatched(group, CompactionWorkerTaskAuthority.taskId(locator.attempt()),
                call.deadline);
        call.workflow.limit(dispatch.expiry());
        var original = call.read(group, locator.attempt(), dispatch);
        if (!locator.equals(CompactionStageLocator.of(original.request()))) {
            throw new IllegalStateException("Foreign stage locator");
        }
        call.ready();
        return new IssuedCompactionStages.Dispatched(original.event(), original.request());
    }

    @Override
    public Optional<CompactionWorkerTaskAuthority.Original> original(CompactionStageCodec.Work work) {
        var call = new Call(null);
        return call.lookup(work).map(result -> new CompactionWorkerTaskAuthority.Original(
                result.history().dispatch().revision(), Optional.of(result.original().event()), true,
                result.history().drained()));
    }

    @Override
    public Optional<CompactionWorkerTaskAuthority.CanonicalRequest> originalRequest(CompactionStageCodec.Work work) {
        var call = new Call(null);
        var group = group(work);
        var id = work.attempt().attemptId();
        var source = call.client.dispatched(group, CompactionWorkerTaskAuthority.taskId(id), call.deadline);
        call.workflow.limit(source.expiry());
        var request = call.read(group, id, source).request();
        if (!work.equals(CompactionStageCodec.decodeTask(request))) {
            throw new IllegalStateException("Unexpected compaction work");
        }
        call.ready();
        return Optional.of(new CompactionWorkerTaskAuthority.CanonicalRequest(request.toByteArray()));
    }

    Optional<CompactionIssuance> original(CompactionWindow group, UUID attempt) {
        return new Call(null).lookup(group, attempt).map(Selected::original);
    }

    private record Selected(CompactionWindow.History history, CompactionIssuance original) {}

    private static String scheduleCustody(CompactionWindow group) {
        return "compaction/" + group.runId() + "/" + group.pageOrdinal() + "/" + group.groupOrdinal() + "/schedule";
    }

    private static String workerDispatchCustody(CompactionWindow group) {
        return "compaction/" + group.runId() + "/" + group.pageOrdinal() + "/" + group.groupOrdinal()
                + "/worker-dispatch";
    }

    private static String hex(com.google.protobuf.ByteString value) {
        return java.util.HexFormat.of().formatHex(value.toByteArray());
    }

    private static TaskRequest parseCanonical(byte[] bytes) {
        try {
            var task = TaskRequest.parseFrom(bytes);
            if (bytes.length == 0 || bytes.length > CompactionWorkerTaskAuthority.MAX_STAGE_REQUEST_BYTES
                    || !task.toByteString().equals(com.google.protobuf.ByteString.copyFrom(bytes))) {
                throw new IllegalArgumentException("Noncanonical original compaction request");
            }
            return task;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original compaction request", malformed);
        }
    }

    private static void validateDispatchOriginal(CompactionWindow group, CompactionStageCodec.Work work,
            TaskWindowMutationRequest original) {
        CompactionWindow.validate(original);
        if (!original.hasDispatch() || !original.getDispatch().hasWorker()
                || !original.getExecutionId().equals(group.runId().toString())
                || !original.getWindowId().equals(group.id()) || original.getWindowAttemptNumber() != 1) {
            throw new IllegalArgumentException("Foreign original compaction task window dispatch");
        }
        var dispatch = original.getDispatch();
        var owner = dispatch.getOwnerFence();
        if (dispatch.getAttemptNumber() != 1
                || !dispatch.getTaskId().equals(CompactionWorkerTaskAuthority.taskId(work.attempt().attemptId()))
                || !owner.getExecutionId().equals(group.runId().toString())
                || !owner.getOwnerId().equals(original.getOwner().getIdentity().getCoordinatorId())
                || !owner.getOwnerIncarnation().equals(original.getOwner().getIdentity().getIncarnation())
                || owner.getFencingToken() <= 0
                || !TaskWindowChecks.validAttemptId(dispatch.getAttemptId())
                || !TaskWindowChecks.validDigest(original.getIntentSha256())
                || dispatch.getWorker().getWorkerId().isBlank()
                || dispatch.getWorker().getHost().isBlank()
                || dispatch.getWorker().getHttpPort() <= 0 || dispatch.getWorker().getHttpPort() > 65_535) {
            throw new IllegalArgumentException("Original compaction dispatch binding changed");
        }
    }

    private TaskWindowCustody currentCustody(String incarnation, String execution) throws IOException {
        Path root = admission.toRealPath();
        Path directory = root.resolve("task-window-" + Sha256Digests.sha256Hex(execution));
        if (Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            return TaskWindowCustody.current(admission, incarnation, execution,
                    com.google.protobuf.ByteString.EMPTY);
        }
        return TaskWindowCustody.begin(admission, incarnation, execution);
    }

    @Override
    public Optional<CompactionWorkerTaskAuthority.OriginalDispatch> retainOriginalDispatch(
            CompactionStageCodec.Work work, byte[] canonicalRequest) {
        var group = group(work);
        var request = parseCanonical(canonicalRequest);
        if (!work.equals(CompactionStageCodec.decodeTask(request))) {
            throw new IllegalArgumentException("Retained original request differs from the planned group");
        }
        var incarnation = runtime.currentProcessFence().getIdentity().getIncarnation();
        try {
            currentCustody(incarnation, workerDispatchCustody(group)).saveOnce("task-request", canonicalRequest);
            var schedule = TaskWindowCustody.current(admission, incarnation, scheduleCustody(group),
                    com.google.protobuf.ByteString.EMPTY);
            byte[] raw = schedule.originalBytes("dispatch", 64 * 1024)
                    .orElseThrow(() -> new IOException("Missing original task window dispatch"));
            var original = TaskWindowMutationRequest.parseFrom(raw);
            if (!Arrays.equals(raw, original.toByteArray())) {
                throw new IOException("Noncanonical original task window dispatch");
            }
            validateDispatchOriginal(group, work, original);
            var dispatch = original.getDispatch();
            return Optional.of(new CompactionWorkerTaskAuthority.OriginalDispatch(
                    hex(original.getOperationId()), hex(dispatch.getAttemptId()),
                    dispatch.getWorker().getWorkerId(), dispatch.getWorker().getHost(),
                    dispatch.getWorker().getHttpPort(), dispatch.getOwnerFence().getFencingToken(),
                    canonicalRequest, false));
        } catch (IOException | IllegalArgumentException failure) {
            throw new IllegalStateException("Cannot retain original compaction dispatch", failure);
        }
    }

    @Override
    public Optional<CompactionWorkerTaskAuthority.OriginalDispatch> resolveOriginalDispatch(
            CompactionStageCodec.Work work) {
        var group = group(work);
        Optional<TaskWindowCustody> recovered;
        try {
            recovered = TaskWindowCustody.recover(admission, scheduleCustody(group),
                    com.google.protobuf.ByteString.EMPTY);
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot recover original compaction dispatch custody", failure);
        }
        if (recovered.isEmpty()) return Optional.empty();
        try {
            var schedule = recovered.orElseThrow();
            byte[] raw = schedule.originalBytes("dispatch", 64 * 1024)
                    .orElseThrow(() -> new IOException("Missing original task window dispatch"));
            var original = TaskWindowMutationRequest.parseFrom(raw);
            if (!Arrays.equals(raw, original.toByteArray())) {
                throw new IOException("Noncanonical original task window dispatch");
            }
            validateDispatchOriginal(group, work, original);
            byte[] canonicalRequest = null;
            var workerCustody = TaskWindowCustody.recover(admission, workerDispatchCustody(group),
                    com.google.protobuf.ByteString.EMPTY);
            if (workerCustody.isPresent()) {
                canonicalRequest = workerCustody.orElseThrow().originalBytes("task-request",
                        CompactionWorkerTaskAuthority.MAX_STAGE_REQUEST_BYTES + 64).orElse(null);
            }
            var call = new Call(null);
            if (canonicalRequest == null) {
                canonicalRequest = call.originalRequest(work).map(value -> value.bytes())
                        .orElseThrow(() -> new IOException("Original compaction request is not retained"));
            }
            if (!work.equals(CompactionStageCodec.decodeTask(parseCanonical(canonicalRequest)))) {
                throw new IOException("Retained compaction request differs from the planned group");
            }
            boolean resolved = false;
            try {
                var response = call.client.resolve(original, call.deadline);
                if (response.hasReceipt()) {
                    TaskWindowChecks.requireReceipt(original, response.getReceipt());
                    resolved = true;
                }
            } catch (RuntimeException unavailable) {
                // Resolution unavailable or missing never grants a resend or release.
                resolved = false;
            }
            var dispatch = original.getDispatch();
            return Optional.of(new CompactionWorkerTaskAuthority.OriginalDispatch(
                    hex(original.getOperationId()), hex(dispatch.getAttemptId()),
                    dispatch.getWorker().getWorkerId(), dispatch.getWorker().getHost(),
                    dispatch.getWorker().getHttpPort(), dispatch.getOwnerFence().getFencingToken(),
                    canonicalRequest, resolved));
        } catch (IOException | IllegalArgumentException failure) {
            throw new IllegalStateException("Cannot resolve original compaction dispatch", failure);
        }
    }

    @Override
    public void stage(TaskRequest request, TaskStateEvent event) {
        var work = CompactionStageCodec.decodeTask(request);
        var group = group(work);
        var attempt = work.attempt().attemptId();
        var call = new Call(null);
        var selected = call.lookup(work).orElseThrow();
        var output = event.reportAuthority().compactionOutput();
        if (!request.equals(selected.original().request())
                || !event.workerId().equals(selected.original().event().workerId())
                || !event.queryId().equals(selected.original().event().queryId())
                || !event.taskId().equals(selected.original().event().taskId())
                || !output.issuanceEventId().equals(attempt)) {
            throw new IllegalStateException("Stage report changed the original compaction task");
        }
        var report = output.canonicalReport();
        if (!output.equals(evidence(request, report))) throw new IllegalArgumentException("Foreign stage output");
        var previous = pages.stage(group, attempt);
        if (previous.isPresent()) {
            var retained = previous.orElseThrow();
            if (retained.sequence() != event.reportSequence() || retained.timestampMs() != event.context().timestampMs()
                    || !Arrays.equals(report, call.stageBytes(retained))) {
                throw new IllegalStateException("Compaction stage report changed on replay");
            }
            return;
        }
        if (selected.history().drained()) throw new IllegalStateException("Compaction already drained");
        try {
            var saved = windows.put(call.custody(group, "stage"), request.getSecurity().getTenantId(), event.queryId(),
                    TaskWindowObjects.Purpose.STAGE, report, call.workflow, call::existing);
            pages.recordStage(group, attempt, event.reportSequence(), event.context().timestampMs(),
                    saved.revision(), saved.sha256(),work.attempt(),output.outputFiles());
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot preserve the original compaction stage report", failure);
        }
    }

    private static TaskStateEvent.CompactionOutput evidence(TaskRequest task, byte[] bytes) {
        try {
            var report = TaskReport.parseFrom(bytes);
            var receipt = CompactionStageCodec.requireStageReport(task, report);
            if (!Arrays.equals(bytes, report.toByteArray())) {
                throw new IllegalStateException("Noncanonical compaction stage report");
            }
            return new TaskStateEvent.CompactionOutput(CompactionStageLocator.of(task).attempt(),
                    receipt.outputInventorySha256(), receipt.receiptReference(), receipt.outputFiles(),
                    receipt.outputBytes(), bytes);
        } catch (IOException malformed) {
            throw new IllegalStateException("Invalid stored compaction report", malformed);
        }
    }

    @Override
    public Optional<CompactionWorkerTaskAuthority.StageEvidence> stageEvidence(CompactionStageCodec.Work work) {
        var call = new Call(null);
        return call.lookup(work).flatMap(selected -> pages.stage(group(work), work.attempt().attemptId())
                .map(stage -> {
                    var task = selected.original().request();
                    return new CompactionWorkerTaskAuthority.StageEvidence(task.toByteArray(),
                            evidence(task, call.stageBytes(stage)));
                }));
    }

    Optional<CompactionStage.Receipt> receipt(CompactionWindow group, UUID attempt) {
        var call = new Call(null);
        return call.lookup(group, attempt).filter(current -> current.history().output().isPresent())
                .map(selected -> {
                    var task = selected.original().request();
                    var stage = pages.stage(group, attempt).orElseThrow();
                    try {
                        var report = call.stageBytes(stage);
                        evidence(task, report);
                        return CompactionStageCodec.requireStageReport(task, TaskReport.parseFrom(report));
                    } catch (IOException malformed) {
                        throw new IllegalStateException("Invalid retained compaction receipt", malformed);
                    }
                });
    }

    @Override
    public void drain(TaskRequest request, byte[] receipt) {
        var call = new Call(null);
        var original = call.lookup(CompactionStageCodec.decodeTask(request)).orElseThrow();
        if (!request.equals(original.original().request())) throw new IllegalStateException("Foreign drain");
        call.finish(original, receipt, request.getAttempt().getExecutionOwner().getFencingToken());
    }

    @Override
    public boolean recover(CompactionStageCodec.Work work, ExecutionAnchor successor, long revision, byte[] receipt) {
        var call = new Call(successor.expiresAt());
        var process = runtime.currentProcessFence().getIdentity();
        var original = call.lookup(work).orElseThrow();
        if (!successor.ownerId().equals(process.getCoordinatorId())
                || !successor.ownerIncarnation().equals(process.getIncarnation())
                || !successor.executionId().equals(original.original().event().queryId())
                || successor.fencingToken() <= original.history().dispatch().owner().getFencingToken()
                || revision != original.history().dispatch().revision()) {
            throw new IllegalStateException("Foreign compaction recovery owner");
        }
        call.finish(original, receipt, successor.fencingToken());
        return true;
    }

    private final class Call {
        private final Instant deadline;
        private final MetaCallDeadline workflow;
        private final TaskWindowRecovery client;

        private Call(Instant expiry) {
            var cap = MetaCallDeadline.absoluteAfter(CALL);
            deadline = expiry != null && expiry.isBefore(cap)
                    ? expiry.truncatedTo(java.time.temporal.ChronoUnit.MICROS) : cap;
            workflow = MetaCallDeadline.start(deadline, CALL);
            existing();
            client = runtime.taskWindows(CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS);
        }

        private void ready() { runtime.requireConfirmedReady(workflow); }
        private void existing() { runtime.requireExistingExecutionLease(workflow); }

        private TaskWindowCustody custody(CompactionWindow group, String phase) throws IOException {
            return TaskWindowCustody.begin(admission, runtime.currentProcessFence().getIdentity().getIncarnation(),
                    "compaction/" + group.runId() + "/" + group.pageOrdinal() + "/" + group.groupOrdinal()
                            + "/" + phase);
        }

        private void commit(TaskWindowRecovery.Operation operation, TaskWindowCustody custody) throws IOException {
            var original = operation.original();
            custody.save(TaskWindowCustody.action(original), original.toByteArray());
            if (original.hasComplete() || original.hasCancel()) existing();
            else ready();
            try {
                var status = operation.submit();
                if (!status.hasReceipt()) {
                    throw new IllegalStateException("Compaction " + original.getActionCase() + " rejected: "
                            + status.getUnavailable().getReason());
                }
            } catch (StatusRuntimeException failure) {
                switch (failure.getStatus().getCode()) {
                    case UNAVAILABLE, UNKNOWN, DEADLINE_EXCEEDED -> {
                        existing();
                        var status = client.resolve(custody.original(original), deadline);
                        if (!status.hasReceipt()) {
                            throw new IllegalStateException("Unresolved original " + original.getActionCase(), failure);
                        }
                    }
                    default -> throw failure;
                }
            }
        }

        private Optional<Selected> lookup(CompactionStageCodec.Work work) {
            return lookup(group(work), work.attempt().attemptId()).map(selected -> {
                if (!work.equals(CompactionStageCodec.decodeTask(selected.original().request()))) {
                    throw new IllegalStateException("Compaction group changed");
                }
                return selected;
            });
        }

        private Optional<Selected> lookup(CompactionWindow group, UUID attempt) {
            var task = CompactionWorkerTaskAuthority.taskId(attempt);
            return client.compaction(group, task, deadline).map(history -> {
                var selected = new Selected(history, read(group, attempt, history.dispatch()));
                history.output().ifPresent(output -> verifyDrain(selected.original().request(), output));
                return selected;
            });
        }

        private CompactionIssuance read(CompactionWindow expected, UUID attempt, CompactionWindow.Dispatch bound) {
            var endpoint = bound.worker();
            var bytes = readObject(bound.roster(), bound.rosterSha256(), CompactionIssuance.MAX_BYTES);
            var issuance = CompactionIssuance.read(bytes, endpoint.getWorkerId(), endpoint.getHost(),
                    endpoint.getHttpPort());
            var work = CompactionStageCodec.decodeTask(issuance.request());
            if (!expected.equals(group(work)) || !attempt.equals(work.attempt().attemptId())) {
                throw new IllegalStateException("Original roster belongs to a different compaction group");
            }
            bound.requireOriginal(issuance.request());
            existing();
            return issuance;
        }

        private byte[] stageBytes(MetaCompactionPages.StageEvidence evidence) {
            return readObject(evidence.stage(), evidence.digest(), CompactionWorkerTaskAuthority.MAX_STAGE_REQUEST_BYTES);
        }

        private byte[] readObject(org.pangrova.common.file.ExactObjectRevision object, String digest, int max) {
            try {
                return objects.read(object, digest, max, workflow, this::existing);
            } catch (IOException invalid) {
                throw new IllegalStateException("Cannot verify retained compaction original", invalid);
            }
        }

        private void verifyDrain(TaskRequest task, CompactionWindow.Output output) {
            var bytes = readObject(output.revision(), output.sha256(), CanonicalExecutionDrainReports.MAX_CANONICAL_BYTES);
            var report = CanonicalExecutionDrainReports.decode(bytes, task.getAttempt());
            if (report.getState() != TaskState.TASK_STATE_FINISHED
                    || report.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED
                    || !Arrays.equals(bytes, report.toByteArray())) {
                throw new IllegalStateException("Invalid retained compaction release");
            }
        }

        private void finish(Selected original, byte[] receipt, long token) {
            var task = original.original().request();
            var report = CanonicalExecutionDrainReports.decode(receipt, task.getAttempt());
            var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report).toByteArray();
            boolean finished = report.getState() == TaskState.TASK_STATE_FINISHED;
            if (original.history().drained()) {
                var output = original.history().output();
                if (finished != output.isPresent() || output.isPresent()
                        && !output.orElseThrow().sha256().equals(org.pangrova.common.crypto.Sha256Digests
                                .sha256Hex(compact))) {
                    throw new IllegalStateException("Conflicting original compaction release");
                }
                return;
            }
            var work = CompactionStageCodec.decodeTask(task);
            var group = group(work);
            CompactionWindow.Output output = null;
            if (finished) {
                var stage = pages.stage(group, work.attempt().attemptId()).orElseThrow();
                evidence(task, stageBytes(stage));
            }
            try {
                var custody = custody(group, "drain");
                if (finished) {
                    var saved = windows.put(custody, task.getSecurity().getTenantId(),
                            original.original().event().queryId(), TaskWindowObjects.Purpose.REPORT, compact,
                            workflow, this::existing);
                    output = new CompactionWindow.Output(saved.revision(), saved.sha256());
                }
                commit(client.settleCompaction(task, token, compact, output, operation(), deadline), custody);
            } catch (IOException failure) {
                throw new IllegalStateException("Cannot preserve original compaction release", failure);
            }
        }
    }
}
