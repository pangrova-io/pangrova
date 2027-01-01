package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.StatusRuntimeException;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.coordinator.query.statement.CompactionIssuance;
import org.pangrova.coordinator.query.statement.CompactionStageJournal;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.coordinator.query.statement.LanceQualifiedFinalization;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningIssuance;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunAdmission;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.CompactionPageClient;
import org.pangrova.metastore.client.CompactionWindow;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.TaskWindowRecovery;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BooleanSupplier;

/** A table group has one original dispatch. Stage output stays separate from the physical release. */
record MetaCompactionStages(CoordinatorMetaRuntime runtime, TaskWindowObjects windows, MetaSourceObjects objects,
        Path admission, MetaCompactionPages pages) implements CompactionStageJournal, IssuedCompactionStages.Source,
        LanceQualifiedFinalization.Journal {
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
        issue(planning(request), request.tenant(), issued.event(), issued.seal(), "planning");
    }

    private static CompactionWindow finalization(FinalizationDispatch dispatch) {
        var run = dispatch.request().run();
        return CompactionWindow.finalization(run.tableId(), run.runId(), run.epoch(),
                LanceCompactionFinalCommand.pageIndex(dispatch.lease().role()));
    }

    private static TaskAdmissionSealRequest seal(FinalizationDispatch dispatch, TaskStateEvent event)
            throws IOException {
        var seal = TaskAdmissionSealRequest.parseFrom(event.issuance().admissionSeal());
        var lease = dispatch.lease();
        var attempt = seal.getAttempt();
        CanonicalTaskAdmissionSeals.validate(seal, event.taskId());
        if (!event.queryId().equals(lease.owner().executionId()) || !event.queryId().equals(attempt.getQueryOrJobId())
                || !attempt.getExecutionOwner().getOwnerId().equals(lease.owner().ownerId())
                || !attempt.getExecutionOwner().getOwnerIncarnation().equals(lease.owner().ownerIncarnation())
                || attempt.getExecutionOwner().getFencingToken() != lease.owner().fencingToken()
                || seal.getDeadlineEpochMs() != lease.deadlineEpochMs()
                || attempt.getControlEpoch() != lease.controlEpoch()
                || !event.workerId().equals(lease.target().workerId())
                || !attempt.getWorkerExecutionIdentity().equals(lease.target().identity().toProto())) {
            throw new SecurityException("Lance finalization task differs from its original assignment");
        }
        return seal;
    }

    @Override
    public void issue(FinalizationDispatch dispatch, TaskStateEvent event) throws IOException {
        issue(finalization(dispatch), dispatch.request().tenant(), event, seal(dispatch, event), "finalization");
    }

    private void issue(CompactionWindow group, String tenant, TaskStateEvent event,
            TaskAdmissionSealRequest seal, String phase) throws IOException {
        var call = new Call(Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
        call.ready();
        if (call.client.compaction(group, event.taskId(), call.deadline).isPresent()) {
            throw new IllegalStateException("Lance control task already has a dispatch");
        }
        var custody = call.custody(group, phase);
        var bytes = seal.toByteArray();
        var roster = windows.put(custody, tenant, event.queryId(),
                TaskWindowObjects.Purpose.COMPACTION, bytes, call.workflow, call::ready);
        var window = call.client.readOutput(org.pangrova.metastore.client.ReadTaskWindow.Source.compaction(group),
                seal, roster.revision(), roster.sha256(), Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
        call.commit(window.open(operation(), call.deadline), custody);
        call.commit(window.reserve(operation(), call.deadline), custody);
        call.commit(window.dispatch(operation(), call.deadline, event.workerId(),
                event.issuance().workerHost(), event.issuance().workerHttpPort()), custody);
        var dispatch = call.client.dispatched(group, event.taskId(), call.deadline);
        if (!dispatch.roster().equals(roster.revision()) || !dispatch.rosterSha256().equals(roster.sha256())
                || !dispatch.worker().getWorkerId().equals(event.workerId())) {
            throw new IllegalStateException("Lance control task custody changed");
        }
        dispatch.requireSeal(seal);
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
        release(planning(request), issued.seal(), joined, "planning-drain");
    }

    @Override
    public void release(FinalizationDispatch dispatch, TaskStateEvent event, byte[] joined) throws IOException {
        release(finalization(dispatch), seal(dispatch, event), joined, "finalization-drain");
    }

    private void release(CompactionWindow group, TaskAdmissionSealRequest seal, byte[] joined, String phase)
            throws IOException {
        var call = new Call(null);
        var current = call.client.compaction(group, seal.getAttempt().getTaskId(), call.deadline).orElseThrow();
        var dispatch = current.dispatch();
        dispatch.requireSeal(seal);
        if (current.drained() || !Arrays.equals(seal.toByteArray(),
                call.readObject(dispatch.roster(), dispatch.rosterSha256(), 64 * 1024))) {
            throw new IllegalStateException("Missing or previously settled Lance control task");
        }
        var custody = call.custody(group, phase);
        call.commit(call.client.releaseLanceControl(group, seal, joined, operation(), call.deadline), custody);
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
            var dispatch = window.dispatch(operation(), call.deadline, original.workerId(),
                    original.issuance().workerHost(), original.issuance().workerHttpPort());
            // A committed window assignment is not a Worker transport entry. Preserve
            // which exact operation was prepared before Meta can accept that assignment.
            var transport = call.custody(group, "worker-dispatch");
            transport.save("prepared", dispatch.original().getIntentSha256().toByteArray());
            call.commit(dispatch, custody);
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

    private static TaskWindowMutationRequest dispatchOriginal(TaskWindowCustody schedule) throws IOException {
        byte[] bytes = schedule.originalBytes("dispatch", 64 * 1024)
                .orElseThrow(() -> new IOException("Missing original task window dispatch"));
        var original = TaskWindowMutationRequest.parseFrom(bytes);
        if (!Arrays.equals(bytes, original.toByteArray())) {
            throw new IOException("Noncanonical original task window dispatch");
        }
        return original;
    }

    private static boolean prepared(TaskWindowCustody transport, TaskWindowMutationRequest original)
            throws IOException {
        var planned = transport.originalBytes("prepared", 32);
        if (planned.isEmpty()) return false;
        if (!original.getIntentSha256().equals(ByteString.copyFrom(planned.orElseThrow()))) {
            throw new IOException("Compaction transport was prepared for another dispatch");
        }
        return true;
    }

    private static CompactionWorkerTaskAuthority.OriginalDispatch binding(TaskWindowMutationRequest original,
            byte[] canonicalRequest, boolean resolved) {
        var dispatch = original.getDispatch();
        return new CompactionWorkerTaskAuthority.OriginalDispatch(
                hex(original.getOperationId()), hex(dispatch.getAttemptId()),
                dispatch.getWorker().getWorkerId(), dispatch.getWorker().getHost(),
                dispatch.getWorker().getHttpPort(), dispatch.getOwnerFence().getFencingToken(),
                canonicalRequest, resolved);
    }

    @Override
    public Optional<CompactionWorkerTaskAuthority.OriginalDispatch> retainOriginalDispatch(
            CompactionStageCodec.Work work, byte[] canonicalRequest) {
        var group = group(work);
        var request = parseCanonical(canonicalRequest);
        if (!work.equals(CompactionStageCodec.decodeTask(request))) {
            throw new IllegalArgumentException("Retained original request differs from the planned group");
        }
        var owner = runtime.currentProcessFence();
        var incarnation = owner.getIdentity().getIncarnation();
        try {
            var schedule = TaskWindowCustody.current(admission, incarnation, scheduleCustody(group), ByteString.EMPTY);
            var original = dispatchOriginal(schedule);
            group.requireOriginalDispatch(original, request);
            if (!owner.equals(original.getOwner())) throw new IOException("Compaction dispatch owner changed");
            var transport = TaskWindowCustody.current(admission, incarnation, workerDispatchCustody(group),
                    ByteString.EMPTY);
            if (!prepared(transport, original)) throw new IOException("No prepared compaction transport");

            // A resolved operation is history only. First transport still needs the live
            // assignment for this exact owner, worker incarnation, endpoint and request.
            var call = new Call(Instant.ofEpochMilli(request.getDeadlineEpochMs()));
            call.ready();
            var current = call.client.dispatched(group, original.getDispatch().getTaskId(), call.deadline);
            current.requireOriginal(request);
            if (!current.worker().equals(original.getDispatch().getWorker())
                    || !current.rosterSha256().equals(hex(original.getDispatch().getPlanRosterSha256()))) {
                throw new IOException("Compaction transport differs from current dispatch");
            }
            call.ready();
            if (!transport.saveOnce("task-request", canonicalRequest)) return Optional.empty();
            call.ready();
            return Optional.of(binding(original, canonicalRequest, false));
        } catch (IOException | IllegalArgumentException failure) {
            throw new IllegalStateException("Cannot retain original compaction dispatch", failure);
        }
    }

    @Override
    public Optional<CompactionWorkerTaskAuthority.OriginalDispatch> resolveOriginalDispatch(
            CompactionStageCodec.Work work) {
        var group = group(work);
        try {
            var recovered = TaskWindowCustody.recover(admission, scheduleCustody(group), ByteString.EMPTY);
            var workerCustody = TaskWindowCustody.recover(admission, workerDispatchCustody(group), ByteString.EMPTY);
            if (recovered.isEmpty() && workerCustody.isEmpty()) return Optional.empty();
            var original = dispatchOriginal(recovered.orElseThrow(() -> new IOException("Missing original schedule")));
            var transport = workerCustody.orElseThrow(() -> new IOException("Missing compaction transport custody"));
            var retained = transport.originalBytes("task-request",
                    CompactionWorkerTaskAuthority.MAX_STAGE_REQUEST_BYTES + 64);
            var canonicalRequest = retained.isPresent() ? retained.orElseThrow()
                    : originalRequest(work).map(CompactionWorkerTaskAuthority.CanonicalRequest::bytes)
                            .orElseThrow(() -> new IOException("Original compaction request is not retained"));
            var task = parseCanonical(canonicalRequest);
            if (!work.equals(CompactionStageCodec.decodeTask(task))) {
                throw new IOException("Retained compaction request differs from the planned group");
            }
            group.requireOriginalDispatch(original, task);
            if (!original.getOwner().equals(runtime.currentProcessFence())) {
                // A successor can inspect the old request for drain recovery only.
                return Optional.of(binding(original, canonicalRequest, false));
            }
            var call = new Call(null);
            boolean resolved;
            try {
                resolved = call.client.resolve(original, call.deadline).hasReceipt();
            } catch (StatusRuntimeException unavailable) {
                // An unconfirmed operation never permits a send or a release.
                resolved = false;
            }
            if (resolved && retained.isEmpty() && prepared(transport, original)
                    && original.getOwner().equals(runtime.currentProcessFence())) {
                // A same-process handoff stopped after enrollment but before the first
                // transport claim. The caller must still win saveOnce under a live grant.
                return Optional.empty();
            }
            return Optional.of(binding(original, canonicalRequest, resolved));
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
        call.finish(original, receipt, request.getAttempt().getExecutionOwner().getFencingToken(), Optional.empty());
    }

    /** The immutable roster and the original window revision are sufficient only to request an exit. */
    record Drain(CompactionStageCodec.Work work, long revision, TaskStateEvent issued,
            Optional<TaskWindowCustody> acknowledgedReport) {}

    Optional<Drain> pendingDrain(TableMaintenanceRun run, ExecutionAnchor claim,
            WorkerCompactionStatus.Page observed, int index) {
        var call = new Call(claim.expiresAt());
        var admitted = WorkerCompactionRunAdmission.reopen(run);
        var key = new CompactionPageClient.Key(run.tableId(), run.runId(),
                Long.parseLong(run.details().get("lease_epoch")), observed.ordinal());
        var page = runtime.compactionPage().page(key, call.deadline, call.workflow).orElseThrow();
        if (!WorkerCompactionRecoveryRuntime.successor(claim, run) || !page.key().equals(key)
                || page.attempts().size() != observed.groups() || index < 0 || index >= page.attempts().size()) {
            throw new SecurityException("Compaction recovery page changed");
        }
        if (page.settlement().isPresent()) return Optional.empty();
        var group = new CompactionWindow(key.table(), key.run(), key.epoch(), key.ordinal(), key.ordinal() + index);
        var attempt = page.attempts().get(index);
        var history = call.client.compaction(group, CompactionWorkerTaskAuthority.taskId(attempt), call.deadline);
        if (history.isEmpty() || history.orElseThrow().drained()) return Optional.empty();
        var dispatch = history.orElseThrow().dispatch();
        var issuance = call.read(group, attempt, dispatch);
        var task = issuance.request();
        var work = CompactionStageCodec.decodeTask(task);
        var plan = work.attempt().plan();
        var source = org.pangrova.protocol.catalog.CompactionStageRequest.admitted(task);
        var original = new CompactionPlanningRequest(plan.run(), source.key(), plan.table(), plan.budget(),
                work.catalog(), task.getSecurity(), task.getDeadlineEpochMs());
        var owner = dispatch.owner();
        if (!page.plan().equals(plan.identity().admissionSha256())
                || !page.inventories().get(index).equals(work.attempt().group().inputInventorySha256())
                || !plan.run().holder().equals(run.details().get("lease_holder"))
                || !plan.run().versionBefore().equals(run.versionBefore())
                || !original.tenant().equals(run.details().get("maintenance_tenant"))
                || !original.principal().equals(run.actor()) || !plan.budget().equals(admitted.budget())
                || original.deadlineEpochMs() != admitted.deadline().toEpochMilli()
                || !original.catalogSha256().equals(admitted.catalogSha256())
                || !original.securitySha256().equals(admitted.securitySha256())
                || !original.tableSha256().equals(admitted.tableSha256())
                || !owner.getOwnerId().equals(admitted.ownerId())
                || !owner.getOwnerIncarnation().equals(admitted.ownerIncarnation())
                || owner.getFencingToken() != admitted.executionFence()) {
            throw new SecurityException("Compaction drain differs from the original run admission");
        }
        call.existing();
        return call.pending(group, dispatch, work, issuance.event());
    }

    @Override
    public boolean recover(CompactionStageCodec.Work work, ExecutionAnchor successor, long revision, byte[] receipt) {
        return recover(work, successor, revision, receipt, new Call(successor.expiresAt()), Optional.empty());
    }

    void recover(Drain original, ExecutionAnchor successor, byte[] receipt, BooleanSupplier active) {
        recover(original.work(), successor, original.revision(), receipt,
                new Call(successor.expiresAt(), Optional.of(active)), original.acknowledgedReport());
    }

    private boolean recover(CompactionStageCodec.Work work, ExecutionAnchor successor, long revision,
            byte[] receipt, Call call, Optional<TaskWindowCustody> report) {
        var process = runtime.currentProcessFence().getIdentity();
        var original = call.lookup(work).orElseThrow();
        if (!successor.ownerId().equals(process.getCoordinatorId())
                || !successor.ownerIncarnation().equals(process.getIncarnation())
                || !successor.executionId().equals(original.original().event().queryId())
                || successor.fencingToken() <= original.history().dispatch().owner().getFencingToken()
                || revision != original.history().dispatch().revision()) {
            throw new IllegalStateException("Foreign compaction recovery owner");
        }
        call.finish(original, receipt, successor.fencingToken(), report);
        return true;
    }

    private final class Call {
        private final Instant deadline;
        private final MetaCallDeadline workflow;
        private final TaskWindowRecovery client;

        private final Optional<BooleanSupplier> recovery;

        private Call(Instant expiry) {
            this(expiry, Optional.empty());
        }

        private Call(Instant expiry, Optional<BooleanSupplier> recovery) {
            this.recovery = recovery;
            var cap = MetaCallDeadline.absoluteAfter(CALL);
            deadline = expiry != null && expiry.isBefore(cap)
                    ? expiry.truncatedTo(java.time.temporal.ChronoUnit.MICROS) : cap;
            workflow = MetaCallDeadline.start(deadline, CALL);
            existing();
            client = runtime.taskWindows(CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS);
        }

        private void ready() { runtime.requireConfirmedReady(workflow); }
        private void existing() { runtime.requireExistingExecutionLease(workflow); }

        private String custodyKey(CompactionWindow group, String phase) {
            return "compaction/" + group.runId() + "/" + group.pageOrdinal() + "/" + group.groupOrdinal()
                    + "/" + phase;
        }

        private TaskWindowCustody custody(CompactionWindow group, String phase) throws IOException {
            return TaskWindowCustody.begin(admission, runtime.currentProcessFence().getIdentity().getIncarnation(),
                    custodyKey(group, phase));
        }

        // A prior settlement owns this slot. Only its saved intent can be resolved, and only the
        // authoritative window on a later poll can establish that the release is durable.
        private Optional<Drain> pending(CompactionWindow group, CompactionWindow.Dispatch dispatch,
                CompactionStageCodec.Work work, TaskStateEvent issued) {
            try {
                var settlement = TaskWindowCustody.recover(admission, custodyKey(group, "reported-drain"),
                        ByteString.EMPTY);
                var prior = settlement.isPresent() ? settlement
                        : TaskWindowCustody.recover(admission, custodyKey(group, "drain"), ByteString.EMPTY);
                if (prior.isEmpty()) return Optional.of(new Drain(work, dispatch.revision(), issued, Optional.empty()));
                var saved = prior.orElseThrow();
                var complete = saved.originalBytes("complete", 64 * 1024);
                var cancel = saved.originalBytes("cancel", 64 * 1024);
                if (complete.isEmpty() && cancel.isEmpty()) {
                    // A report PUT has a separate lifetime from its first Complete. A START alone
                    // cannot prove a version. Neither absence nor an ACK permits another PUT.
                    if (settlement.isPresent() || saved.originalBytes("report-start", 64 * 1024).isEmpty()
                            || saved.originalBytes("report-ack", 64 * 1024).isEmpty()) return Optional.empty();
                    return Optional.of(new Drain(work, dispatch.revision(), issued, prior));
                }
                var original = TaskWindowMutationRequest.parseFrom(complete.or(() -> cancel).orElseThrow());
                if (original.hasComplete() != complete.isPresent() || original.hasCancel() != cancel.isPresent()
                        || !original.getExecutionId().equals(group.runId().toString())
                        || !original.getWindowId().equals(group.id()) || original.getWindowAttemptNumber() != 1
                        || !dispatch.attemptId().equals(original.hasComplete() ? original.getComplete().getAttemptId()
                                : original.getCancel().getAttemptId())
                        || !dispatch.checksum().equals(original.hasComplete() ? original.getComplete().getRequestChecksum()
                                : original.getCancel().getRequestChecksum())) {
                    throw new IOException("Foreign compaction settlement");
                }
                if (original.getOwner().equals(runtime.currentProcessFence())) {
                    existing();
                    client.resolve(saved.original(original), deadline);
                }
                return Optional.empty();
            } catch (IOException failure) {
                throw new IllegalStateException("Cannot verify original compaction settlement", failure);
            }
        }

        private void requireSettlement() {
            existing();
            if (recovery.isPresent() && !recovery.orElseThrow().getAsBoolean()) {
                throw new IllegalStateException("Compaction recovery is no longer serving this grant");
            }
        }

        private void commit(TaskWindowRecovery.Operation operation, TaskWindowCustody custody) throws IOException {
            var original = operation.original();
            custody.save(TaskWindowCustody.action(original), original.toByteArray());
            if (original.hasComplete() || original.hasCancel()) requireSettlement();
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

        private void finish(Selected original, byte[] receipt, long token, Optional<TaskWindowCustody> prior) {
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
                if (prior.isPresent() && (!finished || recovery.isEmpty()
                        || token <= original.history().dispatch().owner().getFencingToken())) {
                    throw new SecurityException("Stored compaction report requires a confirmed successor completion");
                }
                if (finished) {
                    String tenant = task.getSecurity().getTenantId();
                    String execution = original.original().event().queryId();
                    var saved = prior.isPresent()
                            ? windows.confirmedReport(prior.orElseThrow(), tenant, execution, compact, workflow,
                                    this::requireSettlement)
                            : windows.put(custody(group, "drain"), tenant, execution, TaskWindowObjects.Purpose.REPORT,
                                    compact, workflow, this::requireSettlement);
                    output = new CompactionWindow.Output(saved.revision(), saved.sha256());
                }
                var operation = client.settleCompaction(task, token, compact, output, operation(), deadline);
                requireSettlement();
                // The original owner and any successor compete for the same create-only Complete.
                // Recovery never appends to a predecessor's read-only object custody.
                commit(operation, custody(group, finished ? "reported-drain" : "drain"));
            } catch (IOException failure) {
                throw new IllegalStateException("Cannot preserve original compaction release", failure);
            }
        }
    }
}
