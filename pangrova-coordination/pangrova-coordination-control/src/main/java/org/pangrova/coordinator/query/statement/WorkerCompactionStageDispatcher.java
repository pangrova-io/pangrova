package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.TaskJournalEventContext;
import org.pangrova.coordinator.task.CompactionTaskDispatch;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.scheduler.api.exception.TaskDispatchException;

import com.google.protobuf.InvalidProtocolBufferException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Stage-only orchestration over the existing durable execution journal and Worker dispatcher.
 * Not installed until the Worker report and independent production admission contracts qualify.
 * Neither dispatch nor an exit-only recovery result means the staged inventory was obtained.
 */
public final class WorkerCompactionStageDispatcher {
    private final TaskDispatcher dispatcher;
    private final Consumer<TaskStateEvent> appendStage;
    private final JoinedDrainRetention retainDrain;
    private final RecoveredTaskDrainJournal recovered;
    private final CompactionWorkerTaskAuthority authority;
    private final CompactionTaskDispatch tracker;

    /** Same durable journal owner for the joined physical exit, without its mutation/lifecycle API. */
    @FunctionalInterface
    private interface JoinedDrainRetention {
        void retain(String executionId, String taskId, String ownerIncarnation, long fencingToken,
                String attemptSha256, byte[] receipt);
    }

    public enum Status {
        DISPATCH_ACKNOWLEDGED,
        ORIGINAL_REMAINS_OWNED,
        ORIGINAL_DRAIN_RETAINED
    }

    /** Connects stage-only dispatch and recovery to the admitted durable authority. */
    public WorkerCompactionStageDispatcher(TaskDispatcher dispatcher, QueryStateJournal journal,
            RecoveredTaskDrainJournal recovered, CompactionWorkerTaskAuthority authority,
            CompactionTaskDispatch tracker) {
        this.dispatcher = Objects.requireNonNull(dispatcher);
        Objects.requireNonNull(journal);
        appendStage = journal::appendTaskEventSync;
        retainDrain = journal::retainJoinedTaskDrain;
        this.recovered = Objects.requireNonNull(recovered);
        this.authority = Objects.requireNonNull(authority);
        this.tracker = Objects.requireNonNull(tracker);
    }

    /** Candidate selected by a qualified scheduler, not by recovery of an already owned attempt. */
    public record Admission(SubmitTaskRequest request, WorkerInfo worker) {
        public Admission {
            Objects.requireNonNull(request, "request");
            Objects.requireNonNull(worker, "worker");
        }
    }

    /**
     * Visits one original attempt without waiting for execution completion. Transport admission and
     * same-owner admission replay or successor drain recovery retain their existing request deadlines. The scheduler
     * controls the number of such operations; a pending original must never be replaced.
     */
    public Optional<CompactionStage.Receipt> advanceOwned(CompactionStageCodec.Work work,
            ExecutionAnchor anchor, Supplier<Optional<Admission>> admission,
            BooleanSupplier permitOriginalAction, Runnable requireAuthority) {
        requireRun(work, anchor);
        requireAuthority.run();
        var original = find(work);
        if (original.isEmpty()) {
            var candidate = admission.get();
            if (candidate.isPresent()) {
                var selected = candidate.orElseThrow();
                if (!work.equals(CompactionStageCodec.decode(selected.request().taskRequest().getCompactionStage()))) {
                    throw new IllegalArgumentException("Compaction admission differs from its planned group");
                }
                requireAuthority.run();
                issue(selected.request(), selected.worker(), anchor);
            }
        } else {
            var owned = original.orElseThrow();
            if (owned.bound() && !owned.drained()) {
                var issued = owned.issuance().orElseThrow();
                if (issued.issuance().fencingToken() < anchor.fencingToken()
                        && permitOriginalAction.getAsBoolean()) {
                    requireAuthority.run();
                    recover(work, anchor);
                } else if (sameOwner(issued, anchor)
                        && !tracker.originalDispatchAcknowledged(issued.taskId())
                        && recoverStageReceipt(work).isEmpty()
                        && permitOriginalAction.getAsBoolean()) {
                    requireAuthority.run();
                    replayOriginal(work, anchor, owned);
                }
            }
        }
        requireAuthority.run();
        // Fresh durable state, not any synchronous acknowledgement, proves physical drain.
        if (find(work).filter(CompactionWorkerTaskAuthority.Original::drained).isEmpty()) {
            return Optional.empty();
        }
        var receipt = recoverStageReceipt(work);
        requireAuthority.run();
        return receipt;
    }

    /** Admits one already planned group against the selected qualified Worker and execution owner. */
    public Status issue(SubmitTaskRequest request, WorkerInfo worker, ExecutionAnchor anchor) {
        var work = CompactionStageCodec.decode(request.taskRequest().getCompactionStage());
        requireRun(work, anchor);
        var original = find(work);
        if (original.isPresent()) {
            return original.orElseThrow().drained() ? Status.ORIGINAL_DRAIN_RETAINED : Status.ORIGINAL_REMAINS_OWNED;
        }
        var frozen = dispatcher.bindControlIdentity(dispatcher.bindWorkerIdentity(request, worker));
        if (!work.equals(CompactionStageCodec.decodeTask(frozen.taskRequest()))) {
            throw new IllegalArgumentException("Bound compaction request changed its exact planned group");
        }
        var seal = CanonicalTaskAdmissionSeals.create(frozen.taskRequest());
        var attempt = seal.getAttempt();
        var owner = attempt.getExecutionOwner();
        var eventId = work.attempt().attemptId();
        if (!attempt.getWorkerExecutionIdentity().equals(worker.workerExecutionIdentity().toProto())
                || !attempt.getTaskId().equals(CompactionWorkerTaskAuthority.taskId(eventId))
                || !owner.getOwnerId().equals(anchor.ownerId())
                || !owner.getOwnerIncarnation().equals(anchor.ownerIncarnation())
                || owner.getFencingToken() != anchor.fencingToken()
                || frozen.canonicalBytes().length > CompactionWorkerTaskAuthority.MAX_STAGE_REQUEST_BYTES) {
            throw new IllegalArgumentException("Bound compaction request changed its execution authority");
        }
        tracker.prepareTaskDispatch(frozen, worker);
        try {
            var event = tracker.issuanceFact(frozen, worker);
            if (!eventId.equals(event.context().eventId())) {
                throw new IllegalStateException("Compaction scheduled fact differs from the original group");
            }
            // The existing durable workflow transaction commits both the journal fact and its
            // exact canonical request before the first transport entry; never split those writes.
            if (!authority.enroll(event, frozen.canonicalBytes())) {
                tracker.unregisterUndispatchedTask(anchor.executionId(), attempt.getTaskId());
                return find(work).filter(CompactionWorkerTaskAuthority.Original::drained).isPresent()
                        ? Status.ORIGINAL_DRAIN_RETAINED : Status.ORIGINAL_REMAINS_OWNED;
            }
            var recorded = find(work).orElseThrow(
                    () -> new IllegalStateException("Compaction issuance is not durable"));
            if (!recorded.bound() || !recorded.issuance().filter(event::equals).isPresent()
                    || recorded.drained()) {
                throw new IllegalStateException("Atomic compaction enrollment lost its exact original authority");
            }
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure,
                    () -> tracker.unregisterUndispatchedTask(anchor.executionId(), attempt.getTaskId()));
            throw failure;
        }
        return sendOriginal(frozen, worker);
    }

    /** Reopens an interrupted same-grant handoff without selecting a new Worker or recreating its request. */
    private Status replayOriginal(CompactionStageCodec.Work work, ExecutionAnchor anchor,
            CompactionWorkerTaskAuthority.Original original) {
        var issued = original.issuance().orElseThrow();
        if (!sameOwner(issued, anchor)) return Status.ORIGINAL_REMAINS_OWNED;
        try {
            var attempt = work.attempt();
            var retainedRequest = authority.originalRequest(attempt.plan().run().runId(),
                    work.pageOrdinal(), attempt.group().ordinal(), attempt.attemptId());
            if (retainedRequest.isEmpty()) return Status.ORIGINAL_REMAINS_OWNED;
            var request = SubmitTaskRequest.from(TaskRequest.parseFrom(retainedRequest.orElseThrow().bytes()));
            var canonical = request.taskRequest();
            var seal = CanonicalTaskAdmissionSeals.create(canonical);
            var owner = seal.getAttempt().getExecutionOwner();
            if (!owner.getOwnerId().equals(anchor.ownerId())
                    || !owner.getOwnerIncarnation().equals(anchor.ownerIncarnation())
                    || owner.getFencingToken() != anchor.fencingToken()
                    || !issued.queryId().equals(seal.getAttempt().getQueryOrJobId())
                    || issued.stageId() != seal.getAttempt().getStageId()
                    || !work.equals(CompactionStageCodec.decodeTask(canonical))
                    || !java.util.Arrays.equals(seal.toByteArray(), issued.issuance().admissionSeal())
                    || !issued.taskId().equals(seal.getAttempt().getTaskId())) {
                throw new IllegalStateException("Stored original compaction request differs from its issuance");
            }
            if (canonical.getDeadlineEpochMs() <= System.currentTimeMillis()) {
                return Status.ORIGINAL_REMAINS_OWNED;
            }
            var current = dispatcher.originalWorker(issued);
            if (current.isEmpty()) return Status.ORIGINAL_REMAINS_OWNED;
            var worker = current.orElseThrow();
            if (!issued.workerId().equals(worker.workerId())
                    || !issued.issuance().workerHost().equals(worker.host())
                    || issued.issuance().workerHttpPort() != worker.httpPort()
                    || !seal.getAttempt().getWorkerExecutionIdentity()
                            .equals(worker.workerExecutionIdentity().toProto())) {
                throw new IllegalStateException("Original compaction Worker authority changed");
            }
            return sendOriginal(request, worker);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Original compaction request cannot be decoded", malformed);
        }
    }

    private Status sendOriginal(SubmitTaskRequest request, WorkerInfo worker) {
        if (!tracker.beginOriginalDispatch(request, worker)) return Status.ORIGINAL_REMAINS_OWNED;
        boolean acknowledged = false;
        try {
            // Worker admission deduplicates the exact canonical digest until its original deadline.
            // Transport entry remains owned even if the HTTP response was lost.
            var response = dispatcher.dispatchBound(request, worker);
            if (response == null || !request.taskRequest().getAttempt().getTaskId().equals(response.taskId())) {
                throw new IllegalStateException("Compaction Worker acknowledgement changed the original task");
            }
            acknowledged = true;
            return Status.DISPATCH_ACKNOWLEDGED;
        } catch (TaskDispatchException failure) {
            return switch (failure.getCategory()) {
                case NETWORK, RPC_TIMEOUT, WORKER_BUSY, CONTROL_FENCED -> Status.ORIGINAL_REMAINS_OWNED;
                case WORKER_FATAL -> throw failure;
            };
        } finally {
            tracker.finishOriginalDispatch(request, acknowledged);
        }
    }

    private static boolean sameOwner(TaskStateEvent issued, ExecutionAnchor anchor) {
        return issued.context().coordinatorId().equals(anchor.ownerId())
                && issued.issuance().ownerIncarnation().equals(anchor.ownerIncarnation())
                && issued.issuance().fencingToken() == anchor.fencingToken();
    }

    /**
     * Uses the original physical owner and current successor claim, never selects a second Worker.
     * The original group remains unsettled even if its exit receipt is durable.
     */
    public Status recover(CompactionStageCodec.Work work, ExecutionAnchor successor) {
        requireRun(work, successor);
        var original = find(work).orElseThrow(() -> new IllegalStateException("Compaction issuance is absent"));
        if (original.drained()) return Status.ORIGINAL_DRAIN_RETAINED;
        // An unbound issuance is an ambiguous interrupted handoff, not evidence for local staging.
        if (!original.bound()) return Status.ORIGINAL_REMAINS_OWNED;
        var issued = original.issuance().orElseThrow();
        if (issued.issuance().fencingToken() >= successor.fencingToken()) return Status.ORIGINAL_REMAINS_OWNED;
        var result = dispatcher.recoverTaskDrain(issued).join();
        if (!result.isSuccess()) return Status.ORIGINAL_REMAINS_OWNED;
        try {
            var seal = TaskAdmissionSealRequest.parseFrom(issued.issuance().admissionSeal());
            var body = result.executionDrainReceipt().toByteArray();
            CanonicalExecutionDrainReports.decode(body, seal.getAttempt());
            if (!recovered.retainTaskDrains(successor,
                    List.of(new RecoveredTaskDrainJournal.DrainReceipt(original.rowId(), body)))) {
                return Status.ORIGINAL_REMAINS_OWNED;
            }
            return find(work).filter(CompactionWorkerTaskAuthority.Original::drained).isPresent()
                    ? Status.ORIGINAL_DRAIN_RETAINED : Status.ORIGINAL_REMAINS_OWNED;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Original compaction admission seal cannot be decoded", malformed);
        }
    }

    /** Retains a validated original Worker stage report; callers must already own authenticated report delivery. */
    public void retainStageReport(TaskRequest request, String workerId, long sequence, long timestampMs,
            byte[] canonicalReport) {
        var work = CompactionStageCodec.decodeTask(request);
        var original = find(work).orElseThrow(() -> new IllegalStateException("Original compaction task is absent"));
        var issued = original.issuance().orElseThrow();
        if (!original.bound() || !issued.workerId().equals(workerId)
                || !java.util.Arrays.equals(issued.issuance().admissionSeal(),
                    CanonicalTaskAdmissionSeals.create(request).toByteArray())
                || sequence <= 0 || canonicalReport.length > CompactionWorkerTaskAuthority.MAX_STAGE_REQUEST_BYTES) {
            throw new IllegalArgumentException("Stage report differs from its original physical Worker issuance");
        }
        try {
            var receipt = CompactionStageCodec.requireStageReport(request, TaskReport.parseFrom(canonicalReport));
            var attempt = request.getAttempt();
            var owner = attempt.getExecutionOwner();
            var evidence = new TaskStateEvent.CompactionOutput(work.attempt().attemptId(),
                    receipt.outputInventorySha256(), receipt.receiptReference(), receipt.outputFiles(),
                    receipt.outputBytes(), canonicalReport);
            appendStage.accept(new TaskStateEvent(
                    TaskJournalEventContext.create(attempt, sequence, timestampMs),
                    attempt.getQueryOrJobId(), attempt.getTaskId(), workerId, "FINISHED", attempt.getStageId(),
                    sequence, null, new TaskStateEvent.ReportAuthority(owner.getOwnerIncarnation(),
                    owner.getFencingToken(), evidence)));
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed compaction stage report", malformed);
        }
    }

    /**
     * The dedicated COMPACT callback must establish the original physical exit in the durable
     * authority before acknowledging it. The shared drain observer still handles ordinary
     * cancellation receipts; replay of this same joined fact through it is idempotent.
     */
    public void retainDrainReport(TaskRequest request, String workerId, byte[] canonicalReport) {
        var work = CompactionStageCodec.decodeTask(request);
        var original = find(work).orElseThrow(() -> new IllegalStateException("Original compaction task is absent"));
        var issued = original.issuance().orElseThrow();
        if (!original.bound() || !issued.workerId().equals(workerId)
                || !java.util.Arrays.equals(issued.issuance().admissionSeal(),
                    CanonicalTaskAdmissionSeals.create(request).toByteArray())) {
            throw new IllegalArgumentException("Drain report differs from its original physical Worker issuance");
        }
        var attempt = request.getAttempt();
        var owner = attempt.getExecutionOwner();
        var drain = CanonicalExecutionDrainReports.decode(canonicalReport, attempt);
        var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(drain);
        retainDrain.retain(attempt.getQueryOrJobId(), attempt.getTaskId(),
                owner.getOwnerIncarnation(), owner.getFencingToken(),
                Sha256Digests.sha256Hex(attempt.toByteArray()), compact.toByteArray());
        if (find(work).filter(CompactionWorkerTaskAuthority.Original::drained).isEmpty()) {
            throw new IllegalStateException("Original compaction drain is not durable");
        }
    }

    /**
     * A fully settled original stage no longer needs a complete in-memory request. The tracker
     * preserves its exact bounded drain ACK identity for lost response replay. Never compact a
     * pending stage merely because its Worker has reported a physical exit.
     */
    public boolean hasCompletedStage(TaskRequest request) {
        var work = CompactionStageCodec.decodeTask(request);
        return find(work).filter(CompactionWorkerTaskAuthority.Original::drained).isPresent()
                && recoverStageReceipt(work).isPresent();
    }

    /** Recovers actual stage output independently of a physical drain or current Worker selection. */
    public Optional<CompactionStage.Receipt> recoverStageReceipt(CompactionStageCodec.Work work) {
        var attempt = work.attempt();
        return authority.stageEvidence(attempt.plan().run().runId(), work.pageOrdinal(),
                attempt.group().ordinal(), attempt.attemptId()).map(evidence -> decodeStageEvidence(work, evidence));
    }

    private static CompactionStage.Receipt decodeStageEvidence(CompactionStageCodec.Work work,
            CompactionWorkerTaskAuthority.StageEvidence evidence) {
        try {
            var request = TaskRequest.parseFrom(evidence.canonicalRequest());
            if (!work.equals(CompactionStageCodec.decodeTask(request))) {
                throw new IllegalStateException("Original compaction request differs from the recovered group");
            }
            return CompactionStageCodec.requireStageReport(request,
                    TaskReport.parseFrom(evidence.output().canonicalReport()));
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Stored compaction stage evidence is malformed", malformed);
        }
    }

    private java.util.Optional<CompactionWorkerTaskAuthority.Original> find(CompactionStageCodec.Work work) {
        var attempt = work.attempt();
        return authority.original(attempt.plan().run().runId(), work.pageOrdinal(),
                attempt.group().ordinal(), attempt.attemptId());
    }

    private static void requireRun(CompactionStageCodec.Work work, ExecutionAnchor anchor) {
        if (!work.attempt().plan().run().runId().toString().equals(anchor.executionId())) {
            throw new IllegalArgumentException("Compaction execution anchor differs from its maintenance run");
        }
    }
}
