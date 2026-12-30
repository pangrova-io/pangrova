package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.metastore.client.task.ExternalWriteReservation;
import org.pangrova.metastore.client.task.TaskWindowChecks;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ReadTaskWindowRequest;
import org.pangrova.protocol.meta.v1.ReadTaskWindowResponse;
import org.pangrova.protocol.meta.v1.ResolveTaskWindowRequest;
import org.pangrova.protocol.meta.v1.ResolveTaskWindowResponse;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowMutationResponse;
import org.pangrova.protocol.meta.v1.TaskWindowObservation;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.meta.v1.TaskWindowReplaceAction;
import org.pangrova.protocol.meta.v1.TaskWindowServiceGrpc;
import org.pangrova.protocol.meta.v1.TaskWindowUnavailable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** One selected execution owner. Only an undispatched external write can be superseded here. */
@Internal
public final class TaskWindowRecovery {
    private static final int MAX_REPLY = 64 * 1024;
    private static final int MAX_REQUEST = 16 * 1024;
    private static final int MAX_RESOLVE = MAX_REQUEST + 4 * 1024;
    private static final Duration CAP = Duration.ofSeconds(5);
    private static final MethodDescriptor<ReadTaskWindowRequest, ReadTaskWindowResponse> READ =
            MetaWireCodec.boundedResponse(TaskWindowServiceGrpc.getReadTaskWindowMethod(),
                    ReadTaskWindowResponse.parser(), MAX_REPLY);
    private static final MethodDescriptor<TaskWindowMutationRequest, TaskWindowMutationResponse> MUTATE =
            MetaWireCodec.boundedResponse(TaskWindowServiceGrpc.getMutateTaskWindowMethod(),
                    TaskWindowMutationResponse.parser(), MAX_REPLY);
    private static final MethodDescriptor<ResolveTaskWindowRequest, ResolveTaskWindowResponse> RESOLVE =
            MetaWireCodec.boundedResponse(TaskWindowServiceGrpc.getResolveTaskWindowMethod(),
                    ResolveTaskWindowResponse.parser(), MAX_REPLY);
    private final ExecutionOwnerClient authority;
    private final Channel channel;
    private final ReadRoute route;
    private final CoordinatorProcessFence owner;

    TaskWindowRecovery(ExecutionOwnerClient authority, Channel channel, ReadRoute route,
            CoordinatorProcessFence owner) {
        this.authority = authority;
        this.channel = channel;
        this.route = route;
        this.owner = owner;
    }

    public sealed interface Selection permits Replacement, Absent, Changed, Unavailable {}

    public record Absent() implements Selection {}

    public record Changed() implements Selection {}

    public record Unavailable(TaskWindowUnavailable.Reason reason) implements Selection {}

    /** Prepare one initial window mutation. Replacement always requires a fresh reservation read. */
    public Operation begin(TaskWindowMutationRequest draft) {
        var copy = unsigned(draft);
        require(copy.hasOpen() || copy.hasReserve() && copy.getReserve().getSink()
                == org.pangrova.protocol.meta.v1.TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES,
                "Expected an Open or external write Reserve");
        return operation(copy);
    }

    /** One sealed, single-output query. Never derive a read reservation from a write draft. */
    public ReadTaskWindow readOutput(ReadTaskWindow.Source source,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal,
            org.pangrova.common.file.ExactObjectRevision revision, String verifiedSha256, Instant expiry) {
        return new ReadTaskWindow(source, route, owner, seal, source.rosterBody(seal), revision,
                verifiedSha256, expiry, this::operation);
    }

    /** All members share one exact source object and the same single Open operation. */
    public ReadTaskWindow paimonMember(org.pangrova.protocol.catalog.PaimonInsertRoster roster, int ordinal,
            org.pangrova.common.file.ExactObjectRevision revision, String digest, Instant expiry) {
        var member = roster.member(ordinal);
        return new ReadTaskWindow(ReadTaskWindow.Source.paimonInsert(), route, owner, member.seal(), roster.manifest(),
                revision, digest, expiry, this::operation, roster, ordinal);
    }

    /** Applied-state barrier: no sibling may enter its transport while any original slot is absent or changed. */
    public void requirePaimonReserved(org.pangrova.protocol.catalog.PaimonInsertRoster roster, Instant deadline) {
        var first = roster.member(0).seal().getAttempt();
        var request = ReadTaskWindowRequest.newBuilder().setRoute(route).setExecutionId(first.getQueryOrJobId())
                .setWindowId(org.pangrova.protocol.catalog.PaimonInsertRoster.WINDOW).setWindowAttemptNumber(1)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var work = MetaCallDeadline.start(deadline, CAP);
        var reply = MetaClient.unary(channel, READ, request, MAX_REQUEST, work);
        require(reply.hasObservation(), "Missing complete Paimon writer window");
        var view = reply.getObservation();
        authority.requireApplied(view.getApplied());
        var observed = ExecutionOwnerClient.requireObserved(view.getObservedAt(), request.getAbsoluteDeadline());
        var fence = view.getOwnerFence();
        int n = roster.count();
        require(view.getRoute().equals(route) && view.getWindowId().equals(request.getWindowId())
                && view.getWindowAttemptNumber() == 1 && view.getExecutionId().equals(first.getQueryOrJobId())
                && fence.getExecutionId().equals(first.getQueryOrJobId())
                && fence.getOwnerId().equals(first.getExecutionOwner().getOwnerId())
                && fence.getOwnerIncarnation().equals(first.getExecutionOwner().getOwnerIncarnation())
                && fence.getFencingToken() == first.getExecutionOwner().getFencingToken()
                && view.getPlanRosterSha256().equals(roster.digest()) && view.getParticipantSetSha256().equals(roster.participants())
                && view.getExpectedSlots() == n && view.getSlotCount() == n && view.getSlotsReserved() == n
                && view.getReservedCredits() == n && view.getCreditsUsed() == n && !view.getReleased()
                && view.getSlotsCount() == n && observed.isBefore(MetaWireCodec.decodeInstant(view.getExpiresAt())),
                "Incomplete or foreign Paimon writer window");
        var seen = new java.util.HashSet<Integer>();
        for (var slot : view.getSlotsList()) {
            int i = slot.getSlotIndex();
            require(slot.hasSlotIndex() && i >= 0 && i < n && seen.add(i), "Invalid Paimon writer slot");
            var attempt = roster.member(i).seal().getAttempt();
            require(slot.getTaskId().equals(attempt.getTaskId()) && slot.getAttemptNumber() == 1
                    && slot.getAttemptId().equals(WorkerRegistryIntentCodec.sha256(attempt.toByteString()).substring(0,16))
                    && slot.getSink() == org.pangrova.protocol.meta.v1.TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES
                    && slot.getState() == org.pangrova.protocol.meta.v1.TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_RESERVED
                    && !slot.getCreditReleased(), "Paimon writer is no longer its original reservation");
        }
        work.requireLive();
    }

    /** Bind one exact admitted stage and the original producer time to the table group before dispatch. */
    public ReadTaskWindow compaction(CompactionWindow group, TaskRequest task, long scheduledAt,
            ExactObjectRevision revision, String verifiedSha256) {
        var request = MetaWireCodec.snapshot(task, TaskRequest.parser());
        var key = CompactionStageRequest.admitted(request).locator();
        require(group.equals(new CompactionWindow(key.tableId(), key.run(), key.epoch(), key.page(), key.group()))
                && scheduledAt > 0 && scheduledAt < request.getDeadlineEpochMs()
                && request.getSerializedSize() <= CompactionWindow.MAX_ROSTER_BYTES - Long.BYTES,
                "Foreign or oversized original compaction request");
        var roster = ByteString.copyFrom(ByteBuffer.allocate(Long.BYTES).putLong(scheduledAt).flip())
                .concat(request.toByteString());
        return new ReadTaskWindow(ReadTaskWindow.Source.compaction(group), route, owner,
                CanonicalTaskAdmissionSeals.create(request), roster, revision, verifiedSha256,
                Instant.ofEpochMilli(request.getDeadlineEpochMs()), this::operation);
    }

    /** Physical exit is a cancellation of the planner's one credit, never a staged write or a plan result. */
    public Operation releaseLancePlanner(CompactionWindow group,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal, byte[] drain,
            ByteString operationId, Instant deadline) {
        var attempt = seal.getAttempt();
        require(group.planning() && group.runId().toString().equals(attempt.getQueryOrJobId())
                && ("lance-recorded-planning-" + group.runId()).equals(attempt.getTaskId()), "Foreign planner exit");
        var draft = TaskWindowMutationRequest.newBuilder().setRoute(route).setOwner(owner)
                .setExecutionId(group.runId().toString()).setWindowId(group.id()).setWindowAttemptNumber(1)
                .setOperationId(operationId).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        return cancel(CompactionSettlement.finish(draft, seal, attempt.getExecutionOwner().getFencingToken(),
                drain.clone(), null));
    }

    /** A takeover can settle the original physical attempt, but cannot change its identity or issue work. */
    public Operation settleCompaction(TaskRequest task, long token, byte[] drain, CompactionWindow.Output output,
            ByteString operationId, Instant deadline) {
        var request = MetaWireCodec.snapshot(task, TaskRequest.parser());
        var key = CompactionStageRequest.admitted(request).locator();
        var group = new CompactionWindow(key.tableId(), key.run(), key.epoch(), key.page(), key.group());
        var draft = TaskWindowMutationRequest.newBuilder().setRoute(route).setOwner(owner)
                .setExecutionId(group.runId().toString()).setWindowId(group.id()).setWindowAttemptNumber(1)
                .setOperationId(operationId).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        var mutation = CompactionSettlement.finish(draft, request, token, drain.clone(), output);
        return mutation.hasCancel() ? cancel(mutation) : complete(mutation, request.getAttempt().getTaskId());
    }

    /** Record the exact reserved attempt before sending any task bytes to its bound Worker. */
    public Operation dispatch(TaskWindowMutationRequest draft) {
        var copy = unsigned(draft);
        require(copy.hasDispatch(), "Expected a Dispatch");
        return operation(copy);
    }

    /** Bind a supplied completion report to its original dispatched task before submission. */
    public Operation complete(TaskWindowMutationRequest draft, String taskId) {
        var copy = unsigned(draft);
        require(copy.hasComplete(), "Expected a Complete");
        var operation = operation(copy);
        TaskWindowCompletion.requireReport(copy, taskId);
        return operation;
    }

    /** Prepare cancellation with the caller's original attempt and any independently obtained drain proof. */
    public Operation cancel(TaskWindowMutationRequest draft) {
        var copy = unsigned(draft);
        require(copy.hasCancel(), "Expected a Cancel");
        return operation(copy);
    }

    /** Withdraw an unissued window using its original Open receipt's applied revision. */
    public Operation closeEmpty(TaskWindowMutationRequest draft) {
        var copy = unsigned(draft);
        require(copy.hasCloseEmpty(), "Expected a CloseEmpty");
        return operation(copy);
    }

    private static TaskWindowMutationRequest unsigned(TaskWindowMutationRequest draft) {
        requireSize(draft);
        var copy = MetaWireCodec.snapshot(draft, TaskWindowMutationRequest.parser());
        require(copy.getIntentSha256().isEmpty(), "Expected an unsigned task window operation");
        return copy;
    }

    private Operation operation(TaskWindowMutationRequest copy) {
        var workflow = MetaCallDeadline.start(MetaWireCodec.decodeInstant(copy.getAbsoluteDeadline()), CAP);
        var original = copy.toBuilder().setIntentSha256(digest(copy)).build();
        requireSize(original);
        return new Operation(original, workflow, 0);
    }

    /**
     * Reject an initial issuance if its original window could already have been opened.
     * Even a released window consumes its identity. Absence is never a dispatch grant.
     */
    public void requireUnopened(String executionId, ByteString windowId, int attempt, Instant deadline) {
        var workflow = MetaCallDeadline.start(deadline, CAP);
        AnchorIdentity.requireOrdinaryExecution(executionId);
        windowId = MetaWireCodec.snapshot(windowId);
        WorkerRegistryIntentCodec.requireOpaque(windowId);
        require(attempt > 0, "Missing original window attempt");
        ExecutionOwnerIntentCodec.requireMicros(deadline);
        var input = ReadTaskWindowRequest.newBuilder().setRoute(route).setExecutionId(executionId)
                .setWindowId(windowId).setWindowAttemptNumber(attempt)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var response = MetaClient.unary(channel, READ, input, MAX_REQUEST, workflow);
        workflow.requireLive();
        switch (response.getResultCase()) {
            case ABSENT -> { }
            case OBSERVATION -> throw new IllegalStateException("Task window already issued");
            case UNAVAILABLE -> throw new IllegalStateException(
                    "Cannot establish task window absence: " + reason(response.getUnavailable()));
            default -> throw new IllegalStateException("Missing task window selection");
        }
    }

    /** Select the sole live external-write group for a Worker control request. */
    public CompactionWindow.Dispatch dispatched(CompactionWindow group, String task, Instant deadline) {
        return compaction(group, task, deadline, true).orElseThrow(
                () -> new IllegalStateException("Missing original compaction window")).dispatch();
    }

    /** Only authoritative absence can allow an initial attempt. Recovery never grants a send. */
    public Optional<CompactionWindow.History> compaction(CompactionWindow group, String task, Instant deadline) {
        return compaction(group, task, deadline, false);
    }

    private Optional<CompactionWindow.History> compaction(CompactionWindow group, String task, Instant deadline,
            boolean live) {
        var workflow = MetaCallDeadline.start(deadline, CAP);
        ExecutionOwnerIntentCodec.requireMicros(deadline);
        var selection = TaskWindowMutationRequest.newBuilder().setRoute(route).setOwner(owner)
                .setExecutionId(group.runId().toString()).setWindowId(group.id()).setWindowAttemptNumber(1).build();
        var read = ReadTaskWindowRequest.newBuilder().setRoute(route).setExecutionId(selection.getExecutionId())
                .setWindowId(group.id()).setWindowAttemptNumber(1)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var response = MetaClient.unary(channel, READ, read, MAX_REQUEST, workflow);
        if (response.hasUnavailable()) {
            throw new IllegalStateException("Compaction selection unavailable: " + reason(response.getUnavailable()));
        }
        if (response.hasAbsent()) {
            workflow.requireLive();
            return Optional.empty();
        }
        try {
            require(response.hasObservation(), "Missing compaction selection");
            var view = response.getObservation();
            authority.requireApplied(view.getApplied());
            var observed = ExecutionOwnerClient.requireObserved(view.getObservedAt(), read.getAbsoluteDeadline());
            var history = CompactionWindow.select(selection, view, task, observed, live);
            if (live) workflow.limit(history.dispatch().expiry());
            workflow.requireLive();
            return Optional.of(history);
        } catch (IOException | IllegalArgumentException | DateTimeException malformed) {
            throw invalidResponse(malformed);
        }
    }

    /** One fresh read. An absent, unavailable, expired or changed slot produces no submission handle. */
    public Selection prepare(ExternalWriteReservation expected, ByteString operationId, ByteString nextAttemptId,
            long credits, Instant deadline) {
        var workflow = MetaCallDeadline.start(deadline, CAP);
        operationId = MetaWireCodec.snapshot(operationId);
        nextAttemptId = MetaWireCodec.snapshot(nextAttemptId);
        var fence = TaskWindowOwnerFence.newBuilder().setExecutionId(expected.executionId())
                .setOwnerId(owner.getIdentity().getCoordinatorId())
                .setOwnerIncarnation(owner.getIdentity().getIncarnation())
                .setFencingToken(expected.fencingToken());
        var action = TaskWindowReplaceAction.newBuilder().setOwnerFence(fence).setSlotIndex(expected.slotIndex())
                .setSupersededAttemptNumber(expected.attemptNumber()).setSupersededAttemptId(expected.attemptId())
                .setNewAttemptNumber(expected.attemptNumber() + 1)
                .setNewAttemptId(nextAttemptId).setCreditCost(credits);
        var draft = TaskWindowMutationRequest.newBuilder().setOperationId(operationId).setOwner(owner).setRoute(route)
                .setExecutionId(expected.executionId()).setWindowId(expected.windowId())
                .setWindowAttemptNumber(expected.windowAttemptNumber()).setReplace(action)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var original = draft.toBuilder().setIntentSha256(digest(draft)).build();
        var read = ReadTaskWindowRequest.newBuilder().setRoute(route).setExecutionId(original.getExecutionId())
                .setWindowId(original.getWindowId()).setWindowAttemptNumber(original.getWindowAttemptNumber())
                .setAbsoluteDeadline(original.getAbsoluteDeadline()).build();
        var response = MetaClient.unary(channel, READ, read, MAX_REQUEST, workflow);
        try {
            Selection result = switch (response.getResultCase()) {
                case ABSENT -> new Absent();
                case UNAVAILABLE -> new Unavailable(reason(response.getUnavailable()));
                case OBSERVATION -> select(expected, original, response.getObservation(), workflow);
                default -> throw new IllegalArgumentException("Missing task window selection");
            };
            workflow.requireLive();
            return result;
        } catch (IOException | IllegalArgumentException | DateTimeException malformed) {
            throw invalidResponse(malformed);
        }
    }

    public final class Replacement extends Operation implements Selection {
        private Replacement(TaskWindowMutationRequest original, MetaCallDeadline workflow, long observedRevision) {
            super(original, workflow, observedRevision);
        }
    }

    /** Keep original() for explicit recovery before sending. A transport loss consumes the only submission. */
    public sealed class Operation permits Replacement {
        private final TaskWindowMutationRequest original;
        private final MetaCallDeadline workflow;
        private final long observedRevision;
        private final AtomicBoolean entered = new AtomicBoolean();

        private Operation(TaskWindowMutationRequest original, MetaCallDeadline workflow, long observedRevision) {
            this.original = original;
            this.workflow = workflow;
            this.observedRevision = observedRevision;
        }

        public TaskWindowMutationRequest original() { return original.toBuilder().build(); }

        /** A receipt proves only the requested transition. Dispatch needs its own live authorization. */
        public TaskWindowMutationResponse submit() {
            if (!entered.compareAndSet(false, true)) {
                throw new IllegalStateException("Task window operation already entered");
            }
            var reply = MetaClient.unary(channel, MUTATE, original, MAX_REQUEST, workflow);
            try {
                switch (reply.getResultCase()) {
                    case RECEIPT -> {
                        TaskWindowChecks.requireReceipt(original, reply.getReceipt());
                        require(Long.compareUnsigned(reply.getReceipt().getAppliedRevision(), observedRevision) > 0,
                                "Invalid task window receipt revision");
                    }
                    case UNAVAILABLE -> reason(reply.getUnavailable());
                    default -> throw new IllegalArgumentException("Missing task window outcome");
                }
                workflow.requireLive();
                return reply;
            } catch (IllegalArgumentException malformed) {
                throw invalidResponse(malformed);
            }
        }
    }

    /** One status read for the exact saved intent. Missing never authorizes a resend or resource release. */
    public ResolveTaskWindowResponse resolve(TaskWindowMutationRequest original, Instant statusDeadline) {
        var workflow = MetaCallDeadline.start(statusDeadline, CAP);
        ExecutionOwnerIntentCodec.requireMicros(statusDeadline);
        requireSize(original);
        original = MetaWireCodec.snapshot(original, TaskWindowMutationRequest.parser());
        require(CoordinatorMembershipIntentCodec.digestEquals(original.getIntentSha256(), digest(original)),
                "Changed original task window operation");
        var request = ResolveTaskWindowRequest.newBuilder().setOriginal(original)
                .setStatusDeadline(MetaWireCodec.encodeInstant(statusDeadline)).build();
        var response = MetaClient.unary(channel, RESOLVE, request, MAX_RESOLVE, workflow);
        try {
            switch (response.getResultCase()) {
                case RECEIPT -> TaskWindowChecks.requireReceipt(original, response.getReceipt());
                case UNAVAILABLE -> reason(response.getUnavailable());
                case MISSING -> {
                    var missing = response.getMissing();
                    require(missing.getOperationId().equals(original.getOperationId())
                            && missing.getIntentSha256().equals(original.getIntentSha256()), "Foreign missing proof");
                    authority.requireApplied(missing.getApplied());
                    ExecutionOwnerClient.requireObserved(missing.getObservedAt(), request.getStatusDeadline());
                }
                default -> throw new IllegalArgumentException("Missing task window resolution");
            }
            workflow.requireLive();
            return response;
        } catch (IllegalArgumentException | DateTimeException malformed) {
            throw invalidResponse(malformed);
        }
    }

    private Selection select(ExternalWriteReservation expected, TaskWindowMutationRequest original,
            TaskWindowObservation current, MetaCallDeadline workflow) throws IOException {
        authority.requireApplied(current.getApplied());
        Instant observed = ExecutionOwnerClient.requireObserved(
                current.getObservedAt(), original.getAbsoluteDeadline());
        var roster = ImmutableRootRefCodec.decodeObject(current.getCanonicalRosterManifestRef().toByteArray(),
                16L * 1024 * 1024);
        Instant expiry = MetaWireCodec.decodeInstant(current.getExpiresAt());
        ExecutionOwnerIntentCodec.requireMicros(expiry);
        if (!TaskWindowChecks.matches(expected, original, current, roster) || !observed.isBefore(expiry)) {
            return new Changed();
        }
        workflow.limit(expiry);
        return new Replacement(original, workflow, current.getApplied().getIndex());
    }

    private static TaskWindowUnavailable.Reason reason(TaskWindowUnavailable unavailable) {
        return MetaReasonChecks.taskWindowUnavailable(unavailable, "Unknown task window rejection");
    }

    private ByteString digest(TaskWindowMutationRequest input) {
        requireSize(input);
        return TaskWindowIntentCodec.digest(input, route, owner);
    }

    private static void requireSize(TaskWindowMutationRequest input) {
        int size = input.getSerializedSize();
        require(size >= 0 && size <= MAX_REQUEST, "Task window exceeds method bound");
    }

    private static RuntimeException invalidResponse(Exception cause) {
        return Status.DATA_LOSS.withDescription("Invalid task window recovery response").withCause(cause)
                .asRuntimeException();
    }
}
