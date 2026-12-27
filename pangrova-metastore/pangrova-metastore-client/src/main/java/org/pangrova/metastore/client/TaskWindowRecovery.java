package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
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

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.requireOpaque;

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

    /** Keep original() for explicit recovery before sending. A transport loss consumes the only submission. */
    public final class Replacement implements Selection {
        private final TaskWindowMutationRequest original;
        private final MetaCallDeadline workflow;
        private final long observedRevision;
        private final AtomicBoolean entered = new AtomicBoolean();

        private Replacement(TaskWindowMutationRequest original, MetaCallDeadline workflow, long observedRevision) {
            this.original = original;
            this.workflow = workflow;
            this.observedRevision = observedRevision;
        }

        public TaskWindowMutationRequest original() { return original.toBuilder().build(); }

        /** An exact committed receipt proves supersession only. Dispatch needs its own live authorization. */
        public TaskWindowMutationResponse submit() {
            if (!entered.compareAndSet(false, true)) throw new IllegalStateException("Replacement already entered");
            var reply = MetaClient.unary(channel, MUTATE, original, MAX_REQUEST, workflow);
            try {
                switch (reply.getResultCase()) {
                    case RECEIPT -> {
                        TaskWindowChecks.requireReceipt(original, reply.getReceipt());
                        require(Long.compareUnsigned(reply.getReceipt().getAppliedRevision(), observedRevision) > 0,
                                "Replacement did not follow the selected reservation");
                    }
                    case UNAVAILABLE -> reason(reply.getUnavailable());
                    default -> throw new IllegalArgumentException("Missing replacement outcome");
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
        require(CoordinatorMembershipIntentCodec.digestEquals(original.getIntentSha256(), digest(original)),
                "Changed original task window replacement");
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

    /** TaskWindowIntent::append, action tag 6. The route is checked separately from the stable intent. */
    private ByteString digest(TaskWindowMutationRequest input) {
        require(input.getSerializedSize() <= MAX_REQUEST && input.getRoute().equals(route)
                && input.getOwner().equals(owner) && input.getWindowAttemptNumber() != 0 && input.hasReplace(),
                "Foreign execution-window replacement");
        MetaWireCodec.requireKnown(input);
        requireOpaque(input.getOperationId());
        requireOpaque(input.getWindowId());
        AnchorIdentity.requireOrdinaryExecution(input.getExecutionId());
        var deadline = MetaWireCodec.decodeInstant(input.getAbsoluteDeadline());
        ExecutionOwnerIntentCodec.requireMicros(deadline);
        var action = input.getReplace();
        var fence = action.getOwnerFence();
        require(fence.getExecutionId().equals(input.getExecutionId())
                && fence.getOwnerId().equals(owner.getIdentity().getCoordinatorId())
                && fence.getOwnerIncarnation().equals(owner.getIdentity().getIncarnation())
                && fence.getFencingToken() > 0 && action.hasSlotIndex() && action.getSlotIndex() >= 0
                && action.getSlotIndex() < 64 && action.getSupersededAttemptNumber() > 0
                && action.getSupersededAttemptNumber() < 4
                && action.getNewAttemptNumber() == action.getSupersededAttemptNumber() + 1
                && action.getCreditCost() > 0 && action.getCreditCost() <= TaskWindowChecks.MAX_CREDITS
                && TaskWindowChecks.validAttemptId(action.getSupersededAttemptId())
                && TaskWindowChecks.validAttemptId(action.getNewAttemptId())
                && !action.getNewAttemptId().equals(action.getSupersededAttemptId()), "Invalid replacement identity");
        var body = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(body)) {
            out.writeBytes("PANGROVA-META-TASK-WINDOW-INTENT-V1\0");
            frame(out, input.getOperationId());
            frame(out, input.getExecutionIdBytes());
            frame(out, input.getWindowId());
            out.writeInt(input.getWindowAttemptNumber());
            CoordinatorMembershipIntentCodec.fence(out, owner);
            out.writeLong(deadline.getEpochSecond());
            out.writeInt(deadline.getNano());
            out.writeByte(6);
            frame(out, fence.getExecutionIdBytes());
            frame(out, fence.getOwnerIdBytes());
            frame(out, fence.getOwnerIncarnationBytes());
            out.writeLong(fence.getFencingToken());
            out.writeInt(action.getSlotIndex());
            out.writeInt(action.getSupersededAttemptNumber());
            action.getSupersededAttemptId().writeTo(out);
            out.writeInt(action.getNewAttemptNumber());
            action.getNewAttemptId().writeTo(out);
            out.writeLong(action.getCreditCost());
            return WorkerRegistryIntentCodec.sha256(ByteString.copyFrom(body.toByteArray()));
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static void frame(DataOutputStream out, ByteString value) throws IOException {
        out.writeShort(value.size());
        value.writeTo(out);
    }

    private static RuntimeException invalidResponse(Exception cause) {
        return Status.DATA_LOSS.withDescription("Invalid task window recovery response").withCause(cause)
                .asRuntimeException();
    }
}
