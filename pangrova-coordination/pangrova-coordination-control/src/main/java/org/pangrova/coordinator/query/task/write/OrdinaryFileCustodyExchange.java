package org.pangrova.coordinator.query.task.write;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Issued;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Output;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Session;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryAcknowledgement;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceOfficialIndexAuthority;
import org.pangrova.protocol.catalog.LanceOfficialIndexCommandProof;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority;
import org.pangrova.protocol.catalog.LanceScalarIndexCommandProof;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.TaskRequest;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole;
import org.pangrova.protocol.http.OrdinaryPublicationCandidateSubmission;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import java.io.IOException;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.FilePutPermission;
import org.pangrova.protocol.http.FileStartedWithoutReceipt;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.http.OrdinaryPublicationProofRequest;
import org.pangrova.protocol.http.OriginalOrdinaryPublicationProof;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.storage.ObjectRevisionCodec;

import java.util.HexFormat;
import java.util.Objects;
import java.util.function.Function;

/**
 * Synchronous operation on the original issued task's slot. The transport must supply a deployment-authenticated
 * Worker and the Coordinator's retained original task; neither may be obtained from the request body.
 * No progress, terminal event, additional credential, retry or independent durable state.
 */
public final class OrdinaryFileCustodyExchange {
    private static final int SHA256_BYTES = 32;
    private static final HexFormat HEX = HexFormat.of();

    private final Function<String, SubmitTaskRequest> tasks;
    private final Function<TaskRequest, LanceOrdinaryFileAuthority.Original> originalFileForTask;
    private final Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities;
    private final Completion completion;
    private final Function<LanceOrdinaryAcknowledgement, ExactObjectRevision> acknowledgementRetention;
    private final RealtimeEventCustodyExchange eventExchange;
    private final RealtimeEventProof eventProof;
    private final RealtimeHistoryReadProof historyReadProof;
    private final RetainedBlobReadProof retainedBlobReadProof;
    private final GeneratedInputWitnessReadProof generatedInputWitnessReadProof;
    private final java.util.function.Consumer<LanceOfficialIndexCommandProof> jointOfficialIndexProof;

    @FunctionalInterface
    public interface Completion {
        void transfer(LanceOrdinaryFinalObjects.Session owner, LanceOrdinaryFinalObjects.Candidate candidate)
                throws IOException;
    }

    /** Resolve all metadata from the original coordinator owners, not from the wire. */
    public OrdinaryFileCustodyExchange(Function<String, SubmitTaskRequest> tasks, NativeWriteCommitTracker writes,
            Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities) {
        this(tasks, writes, authorities, (owner, candidate) -> {
            throw new IllegalStateException("Original ordinary final publication is not installed");
        });
    }

    /** The existing Coordinator installs its real final storage owner. */
    public OrdinaryFileCustodyExchange(Function<String, SubmitTaskRequest> tasks, NativeWriteCommitTracker writes,
            Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities, Completion completion) {
        this(tasks, writes, authorities, completion, null);
    }

    /** The original receipt-only owner remains available after the original write execution lease. */
    public OrdinaryFileCustodyExchange(Function<String, SubmitTaskRequest> tasks, NativeWriteCommitTracker writes,
            Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities, Completion completion,
            Function<LanceOrdinaryAcknowledgement, ExactObjectRevision> acknowledgementRetention) {
        this(tasks, writes, authorities, completion, acknowledgementRetention, null);
    }

    /** Installs the independently scoped realtime event staging role on the existing private transport. */
    public OrdinaryFileCustodyExchange(Function<String, SubmitTaskRequest> tasks, NativeWriteCommitTracker writes,
            Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities, Completion completion,
            Function<LanceOrdinaryAcknowledgement, ExactObjectRevision> acknowledgementRetention,
            RealtimeEventCustodyExchange eventExchange) {
        this(tasks, writes, authorities, completion, acknowledgementRetention, eventExchange, null);
    }

    /** The independently enrolled event proof shares only the existing registered transport. */
    public OrdinaryFileCustodyExchange(Function<String, SubmitTaskRequest> tasks, NativeWriteCommitTracker writes,
            Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities, Completion completion,
            Function<LanceOrdinaryAcknowledgement, ExactObjectRevision> acknowledgementRetention,
            RealtimeEventCustodyExchange eventExchange, RealtimeEventProof eventProof) {
        this(tasks, writes, authorities, completion, acknowledgementRetention, eventExchange, eventProof, null);
    }

    /** The original authenticated transport can independently confirm an already entered history read. */
    public OrdinaryFileCustodyExchange(Function<String, SubmitTaskRequest> tasks, NativeWriteCommitTracker writes,
            Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities, Completion completion,
            Function<LanceOrdinaryAcknowledgement, ExactObjectRevision> acknowledgementRetention,
            RealtimeEventCustodyExchange eventExchange, RealtimeEventProof eventProof,
            RealtimeHistoryReadProof historyReadProof) {
        this(tasks, writes, authorities, completion, acknowledgementRetention, eventExchange, eventProof,
                historyReadProof, null);
    }

    /** Install the independently enrolled Blob proof on the existing authenticated read-only path. */
    public OrdinaryFileCustodyExchange(Function<String, SubmitTaskRequest> tasks, NativeWriteCommitTracker writes,
            Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities, Completion completion,
            Function<LanceOrdinaryAcknowledgement, ExactObjectRevision> acknowledgementRetention,
            RealtimeEventCustodyExchange eventExchange, RealtimeEventProof eventProof,
            RealtimeHistoryReadProof historyReadProof, RetainedBlobReadProof retainedBlobReadProof) {
        this(tasks, writes, authorities, completion, acknowledgementRetention, eventExchange, eventProof,
                historyReadProof, retainedBlobReadProof, null);
    }

    /** Add the already enrolled joint role check to the original private receipt exchange. */
    public OrdinaryFileCustodyExchange(Function<String, SubmitTaskRequest> tasks, NativeWriteCommitTracker writes,
            Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities, Completion completion,
            Function<LanceOrdinaryAcknowledgement, ExactObjectRevision> acknowledgementRetention,
            RealtimeEventCustodyExchange eventExchange, RealtimeEventProof eventProof,
            RealtimeHistoryReadProof historyReadProof, RetainedBlobReadProof retainedBlobReadProof,
            java.util.function.Consumer<LanceOfficialIndexCommandProof> jointOfficialIndexProof) {
        this(tasks, writes, authorities, completion, acknowledgementRetention, eventExchange, eventProof,
                new IndependentReadProofs(historyReadProof, retainedBlobReadProof, null), jointOfficialIndexProof);
    }

    /** Separate independently enrolled generated input witness proof on the existing transport. */
    public OrdinaryFileCustodyExchange(Function<String, SubmitTaskRequest> tasks, NativeWriteCommitTracker writes,
            Function<SourceCatalogDeployment, LanceOrdinaryFileAuthority> authorities, Completion completion,
            Function<LanceOrdinaryAcknowledgement, ExactObjectRevision> acknowledgementRetention,
            RealtimeEventCustodyExchange eventExchange, RealtimeEventProof eventProof,
            IndependentReadProofs readProofs,
            java.util.function.Consumer<LanceOfficialIndexCommandProof> jointOfficialIndexProof) {
        this.generatedInputWitnessReadProof = readProofs.generatedInputWitness();
        this.jointOfficialIndexProof = jointOfficialIndexProof;
        this.eventProof = eventProof;
        this.historyReadProof = readProofs.history();
        this.retainedBlobReadProof = readProofs.retainedBlob();
        this.tasks = Objects.requireNonNull(tasks);
        this.originalFileForTask = Objects.requireNonNull(writes)::originalOrdinaryFile;
        this.authorities = Objects.requireNonNull(authorities);
        this.completion = Objects.requireNonNull(completion);
        this.acknowledgementRetention = acknowledgementRetention;
        this.eventExchange = eventExchange;
    }

    @FunctionalInterface
    public interface RealtimeHistoryReadProof {
        TaskFileCustodyReply require(WorkerExecutionIdentity peer, TaskFileCustodyRequest proof,
                org.pangrova.protocol.v2.TaskRequest retained);
    }

    @FunctionalInterface
    public interface RetainedBlobReadProof {
        TaskFileCustodyReply require(WorkerExecutionIdentity peer, TaskFileCustodyRequest proof,
                TaskRequest retained);
    }

    /** Explicit, independent read-only role ports; no role can stand in for another. */
    public record IndependentReadProofs(RealtimeHistoryReadProof history, RetainedBlobReadProof retainedBlob,
            GeneratedInputWitnessReadProof generatedInputWitness) {}

    @FunctionalInterface
    public interface GeneratedInputWitnessReadProof {
        TaskFileCustodyReply require(WorkerExecutionIdentity peer, TaskFileCustodyRequest proof,
                TaskRequest retained);
    }

    @FunctionalInterface
    public interface RealtimeEventProof {
        RuntimeCommand require(String workerId, WorkerExecutionIdentity peer, RuntimeCommand command)
                throws InvalidProtocolBufferException;
    }

    /** Only the independently qualified original event owner confirms the exact command. */
    public RuntimeCommand proveRealtimeEvent(String workerId, WorkerExecutionIdentity peer, RuntimeCommand command)
            throws InvalidProtocolBufferException {
        if (eventProof == null) throw new IllegalStateException("Original realtime event proof is not enrolled");
        return eventProof.require(workerId, peer, command);
    }

    /** The existing original source authority confirms, but never creates, this command. */
    public RuntimeCommand proveScalarIndex(LanceScalarIndexEvidence.Worker authenticated, RuntimeCommand command)
            throws InvalidProtocolBufferException {
        if (command.getCommandType() == org.pangrova.protocol.v2.RuntimeCommandType
                .RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS) {
            var schema = LanceScalarIndexCommandProof.schema(command, authenticated);
            if (!(authorities.apply(schema.source().deployment()) instanceof LanceScalarIndexAuthority original)) {
                throw new IllegalStateException("Original scalar schema authority is not installed");
            }
            original.requireIndexSchemaProof(schema);
            return command;
        }
        var proof = LanceScalarIndexCommandProof.from(command, authenticated);
        if (!(authorities.apply(proof.source().deployment()) instanceof LanceScalarIndexAuthority original)) {
            throw new IllegalStateException("Original scalar index authority is not installed");
        }
        original.requireIndexCommandProof(proof);
        return command;
    }

    /** The existing original source authority confirms, but never creates, this command. */
    public RuntimeCommand proveOfficialIndex(LanceOfficialIndexEvidence.Worker authenticated, RuntimeCommand command)
            throws InvalidProtocolBufferException {
        var proof = LanceOfficialIndexCommandProof.from(command, authenticated);
        if (!(authorities.apply(proof.source().deployment()) instanceof LanceOfficialIndexAuthority original)) {
            throw new IllegalStateException("Original official index authority is not installed");
        }
        original.requireIndexCommandProof(proof);
        if (proof.retainsIndex()) {
            if (jointOfficialIndexProof == null) {
                throw new IllegalStateException("No independently enrolled joint official index release");
            }
            jointOfficialIndexProof.accept(proof);
        }
        return command;
    }

    private TaskFileCustodyReply applyGeneratedInputWitness(
            WorkerExecutionIdentity authenticatedWorker, TaskFileCustodyRequest request) {
        org.pangrova.protocol.rest.task.GeneratedInputWitnessProofWire.require(request);
        if (generatedInputWitnessReadProof == null) {
            throw new IllegalStateException("Original generated witness read is not enrolled");
        }
        var original = tasks.apply(request.getTaskId());
        if (original == null || !authenticatedWorker.toProto().equals(
                original.taskRequest().getAttempt().getWorkerExecutionIdentity())
                || !request.getOriginalSealSha256().equals(
                        org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.taskSealSha256(
                                original.taskRequest()))) {
            throw new IllegalStateException("Original generated witness read has no matching entered task");
        }
        return generatedInputWitnessReadProof.require(authenticatedWorker, request, original.taskRequest());
    }

    /** Resolve the retained original task and transact its one existing slot for this authenticated Worker. */
    public TaskFileCustodyReply apply(WorkerExecutionIdentity authenticatedWorker, TaskFileCustodyRequest request) {
        Objects.requireNonNull(authenticatedWorker);
        if (request.getRole() == TaskFileCustodyRequest.Role.HISTORY_READ) {
            var original = tasks.apply(request.getTaskId());
            if (historyReadProof == null || original == null) {
                throw new IllegalStateException("Original retained history read is not enrolled");
            }
            return historyReadProof.require(authenticatedWorker, request, original.taskRequest());
        }
        if (request.getRole() == TaskFileCustodyRequest.Role.GENERATED_INPUT_WITNESS_READ) {
            return applyGeneratedInputWitness(authenticatedWorker, request);
        }
        if (request.getRole() == TaskFileCustodyRequest.Role.RETAINED_BLOB_RESULT) {
            org.pangrova.protocol.rest.task.RetainedBlobResultProofWire.require(request);
            if (retainedBlobReadProof == null) {
                throw new IllegalStateException("Original retained Blob read is not enrolled");
            }
            var original = tasks.apply(request.getTaskId());
            if (original == null) throw new IllegalStateException("No original retained Blob read task");
            return retainedBlobReadProof.require(authenticatedWorker, request, original.taskRequest());
        }
        if (request.getRole() == TaskFileCustodyRequest.Role.EVENT_FRAGMENT) {
            return Objects.requireNonNull(eventExchange, "Original event custody is not enrolled")
                    .apply(authenticatedWorker, request);
        }
        if (request.hasRealtimeEventFragment() || !request.getEventReservationId().isEmpty()
                || request.hasReserveEvent() || request.hasProveRetainedBlobResult()
                || request.hasProveGeneratedInputWitness()) {
            throw new IllegalArgumentException("Ordinary file custody cannot carry event staging metadata");
        }
        if (acknowledgementRetention != null
                && request.getOperationCase() == TaskFileCustodyRequest.OperationCase.ACKNOWLEDGE) {
            var observed = acknowledgementRetention.apply(LanceOrdinaryAcknowledgement.from(authenticatedWorker,
                    request));
            return TaskFileCustodyReply.newBuilder().setRequestSha256(
                    ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                    .setAcknowledged(ObjectRevisionCodec.encode(observed)).build();
        }
        var retained = tasks.apply(request.getTaskId());
        if (retained == null) throw new IllegalStateException("No retained original task");
        var original = originalFileForTask.apply(retained.taskRequest());
        var issued = Issued.require(original);
        if (!issued.workerDomain().equals(authenticatedWorker.admissionDomainId())
                || !issued.workerIncarnation().equals(authenticatedWorker.incarnationId())
                || !issued.taskId().equals(request.getTaskId())
                || !bytes(issued.fingerprint()).equals(request.getOriginalSealSha256())
                || !request.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Receipt does not match the original task and Worker");
        }
        var role = switch (request.getRole()) {
            case DATA -> LanceOrdinaryFileRole.DATA;
            case TRANSACTION -> LanceOrdinaryFileRole.TRANSACTION;
            case EMPTY_TRANSACTION -> LanceOrdinaryFileRole.EMPTY_TRANSACTION;
            default -> throw new IllegalArgumentException("Missing original file role");
        };
        var output = new Output(
                role, request.getDataOrdinal(), request.getFileBytes(), digest(request.getFileSha256()));
        if (output.bytes() > issued.maximumBytes(role)) {
            throw new IllegalArgumentException("File exceeds the original grant");
        }
        var session = authorities.apply(issued.deployment()).openOrdinaryFile(original);
        var reply = TaskFileCustodyReply.newBuilder().setRequestSha256(
                ProtocolChecksums.sha256(request.toByteArray()).getDigest());
        switch (request.getOperationCase()) {
            case START -> {
                if (!request.getStart().getUnknownFields().asMap().isEmpty()) {
                    throw new IllegalArgumentException("Unknown file start facts");
                }
                start(session, output, reply);
            }
            case ACKNOWLEDGE -> {
                var revision = ObjectRevisionCodec.decode(request.getAcknowledge());
                var slot = session.retained(output).slot();
                session.acknowledge(slot, revision);
                reply.setAcknowledged(ObjectRevisionCodec.encode(session.acknowledged(slot)));
            }
            case CONFIRM -> {
                var read = request.getConfirm();
                if (!read.getUnknownFields().asMap().isEmpty()) {
                    throw new IllegalArgumentException("Unknown independent readback facts");
                }
                var revision = ObjectRevisionCodec.decode(read.getRevision());
                var slot = session.retained(output).slot();
                var verified = session.confirm(slot, revision, digest(read.getReadSha256()));
                reply.setVerified(ObjectRevisionCodec.encode(verified.revision()));
            }
            default -> throw new IllegalArgumentException("Missing original file operation");
        }
        return reply.build();
    }

    /** Only the existing registered Worker transport may reopen its exact original publication issue. */
    public OriginalOrdinaryPublicationProof reopenPublication(WorkerExecutionIdentity authenticatedWorker,
            OrdinaryPublicationProofRequest request) {
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasOriginal()
                || request.getSerializedSize() > OrdinaryPublicationWire.MAX_REQUEST_BYTES + 1024) {
            throw new IllegalArgumentException("Malformed original publication callback");
        }
        var original = request.getOriginal();
        var confirmed = authorities.apply(deployment(original))
                .reopenOrdinaryPreparation(original, authenticatedWorker);
        return OrdinaryPublicationWire.encodeProof(confirmed);
    }

    /** Retain only the actual joined candidate in its original publication owner. */
    public PrepareDistributedWriteResult completePublication(WorkerExecutionIdentity authenticatedWorker,
            OrdinaryPublicationCandidateSubmission request) throws IOException {
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasOriginal() || !request.hasCandidate()
                || request.getSerializedSize() > OrdinaryPublicationWire.MAX_SUBMISSION_BYTES) {
            throw new IllegalArgumentException("Malformed original ordinary candidate submission");
        }
        var original = request.getOriginal();
        var candidate = LanceOrdinaryFinalObjects.Candidate.from(request.getCandidate());
        var authority = authorities.apply(deployment(original));
        var owner = authority.openOrdinaryFinalObjects(original, authenticatedWorker, request.getCandidate());
        completion.transfer(owner, candidate);
        owner.seal();
        return PrepareDistributedWriteResult.newBuilder()
                .setOutcome(org.pangrova.protocol.v2.WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_PREPARED)
                .setCommitFingerprint(original.getCommitFingerprint()).setInvocationId(original.getInvocationId())
                .setSdkJoined(true).build();
    }

    private static SourceCatalogDeployment deployment(PrepareDistributedWriteRequest original) {
        if (!original.hasOutputBinding() || !original.getOutputBinding().hasLance()
                || !original.getOutputBinding().getLance().hasCatalog()) {
            throw new IllegalArgumentException("Original publication callback lacks its exact Catalog descriptor");
        }
        var catalog = original.getOutputBinding().getLance().getCatalog();
        return new SourceCatalogDeployment(catalog.getCatalogName(), catalog.getCatalogIncarnationId(),
                catalog.getCatalogRevision());
    }

    private static void start(Session session, Output output, TaskFileCustodyReply.Builder reply) {
        var stored = session.reserve(output);
        switch (stored.state()) {
            case RESERVED -> {
                var slot = stored.slot();
                session.start(slot);
                reply.setPutOnce(FilePutPermission.newBuilder()
                        .setScopeSha256(bytes(slot.target().scopeSha256())).setObjectKey(slot.target().objectKey()));
            }
            case STARTED -> reply.setUncertain(FileStartedWithoutReceipt.getDefaultInstance());
            case ACKNOWLEDGED -> reply.setAcknowledged(ObjectRevisionCodec.encode(stored.revision().orElseThrow()));
            case VERIFIED -> reply.setVerified(ObjectRevisionCodec.encode(stored.revision().orElseThrow()));
            default -> throw new IllegalStateException("Unsupported original file custody state");
        }
    }

    private static String digest(ByteString value) {
        if (value.size() != SHA256_BYTES) throw new IllegalArgumentException("Expected SHA-256");
        return HEX.formatHex(value.toByteArray());
    }

    private static ByteString bytes(String hex) {
        return ByteString.copyFrom(HEX.parseHex(hex));
    }
}
