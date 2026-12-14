package org.pangrova.worker.task.report;

import org.pangrova.worker.exception.OriginalTaskMissingReplyException;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.enums.StorageType;
import org.pangrova.generation.api.enums.MultipartPhase;
import org.pangrova.generation.api.execution.GenerationMultipart;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.MeasuredReadback;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipart.Verification;
import org.pangrova.generation.api.execution.GenerationMultipartControl;
import org.pangrova.protocol.http.GenerationMultipartCall;
import org.pangrova.protocol.http.GenerationMultipartReply;
import org.pangrova.protocol.http.MultipartCompletionReceipt;
import org.pangrova.protocol.http.MultipartPartReceipt;
import org.pangrova.protocol.http.MultipartPreparedObject;
import org.pangrova.protocol.rest.task.GenerationMultipartWire;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/** One original admitted attempt, using only its Worker-owned private channel. */
final class RemoteGenerationMultipartControl implements GenerationMultipartControl {
    private static final GenerationMultipartCall.Empty EMPTY = GenerationMultipartCall.Empty.getDefaultInstance();
    private final TaskAttemptId attempt;
    private final UnaryOperator<byte[]> transport;

    RemoteGenerationMultipartControl(TaskAttemptId attempt, UnaryOperator<byte[]> transport) {
        this.attempt = attempt;
        this.transport = transport;
    }

    private GenerationMultipartCall.Builder call(int ordinal) {
        return GenerationMultipartCall.newBuilder().setAttempt(attempt).setOrdinal(ordinal);
    }

    private GenerationMultipartReply send(GenerationMultipartCall.Builder call) {
        byte[] bytes = call.build().toByteArray();
        try {
            return GenerationMultipartWire.parseReply(transport.apply(bytes), bytes);
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalStateException("Malformed multipart acknowledgement", invalid);
        }
    }

    private State cursor(GenerationMultipartCall.Builder call) {
        var reply = send(call);
        if (!reply.hasCursor()) throw new IllegalStateException("Missing multipart cursor");
        var state = reply.getCursor();
        var draft = state.getDraft();
        if (state.hasVerifiedRevision() != !state.getMeasuredSha256().isEmpty()) {
            throw new IllegalStateException("Incomplete original multipart readback");
        }
        return new State(new Draft(call.getOrdinal(), GenerationMultipartWire.sha256(draft.getSha256()),
                draft.getSizeBytes()), draft.getTarget(), MultipartPhase.valueOf(state.getPhase()),
                state.hasUploadId() ? Optional.of(state.getUploadId()) : Optional.empty(),
                state.getAcknowledgedParts(),
                state.hasCompletion() ? Optional.of(new Completion(state.getCompletion().getVersionId(),
                        state.getCompletion().getEtag())) : Optional.empty(),
                state.hasVerifiedRevision() ? Optional.of(new Verification(
                        ObjectRevisionCodec.decode(state.getVerifiedRevision()),
                        GenerationMultipartWire.sha256(state.getMeasuredSha256()))) : Optional.empty());
    }

    @Override
    public State reserve(Draft draft, String preparedTarget) {
        var state = cursor(call(draft.ordinal()).setReserve(MultipartPreparedObject.newBuilder()
                .setTarget(preparedTarget).setSizeBytes(draft.sizeBytes())
                .setSha256(ByteString.copyFrom(HexFormat.of().parseHex(draft.sha256())))));
        if (!state.draft().equals(draft) || !state.targetUri().equals(preparedTarget)) {
            throw new IllegalStateException("Multipart draft changed during reservation");
        }
        return state;
    }

    // Never replay a mutation or infer that an issued operation succeeded. Only the original
    // task may confirm a lost receipt response, from the same lease and exact provider evidence.
    private State record(GenerationMultipartCall.Builder request, Predicate<State> confirmed) {
        try {
            return cursor(request);
        } catch (OriginalTaskMissingReplyException missing) {
            var observed = load(request.getOrdinal());
            if (!confirmed.test(observed)) throw missing;
            return observed;
        }
    }

    @Override public State load(int ordinal) { return cursor(call(ordinal).setLoad(EMPTY)); }
    @Override public State beginInitiation(int ordinal) { return cursor(call(ordinal).setBeginInitiation(EMPTY)); }
    @Override public State recordUpload(int ordinal, String uploadId) {
        return record(call(ordinal).setRecordUpload(uploadId), state -> state.phase() == MultipartPhase.UPLOADING
                && state.acknowledgedParts() == 0 && state.uploadId().filter(uploadId::equals).isPresent());
    }
    @Override public State beginPart(int ordinal, int part) { return cursor(call(ordinal).setBeginPart(part)); }

    @Override
    public State recordPart(int ordinal, String uploadId, Part original) {
        return record(call(ordinal).setRecordPart(GenerationMultipartCall.OriginalPart.newBuilder()
                .setUploadId(uploadId).setPart(MultipartPartReceipt.newBuilder().setNumber(original.number())
                        .setSizeBytes(original.sizeBytes()).setEtag(original.etag()))),
                state -> state.phase() == MultipartPhase.UPLOADING && state.acknowledgedParts() == original.number()
                        && state.uploadId().filter(uploadId::equals).isPresent()
                        && partsAfter(ordinal, original.number() - 1).equals(List.of(original)));
    }

    @Override
    public List<Part> partsAfter(int ordinal, int afterPart) {
        var reply = send(call(ordinal).setPartsAfter(afterPart));
        if (!reply.hasPage() || reply.getPage().getPartsCount() > GenerationMultipart.MAX_PAGE) {
            throw new IllegalStateException("Invalid original multipart page");
        }
        var parts = reply.getPage().getPartsList();
        for (int index = 0; index < parts.size(); ++index) {
            if (parts.get(index).getNumber() != afterPart + index + 1) {
                throw new IllegalStateException("Multipart page is not contiguous");
            }
        }
        return parts.stream().map(part -> new Part(part.getNumber(), part.getSizeBytes(), part.getEtag())).toList();
    }

    @Override public State beginCompletion(int ordinal) { return cursor(call(ordinal).setBeginCompletion(EMPTY)); }

    @Override
    public State recordCompletion(int ordinal, String uploadId, Completion original) {
        return record(call(ordinal).setRecordCompletion(GenerationMultipartCall.Completed.newBuilder()
                .setUploadId(uploadId).setReceipt(MultipartCompletionReceipt.newBuilder()
                        .setVersionId(original.versionId()).setEtag(original.etag()))),
                state -> state.uploadId().filter(uploadId::equals).isPresent()
                        && state.completion().filter(original::equals).isPresent());
    }

    @Override
    public State recordVerified(int ordinal, MeasuredReadback observed) {
        if (observed.provider() != StorageType.S3 && observed.provider() != StorageType.OSS) {
            throw new IllegalArgumentException("Unknown multipart storage provider");
        }
        return record(call(ordinal).setRecordVerified(GenerationMultipartCall.Measured.newBuilder()
                .setProvider(observed.provider() == StorageType.S3 ? Provider.PROVIDER_S3 : Provider.PROVIDER_OSS)
                .setTarget(observed.targetUri()).setVersionId(observed.versionId()).setSizeBytes(observed.sizeBytes())
                .setSha256(ByteString.copyFrom(HexFormat.of().parseHex(observed.observedSha256())))),
                state -> state.targetUri().equals(observed.targetUri()) && state.verification().filter(value ->
                        value.revision().provider() == observed.provider()
                                && value.revision().versionId().equals(observed.versionId())
                                && value.revision().sizeBytes() == observed.sizeBytes()
                                && value.observedSha256().equalsIgnoreCase(observed.observedSha256())).isPresent());
    }

    @Override public State beginAbort(int ordinal) { return cursor(call(ordinal).setBeginAbort(EMPTY)); }
    @Override public State recordAbort(int ordinal, String uploadId) {
        return record(call(ordinal).setRecordAbort(uploadId), state -> state.phase() == MultipartPhase.ABORTED
                && state.uploadId().filter(uploadId::equals).isPresent());
    }
}
