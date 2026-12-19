package org.pangrova.coordinator.generation;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.generation.api.execution.GenerationMultipart;
import org.pangrova.generation.api.execution.GenerationMultipart.Completion;
import org.pangrova.generation.api.execution.GenerationMultipart.Draft;
import org.pangrova.generation.api.execution.GenerationMultipart.MeasuredReadback;
import org.pangrova.generation.api.execution.GenerationMultipart.Part;
import org.pangrova.generation.api.execution.GenerationMultipart.State;
import org.pangrova.generation.api.execution.GenerationMultipartControl;
import org.pangrova.protocol.http.GenerationMultipartCall;
import org.pangrova.protocol.http.GenerationMultipartReply;
import org.pangrova.protocol.http.MultipartCompletionReceipt;
import org.pangrova.protocol.http.MultipartPartReceipt;
import org.pangrova.protocol.http.MultipartPreparedObject;
import org.pangrova.protocol.rest.task.GenerationMultipartWire;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;

/** Rejoins the original live task on each request. The caller supplies the verified Worker registration. */
@Internal
public final class GenerationMultipartEndpoint {
    private final BiFunction<WorkerRegistrationIdentity, TaskAttemptId, Optional<GenerationMultipartControl>> owner;

    public GenerationMultipartEndpoint(
            BiFunction<WorkerRegistrationIdentity, TaskAttemptId, Optional<GenerationMultipartControl>> owner) {
        this.owner = Objects.requireNonNull(owner);
    }

    /** Resolve the current exact lease and return only committed metadata to its registered process. */
    public byte[] exchange(WorkerRegistrationIdentity peer, byte[] payload) throws InvalidProtocolBufferException {
        var call = GenerationMultipartWire.parseCall(payload);
        var identity = call.getAttempt().getWorkerExecutionIdentity();
        if (!peer.admissionDomainId().equals(identity.getAdmissionDomainId())
                || !peer.incarnationId().equals(identity.getIncarnationId())) {
            throw new IllegalStateException("Multipart attempt belongs to another Worker process");
        }
        var control = owner.apply(peer, call.getAttempt())
                .orElseThrow(() -> new IllegalStateException("Original multipart attempt is unavailable"));
        int ordinal = call.getOrdinal();
        if (ordinal < 0 || ordinal >= org.pangrova.generation.codec.format.TabularOutputCohortContract
                .MAX_CHUNKS_PER_PAGE) {
            throw new IllegalArgumentException("Invalid multipart output ordinal");
        }
        var reply = GenerationMultipartReply.newBuilder().setCallSha256(GenerationMultipartWire.digest(payload));
        if (call.hasPartsAfter()) {
            var parts = control.partsAfter(ordinal, call.getPartsAfter());
            if (parts.size() > GenerationMultipart.MAX_PAGE) {
                throw new IllegalStateException("Oversized original multipart page");
            }
            var page = reply.getPageBuilder();
            for (var part : parts) {
                page.addParts(MultipartPartReceipt.newBuilder().setNumber(part.number())
                        .setSizeBytes(part.sizeBytes()).setEtag(part.etag()));
            }
        } else {
            var state = apply(control, call);
            if (state.draft().ordinal() != ordinal) {
                throw new IllegalStateException("Journal returned another multipart ordinal");
            }
            reply.setCursor(cursor(state));
        }
        var result = reply.build();
        if (result.getSerializedSize() > GenerationMultipartWire.MAX_BYTES) {
            throw new IllegalStateException("Oversized original multipart response");
        }
        return result.toByteArray();
    }

    private static State apply(GenerationMultipartControl control, GenerationMultipartCall call) {
        int ordinal = call.getOrdinal();
        return switch (call.getOperationCase()) {
            case RESERVE -> {
                var draft = call.getReserve();
                yield control.reserve(new Draft(ordinal, GenerationMultipartWire.sha256(draft.getSha256()),
                        draft.getSizeBytes()), draft.getTarget());
            }
            case LOAD -> control.load(ordinal);
            case BEGIN_INITIATION -> control.beginInitiation(ordinal);
            case RECORD_UPLOAD -> control.recordUpload(ordinal, call.getRecordUpload());
            case BEGIN_PART -> control.beginPart(ordinal, call.getBeginPart());
            case RECORD_PART -> {
                var receipt = call.getRecordPart();
                var part = receipt.getPart();
                yield control.recordPart(ordinal, receipt.getUploadId(),
                        new Part(part.getNumber(), part.getSizeBytes(), part.getEtag()));
            }
            case BEGIN_COMPLETION -> control.beginCompletion(ordinal);
            case RECORD_COMPLETION -> {
                var receipt = call.getRecordCompletion();
                yield control.recordCompletion(ordinal, receipt.getUploadId(),
                        new Completion(receipt.getReceipt().getVersionId(), receipt.getReceipt().getEtag()));
            }
            case RECORD_VERIFIED -> {
                var actual = call.getRecordVerified();
                var provider = switch (actual.getProvider()) {
                    case PROVIDER_OSS -> StorageType.OSS;
                    case PROVIDER_S3 -> StorageType.S3;
                    default -> throw new IllegalArgumentException("Unsupported multipart provider");
                };
                yield control.recordVerified(ordinal, new MeasuredReadback(provider, actual.getTarget(),
                        actual.getVersionId(), actual.getSizeBytes(),
                        GenerationMultipartWire.sha256(actual.getSha256())));
            }
            case BEGIN_ABORT -> control.beginAbort(ordinal);
            case RECORD_ABORT -> control.recordAbort(ordinal, call.getRecordAbort());
            case PARTS_AFTER, OPERATION_NOT_SET -> throw new IllegalArgumentException("Not a multipart cursor call");
        };
    }

    private static GenerationMultipartReply.Cursor cursor(State state) {
        var cursor = GenerationMultipartReply.Cursor.newBuilder()
                .setDraft(MultipartPreparedObject.newBuilder().setTarget(state.targetUri())
                        .setSizeBytes(state.draft().sizeBytes())
                        .setSha256(ByteString.copyFrom(HexFormat.of().parseHex(state.draft().sha256()))))
                .setAcknowledgedParts(state.acknowledgedParts()).setPhase(state.phase().name());
        state.uploadId().ifPresent(cursor::setUploadId);
        state.completion().ifPresent(value -> cursor.setCompletion(MultipartCompletionReceipt.newBuilder()
                .setVersionId(value.versionId()).setEtag(value.etag())));
        state.verification().ifPresent(value -> cursor.setVerifiedRevision(ObjectRevisionCodec.encode(value.revision()))
                .setMeasuredSha256(ByteString.copyFrom(HexFormat.of().parseHex(value.observedSha256()))));
        return cursor.build();
    }
}
