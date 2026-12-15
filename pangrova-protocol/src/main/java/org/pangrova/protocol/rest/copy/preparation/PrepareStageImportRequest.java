package org.pangrova.protocol.rest.copy.preparation;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.SourcePreparationRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;

/** Managed Stage import uses the shared physical admission seal without becoming a relational COPY task. */
public final class PrepareStageImportRequest implements SourcePreparationEnvelope {
    private final SourcePreparationRequest preparation;
    private final byte[] canonicalBytes;
    private final StageImportSourceHttp.Request source;

    /** Decodes a bounded canonical preparation and checks the exact private source authority. */
    @JsonCreator
    public PrepareStageImportRequest(
            @JsonProperty(value = "canonical_preparation", required = true) String encoded,
            @JsonProperty(value = "stage_source", required = true) StageImportSourceHttp.Request source) {
        this.source = Objects.requireNonNull(source);
        if (encoded == null || encoded.length() > 64 * 1024) {
            throw new IllegalArgumentException("Source preparation envelope exceeds its control bound");
        }
        try {
            canonicalBytes = Base64.getDecoder().decode(encoded);
            preparation = SourcePreparationRequest.parseFrom(canonicalBytes);
        } catch (InvalidProtocolBufferException | IllegalArgumentException failure) {
            throw new IllegalArgumentException("Malformed Stage preparation", failure);
        }
        CanonicalTaskRequests.validateSourcePreparation(preparation);
        var scope = source.scope();
        var attempt = preparation.getAttempt();
        var owner = attempt.getExecutionOwner();
        var worker = attempt.getWorkerExecutionIdentity();
        if (!scope.tenantId().equals(preparation.getSecurity().getTenantId())
                || !scope.principal().equals(preparation.getSecurity().getPrincipal())
                || !scope.executionId().equals(attempt.getQueryOrJobId())
                || !scope.taskId().equals(attempt.getTaskId())
                || scope.controlEpoch() != attempt.getControlEpoch()
                || !scope.ownerId().equals(owner.getOwnerId())
                || !scope.ownerIncarnation().equals(owner.getOwnerIncarnation())
                || scope.ownerFencingToken() != owner.getFencingToken()
                || !scope.workerAdmissionDomain().equals(worker.getAdmissionDomainId())
                || !scope.workerIncarnation().equals(worker.getIncarnationId())
                || scope.deadlineEpochMs() != preparation.getDeadlineEpochMs()
                || !scope.commandSha256().equals(HexFormat.of().formatHex(
                        preparation.getSourceCommandSha256().getDigest().toByteArray()))
                || !source.admissionSha256().equals(HexFormat.of().formatHex(
                        admissionSeal().getCanonicalRequestChecksum().getDigest().toByteArray()))) {
            throw new IllegalArgumentException("Stage preparation differs from its exact private authority scope");
        }
    }

    public static PrepareStageImportRequest from(SourcePreparationRequest preparation,
            StageImportSourceHttp.Request source) {
        return new PrepareStageImportRequest(Base64.getEncoder().encodeToString(preparation.toByteArray()), source);
    }

    @JsonProperty("canonical_preparation")
    public String encodedPreparation() { return Base64.getEncoder().encodeToString(canonicalBytes); }
    @JsonProperty("stage_source")
    public StageImportSourceHttp.Request source() { return source; }

    @Override public SourcePreparationRequest preparation() { return preparation; }
    @Override public byte[] canonicalBytes() { return canonicalBytes.clone(); }
    @Override public String nonce() { return source.nonce(); }
    @Override public Object authorityScope() { return source.scope(); }
    @Override public TaskAdmissionSealRequest admissionSeal() {
        return TaskAdmissionSealRequest.newBuilder().setProtocol(preparation.getProtocol())
                .setAttempt(preparation.getAttempt()).setDeadlineEpochMs(preparation.getDeadlineEpochMs())
                .setCanonicalRequestChecksum(ProtocolChecksums.sha256(canonicalBytes)).build();
    }
    @Override public String toString() { return "PrepareStageImportRequest[redacted]"; }
}
