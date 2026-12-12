package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.Output;
import org.pangrova.protocol.catalog.enums.LanceOrdinaryFileRole;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

import java.util.HexFormat;
import java.util.Objects;

/** Actual receipt-only evidence from the same authenticated original Worker transport. */
@Internal
public final class LanceOrdinaryAcknowledgement {
    private final String taskId;
    private final String originalSealSha256;
    private final WorkerExecutionIdentity worker;
    private final Output output;
    private final ExactObjectRevision revision;

    private LanceOrdinaryAcknowledgement(String taskId, String originalSealSha256, WorkerExecutionIdentity worker,
            Output output, ExactObjectRevision revision) {
        this.taskId = taskId;
        this.originalSealSha256 = originalSealSha256;
        this.worker = worker;
        this.output = output;
        this.revision = revision;
    }

    /** Only the existing transport's actual registered Worker may construct its exact original receipt. */
    public static LanceOrdinaryAcknowledgement from(WorkerExecutionIdentity worker, TaskFileCustodyRequest request) {
        if (worker == null || request.getTaskId().isBlank()
                || !request.getUnknownFields().asMap().isEmpty()
                || request.getOriginalSealSha256().size() != 32 || request.getFileSha256().size() != 32
                || request.getOperationCase() != TaskFileCustodyRequest.OperationCase.ACKNOWLEDGE) {
            throw new IllegalArgumentException("Expected the original ordinary acknowledgement");
        }
        var role = switch (request.getRole()) {
            case DATA -> LanceOrdinaryFileRole.DATA;
            case TRANSACTION -> LanceOrdinaryFileRole.TRANSACTION;
            case EMPTY_TRANSACTION -> LanceOrdinaryFileRole.EMPTY_TRANSACTION;
            default -> throw new IllegalArgumentException("Expected the original ordinary role");
        };
        var output = new Output(role, request.getDataOrdinal(), request.getFileBytes(),
                HexFormat.of().formatHex(request.getFileSha256().toByteArray()));
        var revision = ObjectRevisionCodec.decode(request.getAcknowledge());
        if (!java.util.Set.of(StorageType.S3, StorageType.OSS).contains(revision.provider())
                || revision.sizeBytes() != output.bytes()) {
            throw new IllegalArgumentException("Original acknowledgement differs from its closed extent");
        }
        return new LanceOrdinaryAcknowledgement(request.getTaskId(),
                HexFormat.of().formatHex(request.getOriginalSealSha256().toByteArray()), worker, output, revision);
    }

    public String taskId() { return taskId; }
    public String fingerprint() { return originalSealSha256; }
    public String workerDomain() { return worker.admissionDomainId(); }
    public String workerIncarnation() { return worker.incarnationId(); }
    public Output output() { return output; }
    public ExactObjectRevision revision() { return revision; }

    /** Verify the original immutable V156 issuance and the authenticated process, not a new live execution grant. */
    public void requireAdmission(byte[] originalSeal, String execution, String owner, String incarnation, long token) {
        if (!originalSealSha256.equals(Sha256Digests.sha256Hex(originalSeal))) {
            throw new IllegalArgumentException("Receipt differs from its original admission seal");
        }
        try {
            var seal = TaskAdmissionSealRequest.parseFrom(originalSeal);
            CanonicalTaskAdmissionSeals.validate(seal, taskId);
            var attempt = seal.getAttempt();
            if (!execution.equals(attempt.getQueryOrJobId())
                    || !worker.toProto().equals(attempt.getWorkerExecutionIdentity())
                    || !owner.equals(attempt.getExecutionOwner().getOwnerId())
                    || !incarnation.equals(attempt.getExecutionOwner().getOwnerIncarnation())
                    || token != attempt.getExecutionOwner().getFencingToken()) {
                throw new SecurityException("Receipt differs from its original authenticated task");
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original ordinary admission seal", malformed);
        }
    }

    /** Derive only the already allocated physical key; this never creates a slot or starts provider work. */
    public String originalUri(PhysicalWriteIssuance allocation) {
        Objects.requireNonNull(allocation);
        if (!"lance".equals(allocation.provider()) || allocation.ordinaryTransaction() == null) {
            throw new IllegalArgumentException("Receipt has no original ordinary physical allocation");
        }
        String location = output.role() == LanceOrdinaryFileRole.DATA
                ? allocation.locations().get(output.ordinal())
                : allocation.ordinaryTransaction().prefix() + "/transaction-" + output.sha256() + ".pb";
        if (revision.provider() != StorageObjectScope.requireRemoteProvider(location)) {
            throw new IllegalArgumentException("Receipt differs from its original allocated provider");
        }
        return location;
    }
}
