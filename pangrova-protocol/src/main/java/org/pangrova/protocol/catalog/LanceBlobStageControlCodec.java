package org.pangrova.protocol.catalog;

import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.RuntimeCommandType;

/** Canonical private V269 invocation envelope, distinct from original input and publication evidence. */
public final class LanceBlobStageControlCodec {
    private LanceBlobStageControlCodec() {}

    /** Whether an invocation is part of the private remote stage lifecycle, not local runtime drain. */
    public static boolean isStageCommand(RuntimeCommandType type) {
        return switch (type) {
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT -> true;
            default -> false;
        };
    }

    /** Require the complete original invocation and the input only for its single preparation call. */
    public static void requireRequest(RuntimeCommandType type, LanceBlobStageControlRequest request) {
        boolean prepare = type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE;
        requireInvocation(request);
        boolean ack = type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT;
        if (!isStageCommand(type) || request.hasInput() != prepare
                || (ack ? request.getRetirementResponseSha256().size() != 32
                        : !request.getRetirementResponseSha256().isEmpty())) {
            throw new IllegalArgumentException("Blob stage control requires its original durable invocation");
        }
        if (prepare && (!request.getPublicationIntentSha256().equals(request.getInput().getPublicationIntentSha256())
                || !request.getRequestSha256().equals(ProtocolChecksums.sha256(request.getInput().toByteArray())
                        .getDigest()))) {
            throw new IllegalArgumentException("Blob stage control differs from its originally issued input");
        }
    }

    private static void requireInvocation(LanceBlobStageControlRequest request) {
        if (!request.hasCatalog() || !request.hasSecurity()
                || request.getSecurity().getTenantId().isBlank() || request.getExecutionId().isBlank()
                || !request.hasExecutionOwner() || request.getControlEpoch() <= 0 || request.getDeadlineEpochMs() <= 0
                || !request.getInvocationId().matches("[0-9a-f]{32}") || request.getRequestSha256().size() != 32
                || request.getPublicationIntentSha256().size() != 32
                || request.getDatasetUri().isBlank() || request.getExactRevisionScopeSha256().size() != 32) {
            throw new IllegalArgumentException("Blob stage control requires its original durable invocation");
        }
    }

    /** ABSENT is an observation, not a durable release or a grant to start again. */
    public static LanceBlobStageControlResult requireResult(RuntimeCommandType type,
            LanceBlobStageControlRequest request, LanceBlobStageControlResult result) {
        requireRequest(type, request);
        boolean validState = switch (type) {
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE ->
                    result.getState() == LanceBlobStageControlResult.State.PRESENT;
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE ->
                    result.getState() == LanceBlobStageControlResult.State.PRESENT
                            || result.getState() == LanceBlobStageControlResult.State.ABSENT;
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE ->
                    result.getState() == LanceBlobStageControlResult.State.RETIRED
                            || result.getState() == LanceBlobStageControlResult.State.ABSENT;
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT ->
                    result.getState() == LanceBlobStageControlResult.State.ACKNOWLEDGED
                            || result.getState() == LanceBlobStageControlResult.State.ABSENT;
            default -> false;
        };
        if (!validState || !result.getInvocationId().equals(request.getInvocationId())
                || !result.getRequestSha256().equals(request.getRequestSha256())
                || result.hasInventory() != (result.getState() == LanceBlobStageControlResult.State.PRESENT)
                || (result.hasInventory() && !result.getInventory().getPublicationIntentSha256()
                        .equals(request.getPublicationIntentSha256()))) {
            throw new IllegalArgumentException("Blob stage result differs from its original invocation");
        }
        return result;
    }
}
