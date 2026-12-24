package org.pangrova.protocol.catalog;

import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.util.HexFormat;

/** Canonical private V269 invocation envelope, distinct from original input and publication evidence. */
public final class LanceBlobStageControlCodec {
    private LanceBlobStageControlCodec() {}

    /** Whether an invocation is part of the private remote stage lifecycle, not local runtime drain. */
    public static boolean isStageCommand(RuntimeCommandType type) {
        return switch (type) {
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_RETIRE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT -> true;
            default -> false;
        };
    }

    /** Same original local invocation, after all original prefix receipts are durably verified. */
    public static boolean isExtentFinalization(RuntimeCommandType type) {
        return type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_FINALIZE_EXTENT
                || type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE_EXTENT;
    }

    /** Require the complete original invocation and the input only for its single preparation call. */
    public static void requireRequest(RuntimeCommandType type, LanceBlobStageControlRequest request) {
        if (isExtentFinalization(type)) {
            requireInvocation(request);
            if (request.hasInput() || !request.getRetirementResponseSha256().isEmpty()
                    || !request.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Extent finalization requires the original live invocation");
            }
            LanceBlobExtentStageSeal.requireFinalizeInput(request);
            return;
        }
        if (request.getClosureProfileValue() == 2) {
            requireExtentStageRequest(type, request);
            return;
        }
        LanceBlobExtentProfile.requireLegacyStage(request);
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
        if (prepare && !request.getInput().hasAppendBase()
                && (request.getInput().getAllocation().hasRetainedMedia()
                        || request.getInput().getAllocation().hasRetainedFile())) {
            throw new IllegalArgumentException("Original retained Blob requires its exact APPEND parent");
        }
        if (prepare && request.getInput().hasAppendBase()) {
            var parent = LanceBlobAppendParent.decode(request.getInput().getAppendBase(), request.getCatalog(),
                    request.getDatasetUri(), HexFormat.of().formatHex(request.getExactRevisionScopeSha256()
                            .toByteArray()));
            if (!parent.snapshot().tenant().equals(request.getSecurity().getTenantId())
                    || request.getInput().getRows() <= 0
                    || request.getInput().getRows() > LanceBlobAppendParent.MAX_ROWS - parent.rows()) {
                throw new IllegalArgumentException("Blob APPEND stage differs from its original accepted parent");
            }
            if (request.getInput().getAllocation().hasRetainedFile()) {
                var input = request.getInput();
                OriginalArrowInputAllocationCodec.requireFileAllocation(input.getAllocation(), parent.snapshot(),
                        request.getExecutionId(), request.getSecurity().getTenantId());
                long bytes = input.getAllocation().getRetainedFile().getRevision().getSizeBytes();
                if (input.getRows() != 1 || input.getWinnersCount() != 1 || input.getInputObjectBytes() <= 0
                        || input.getStageBytes() < Math.addExact(input.getInputObjectBytes(), bytes)) {
                    throw new IllegalArgumentException("Retained FILE requires its singleton stage budget");
                }
            }
            if (request.getInput().getAllocation().hasRetainedMedia()) {
                NativeLanceBlobCodec.requireOriginalStageInput(request.getInput(), request.getCatalog(),
                        request.getExecutionId(), parent);
            }
        }
    }

    private static void requireExtentStageRequest(RuntimeCommandType type, LanceBlobStageControlRequest stage) {
        requireInvocation(stage);
        boolean prepare = type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE;
        boolean ack = type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_ACK_RETIREMENT;
        if (!isStageCommand(type) || isExtentFinalization(type) || stage.hasInput() != prepare
                || stage.hasExtentFinalize() || !stage.getUnknownFields().asMap().isEmpty()
                || (ack ? stage.getRetirementResponseSha256().size() != 32
                        : !stage.getRetirementResponseSha256().isEmpty())) {
            throw new IllegalArgumentException("Extent stage requires its own original issued profile");
        }
        if (prepare) {
            var input = stage.getInput();
            var parent = LanceBlobExtentProfile.requireMigrationInput(input, stage.getCatalog(), stage.getDatasetUri(),
                    HexFormat.of().formatHex(stage.getExactRevisionScopeSha256().toByteArray()));
            if (!stage.getPublicationIntentSha256().equals(input.getPublicationIntentSha256())
                    || !stage.getRequestSha256().equals(ProtocolChecksums.sha256(input.toByteArray()).getDigest())
                    || !parent.snapshot().tenant().equals(stage.getSecurity().getTenantId())
                    || input.getRows() <= 0 || input.getRows() > LanceBlobAppendParent.MAX_ROWS - parent.rows()) {
                throw new IllegalArgumentException("Extent conversion differs from the original bounded legacy APPEND");
            }
        }
    }

    /** Original member operations use the same issuer identity without a second finalization payload. */
    static void requireExtentMemberStage(LanceBlobStageControlRequest stage) {
        requireInvocation(stage);
        if (stage.getClosureProfileValue() != 2 || stage.hasInput() || stage.hasExtentFinalize()
                || !stage.getRetirementResponseSha256().isEmpty() || !stage.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Extent member differs from the same original stage invocation");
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
        if (isExtentFinalization(type)) {
            return requireExtentResult(request, result);
        }
        if (result.hasInventory()) {
            if (request.getClosureProfileValue() == 2) {
                var inventory = LanceBlobExtentStageSeal.storedInventory(result.getInventory().toByteArray());
                if (inventory.hasProducerExtentRoot()) {
                    throw new IllegalArgumentException(
                            "Original extent prepare/observe must retain the frozen initial prefix");
                }
            } else {
                LanceBlobExtentProfile.requireLegacyInventory(result.getInventory());
            }
        }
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

    private static LanceBlobStageControlResult requireExtentResult(LanceBlobStageControlRequest request,
            LanceBlobStageControlResult result) {
        boolean present = result.getState() == LanceBlobStageControlResult.State.PRESENT;
        if ((!present && result.getState() != LanceBlobStageControlResult.State.ABSENT)
                || !result.getUnknownFields().asMap().isEmpty()
                        || !result.getInvocationId().equals(request.getInvocationId())
                || !result.getRequestSha256().equals(request.getRequestSha256()) || result.hasInventory() != present) {
            throw new IllegalArgumentException("Extent finalization result differs from its original invocation");
        }
        if (present) {
            var inventory = result.getInventory();
            var input = request.getExtentFinalize();
            if (inventory.getClosureProfileValue() != request.getClosureProfileValue()
                    || !inventory.hasProducerExtentRoot()
                    || !inventory.getPublicationIntentSha256().equals(request.getPublicationIntentSha256())
                    || !inventory.getOriginalInitialInventorySha256().equals(input.getInitialInventorySha256())
                    || !inventory.getVerifiedPrefixReceiptsSha256().equals(
                            LanceBlobExtentStageSeal.receiptDigest(input))
                    || inventory.getMembersCount() != Math.addExact(input.getVerifiedPrefixCount(), 1)
                    || inventory.getMembers(inventory.getMembersCount() - 1).getRole()
                            != org.pangrova.protocol.v2.LanceBlobStageInventory.Member.Role.EXTENT_PACK) {
                throw new IllegalArgumentException(
                        "Extent finalization result differs from the original verified prefix");
            }
        }
        return result;
    }

}
