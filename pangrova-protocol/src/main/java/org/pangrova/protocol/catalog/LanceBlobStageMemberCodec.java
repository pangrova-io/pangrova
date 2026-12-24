package org.pangrova.protocol.catalog;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageMemberRequest;
import org.pangrova.protocol.v2.LanceBlobStageMemberResult;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.net.URI;
import java.util.HexFormat;
import java.util.Locale;

/** Exact private ordinal target and actual provider result, never a newly observed current object. */
public final class LanceBlobStageMemberCodec {
    private static final int MAX_MEMBERS = 259;
    private static final long MAX_MEMBER_BYTES = 64L * 1024 * 1024;

    private LanceBlobStageMemberCodec() {}

    /** Identifies private original member operations, separate from stage control. */
    public static boolean isMemberCommand(RuntimeCommandType type) {
        return switch (type) {
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE,
                 RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY -> true;
            default -> false;
        };
    }

    /** Validate the original ordinal and recover its immutable scoped destination. */
    public static ExactObjectRevision.Target requireRequest(RuntimeCommandType type,
            LanceBlobStageMemberRequest value) {
        LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE,
                value.getStage());
        var member = value.getMember();
        if (!isMemberCommand(type) || value.getOrdinal() < 0 || value.getOrdinal() >= MAX_MEMBERS
                || !value.hasMember() || member.getRole() == LanceBlobStageInventory.Member.Role.UNSPECIFIED
                || member.getRole() == LanceBlobStageInventory.Member.Role.UNRECOGNIZED
                || member.getRole() == LanceBlobStageInventory.Member.Role.EXTENT_PACK
                || member.getSha256().size() != 32 || value.getInventorySha256().size() != 32
                || member.getSizeBytes() <= 0 || member.getSizeBytes() > MAX_MEMBER_BYTES
                || value.hasAcknowledgedRevision()
                    != (type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY)) {
            throw new IllegalArgumentException("Original Blob member requires its bounded sealed ordinal");
        }
        var target = target(value);
        if (value.hasAcknowledgedRevision()) {
            var revision = ObjectRevisionCodec.decode(value.getAcknowledgedRevision());
            if (!target.acknowledged(revision.versionId()).equals(revision)) {
                throw new IllegalArgumentException("Blob readback requires the original acknowledged revision");
            }
        }
        return target;
    }

    private static ExactObjectRevision.Target target(LanceBlobStageMemberRequest value) {
        String root = value.getStage().getDatasetUri();
        String scheme = URI.create(root).getScheme();
        // The stage owner, not this wire codec, admits the private original provider.
        if (!"s3".equals(scheme) && !"oss".equals(scheme)) {
            throw new IllegalArgumentException("Unqualified managed Blob member provider");
        }
        String location = StorageObjectScope.object(scheme, root, root + "/" + value.getMember().getRelativePath());
        return new ExactObjectRevision.Target(StorageType.valueOf(scheme.toUpperCase(Locale.ROOT)),
                HexFormat.of().formatHex(value.getStage().getExactRevisionScopeSha256().toByteArray()),
                URI.create(location).getRawPath().substring(1), value.getMember().getSizeBytes());
    }

    /** A successful result carries only its original exact immutable revision and content digest. */
    public static LanceBlobStageMemberResult requireResult(RuntimeCommandType type, LanceBlobStageMemberRequest request,
            LanceBlobStageMemberResult result) {
        var target = requireRequest(type, request);
        var state = result.getState();
        boolean valid = switch (type) {
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_PUT ->
                state == LanceBlobStageMemberResult.State.ACKNOWLEDGED;
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_OBSERVE ->
                state == LanceBlobStageMemberResult.State.ABSENT
                        || state == LanceBlobStageMemberResult.State.ACKNOWLEDGED;
            case RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY ->
                state == LanceBlobStageMemberResult.State.VERIFIED;
            default -> false;
        };
        if (!valid || !result.getInvocationId().equals(request.getStage().getInvocationId())
                || !result.getRequestSha256().equals(request.getStage().getRequestSha256())
                || result.getOrdinal() != request.getOrdinal()) {
            throw new IllegalArgumentException("Blob member result differs from its original invocation");
        }
        requireReceipt(request, result, target);
        return result;
    }

    private static void requireReceipt(LanceBlobStageMemberRequest request, LanceBlobStageMemberResult result,
            ExactObjectRevision.Target target) {
        if (result.getState() == LanceBlobStageMemberResult.State.ABSENT) {
            if (result.hasRevision() || !result.getSha256().isEmpty()) {
                throw new IllegalArgumentException("Absent Blob member cannot report a revision");
            }
            return;
        }
        if (!result.hasRevision() || !result.getSha256().equals(request.getMember().getSha256())) {
            throw new IllegalArgumentException("Original Blob member requires its actual revision and digest");
        }
        var revision = ObjectRevisionCodec.decode(result.getRevision());
        if (!target.acknowledged(revision.versionId()).equals(revision)
                || (request.hasAcknowledgedRevision()
                        && !request.getAcknowledgedRevision().equals(result.getRevision()))) {
            throw new IllegalArgumentException("Original Blob member result changed the retained revision");
        }
    }
}
