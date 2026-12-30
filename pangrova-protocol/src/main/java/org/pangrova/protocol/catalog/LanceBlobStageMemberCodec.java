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
        boolean extent = value.getStage().getClosureProfileValue() == 2;
        if (value.hasOriginalMetaVerifier() && (!extent || type != RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY
                || value.getOriginalMetaVerifier().getIncarnationId().isBlank()
                || value.getOriginalMetaVerifier().getAdmissionDomainId().isBlank()
                || !value.getOriginalMetaVerifier().getUnknownFields().asMap().isEmpty())) {
            throw new IllegalArgumentException("Independent GENESIS verifier is only valid for a specific exact-read worker");
        }
        if (extent) {
            LanceBlobStageControlCodec.requireExtentMemberStage(value.getStage());
        } else {
            LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_OBSERVE,
                    value.getStage());
        }
        var member = value.getMember();
        if ((extent && (!value.getUnknownFields().asMap().isEmpty() || !member.getUnknownFields().asMap().isEmpty()))
                || !isMemberCommand(type) || value.getOrdinal() < 0 || value.getOrdinal() >= MAX_MEMBERS
                || !value.hasMember() || member.getRole() == LanceBlobStageInventory.Member.Role.UNSPECIFIED
                || member.getRole() == LanceBlobStageInventory.Member.Role.UNRECOGNIZED
                || (!extent && member.getRole() == LanceBlobStageInventory.Member.Role.EXTENT_PACK)
                || (extent && member.getRole() == LanceBlobStageInventory.Member.Role.SEGMENT_MANIFEST)
                || member.getSha256().size() != 32 || value.getInventorySha256().size() != 32
                || member.getSizeBytes() <= 0 || member.getSizeBytes() > MAX_MEMBER_BYTES
                || value.hasAcknowledgedRevision()
                    != (type == RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_MEMBER_VERIFY)) {
            throw new IllegalArgumentException("Original Blob member requires its bounded sealed ordinal");
        }
        if (extent && member.getRole() == LanceBlobStageInventory.Member.Role.EXTENT_PACK
                && (member.getSizeBytes() > 1024 * 1024
                        || !member.getRelativePath().equals("_pangrova/blob-extents/" + HexFormat.of().formatHex(
                                value.getStage().getPublicationIntentSha256().toByteArray()) + "/"
                                + HexFormat.of().formatHex(member.getSha256().toByteArray()) + ".bin"))) {
            throw new IllegalArgumentException("Original extent pack path and bound differ from its sealed identity");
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
        return target(value.getStage().getDatasetUri(),
                HexFormat.of().formatHex(value.getStage().getExactRevisionScopeSha256().toByteArray()),
                value.getMember());
    }

    /** Original bounded target mapping for an already retained exact stage member. */
    public static ExactObjectRevision.Target target(String root, String scope,
            LanceBlobStageInventory.Member member) {
        String scheme = URI.create(root).getScheme();
        // The stage owner, not this wire codec, admits the private original provider.
        if (!"s3".equals(scheme) && !"oss".equals(scheme)) {
            throw new IllegalArgumentException("Unqualified managed Blob member provider");
        }
        String location = StorageObjectScope.object(scheme, root, root + "/" + member.getRelativePath());
        return new ExactObjectRevision.Target(StorageType.valueOf(scheme.toUpperCase(Locale.ROOT)),
                scope, URI.create(location).getRawPath().substring(1), member.getSizeBytes());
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
