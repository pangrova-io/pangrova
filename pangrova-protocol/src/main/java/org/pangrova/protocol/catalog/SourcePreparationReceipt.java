package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.source.SourceWinnerWireShape;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.WritePreparationOutcome;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.Arrays;
import java.util.Optional;

/** Shared validation of the original joined Native response; not the future complete exact closure codec. */
public final class SourcePreparationReceipt {
    private static final int MAX_RESPONSE_BYTES = 2 * SourceObjectPage.MAX_PAGE_BYTES;

    private SourcePreparationReceipt() { }

    public record Page(PreparedSourcePublication publication, SourceObjectPage objects) { }

    /** Decodes the existing proof without treating UNKNOWN as preparation success. */
    public static Optional<Page> decode(PrepareDistributedWriteResult result, String fingerprint,
            CatalogExecutionBinding catalog) {
        if (!result.getUnknownFields().asMap().isEmpty() || !fingerprint.equals(result.getCommitFingerprint())) {
            throw new IllegalArgumentException("Preparation fingerprint differs");
        }
        if (!isPreparedOutcome(result)) return Optional.empty();
        var header = result.getPublication();
        if (!header.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Unknown source preparation header fields");
        }
        requireSha256(header.getObjectsSha256());
        var reference = SourceSnapshotCodec.decode(header.getCandidate(), catalog);
        if (!reference.membershipId().equals(fingerprint)
                || reference.acceptedOriginRevision() != catalog.getCatalogRevision()) {
            throw new IllegalArgumentException("Candidate membership differs");
        }
        var publication = new PreparedSourcePublication(reference, header.getRowCount(), header.getObjectsCount(),
                header.getObjectsSha256().getDigest().toByteArray(), header.getInheritedMembership());
        var page = result.getObjectPage();
        if (!page.getUnknownFields().asMap().isEmpty() || page.getObjectsList().stream()
                .anyMatch(object -> !object.getUnknownFields().asMap().isEmpty())) {
            throw new IllegalArgumentException("Unknown source object page fields");
        }
        page.getObjectsList().forEach(SourceWinnerWireShape::requireLegacy);
        requireSha256(page.getSha256());
        var objects = new SourceObjectPage(page.getPageIndex(), page.getAfterPath(),
                page.getObjectsList().stream().map(object -> new SourceObjectPage.ObjectReference(
                        object.getRelativePath(), object.getSizeBytes(), purpose(object.getPurpose()),
                        object.getS3VersionId())).toList(),
                page.getSha256().getDigest().toByteArray(), page.getIsLast());
        return Optional.of(new Page(publication, objects));
    }

    /** Resolves only the original persisted Lance write catalog before verifying the joined response. */
    public static byte[] requireJoinedFromOriginalWrite(byte[] response, SourcePrepareInvocation invocation,
            byte[] originalWriteOutput, PreparedSourcePublication publication, SourceObjectPage admitted) {
        try {
            var output = WriteOutputBinding.parseFrom(originalWriteOutput);
            if (!output.hasLance()) throw new IllegalArgumentException("Joined source requires original Lance output");
            return requireJoined(response, invocation, output.getLance().getCatalog(), publication, admitted);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Original joined source write output is malformed", malformed);
        }
    }

    /** Verifies that admitted page/header were decoded from these exact joined response bytes. */
    public static byte[] requireJoined(byte[] response, SourcePrepareInvocation invocation,
            CatalogExecutionBinding catalog, PreparedSourcePublication publication, SourceObjectPage admitted) {
        if (response == null || response.length == 0 || response.length > MAX_RESPONSE_BYTES) {
            throw new IllegalArgumentException("Joined SDK response exceeds its bound");
        }
        byte[] originalBytes = response.clone();
        try {
            var result = PrepareDistributedWriteResult.parseFrom(originalBytes);
            if (!result.getSdkJoined() || !result.getInvocationId().equals(invocation.invocationId())
                    || !Arrays.equals(result.toByteArray(), originalBytes)) {
                throw new IllegalArgumentException("Source response differs from its original joined invocation");
            }
            var original = decode(result, invocation.fingerprint(), catalog).orElseThrow(() ->
                    new IllegalArgumentException("Source UNKNOWN has no joined object page"));
            requireSamePublication(original.publication(), publication);
            requireSamePage(original.objects(), admitted, invocation);
            return ProtocolChecksums.sha256(originalBytes).getDigest().toByteArray();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed joined SDK response", malformed);
        }
    }

    private static void requireSamePage(SourceObjectPage original, SourceObjectPage admitted,
            SourcePrepareInvocation invocation) {
        if (original.index() != invocation.pageIndex() || !original.afterPath().equals(invocation.afterPath())
                || original.index() != admitted.index() || !original.afterPath().equals(admitted.afterPath())
                || original.last() != admitted.last() || !Arrays.equals(original.sha256(), admitted.sha256())
                || original.objects().size() != admitted.objects().size()) {
            throw new IllegalArgumentException("Admitted source page differs from original joined response");
        }
        for (int i = 0; i < original.objects().size(); i++) {
            var left = original.objects().get(i);
            var right = admitted.objects().get(i);
            // V3 independently joins the durable winning sidecar checksum; it does not change original page fields.
            if (!left.relativePath().equals(right.relativePath()) || left.sizeBytes() != right.sizeBytes()
                    || left.purpose() != right.purpose() || !left.s3VersionId().equals(right.s3VersionId())) {
                throw new IllegalArgumentException("Admitted source object differs from original joined response");
            }
        }
    }

    /** All pages must refer to the same immutable prepared header, not just the candidate's path. */
    public static void requireSamePublication(PreparedSourcePublication first, PreparedSourcePublication next) {
        if (!sameAuthority(first.candidate(), next.candidate()) || !sameFiles(first.candidate(), next.candidate())
                || first.rows() != next.rows() || first.objectsCount() != next.objectsCount()
                || !Arrays.equals(first.objectsSha256(), next.objectsSha256())
                || !first.inheritedMembership().equals(next.inheritedMembership())) {
            throw new IllegalArgumentException("SDK preparation header changed across pages");
        }
    }

    private static boolean sameAuthority(AcceptedSourceSnapshot left, AcceptedSourceSnapshot right) {
        return left.deployment().equals(right.deployment())
                && left.acceptedOriginRevision() == right.acceptedOriginRevision()
                && left.tenant().equals(right.tenant()) && left.tableId().equals(right.tableId())
                && left.generation() == right.generation() && left.datasetUri().equals(right.datasetUri())
                && left.exactRevisionScopeSha256().equals(right.exactRevisionScopeSha256())
                && left.version() == right.version();
    }

    private static boolean sameFiles(AcceptedSourceSnapshot left, AcceptedSourceSnapshot right) {
        return left.manifestRelativePath().equals(right.manifestRelativePath())
                && Arrays.equals(left.manifestSha256(), right.manifestSha256())
                && Arrays.equals(left.schemaSha256(), right.schemaSha256())
                && left.manifestSize() == right.manifestSize() && left.namingScheme().equals(right.namingScheme())
                && left.membershipId().equals(right.membershipId());
    }

    private static boolean isPreparedOutcome(PrepareDistributedWriteResult result) {
        if (result.getOutcome() == WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_UNKNOWN) {
            if (result.hasPublication() || result.hasObjectPage()) {
                throw new IllegalArgumentException("UNKNOWN has no prepared evidence");
            }
            return false;
        }
        if (result.getOutcome() != WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_PREPARED
                || !result.hasPublication() || !result.hasObjectPage()) {
            throw new IllegalArgumentException("Missing SDK preparation evidence");
        }
        return true;
    }

    private static void requireSha256(Checksum digest) {
        if (!digest.getUnknownFields().asMap().isEmpty()
                || digest.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256 || digest.getDigest().size() != 32) {
            throw new IllegalArgumentException("Native metadata requires exact SHA-256 evidence");
        }
    }

    private static SourceObjectPurpose purpose(org.pangrova.protocol.v2.SourceObjectPurpose value) {
        return switch (value) {
            case SOURCE_OBJECT_PURPOSE_SOURCE -> SourceObjectPurpose.SOURCE;
            case SOURCE_OBJECT_PURPOSE_WINNER_SIDECAR -> SourceObjectPurpose.WINNER_SIDECAR;
            default -> throw new IllegalArgumentException("SDK object purpose is absent or unknown");
        };
    }
}
