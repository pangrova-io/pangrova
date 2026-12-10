package org.pangrova.protocol.source;

import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;

import com.google.protobuf.InvalidProtocolBufferException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.ArrayList;

/** Original durable winner metadata joined to the SDK's verified candidate inventory, never a latest HEAD. */
public final class SourceWinnerChecksums {
    private final Map<String, LanceTransactionReference> remaining;

    private SourceWinnerChecksums(Map<String, LanceTransactionReference> remaining) {
        this.remaining = remaining;
    }

    /** Request fragments were copied verbatim from the already validated write intent. */
    public static SourceWinnerChecksums from(PrepareDistributedWriteRequest request) {
        Map<String, LanceTransactionReference> references = new HashMap<>();
        for (var winner : request.getFragmentsList()) {
            try {
                if (!ProtocolChecksums.sha256(winner.getCommitMetadata().toByteArray()).equals(winner.getSha256())) {
                    throw new IllegalArgumentException("Original winner metadata checksum differs");
                }
                var fragment = LanceWriteFragment.parseFrom(winner.getCommitMetadata());
                var reference = fragment.getTransaction();
                SourceWinnerWireShape.requireLegacy(reference);
                String checksum = checksum(reference);
                if (!fragment.hasTransaction() || !fragment.getTaskAttempt().equals(winner.getTaskAttempt())
                        || !reference.getTaskAttempt().equals(winner.getTaskAttempt())
                        || !fragment.getDatasetUri().equals(request.getOutputBinding().getLance().getDatasetUri())
                        || !reference.getTenantId().equals(request.getSecurity().getTenantId())
                        || !reference.getRelativeObjectKey().endsWith("/transaction-" + checksum + ".pb")
                        || references.putIfAbsent(reference.getRelativeObjectKey(), reference) != null) {
                    throw new IllegalArgumentException("Original winner reference differs from the durable write");
                }
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalArgumentException("Original winner metadata is malformed", malformed);
            }
        }
        if (references.isEmpty()) throw new IllegalArgumentException("Source byte receipt has no original winners");
        return new SourceWinnerChecksums(references);
    }

    /** Only after the SDK joined, read the named version and proved the original bytes. */
    public SourceObjectPage admit(SourceObjectPage page) {
        var objects = new ArrayList<SourceObjectPage.ObjectReference>(page.objects().size());
        for (var object : page.objects()) {
            if (object.purpose() != SourceObjectPurpose.WINNER_SIDECAR) {
                if (remaining.containsKey(object.relativePath())) {
                    throw new IllegalArgumentException("Native inventory changed the original winner purpose");
                }
                objects.add(object);
                continue;
            }
            var original = remaining.remove(object.relativePath());
            if (original == null || original.getSizeBytes() != object.sizeBytes()
                    || !original.getS3VersionId().equals(object.s3VersionId())) {
                throw new IllegalArgumentException("Native winner object differs from original write receipt");
            }
            objects.add(new SourceObjectPage.ObjectReference(object.relativePath(), object.sizeBytes(),
                    object.purpose(), object.s3VersionId(),
                    object.s3VersionId().isEmpty() ? "" : checksum(original)));
        }
        if (page.last() && !remaining.isEmpty()) {
            throw new IllegalArgumentException("Native inventory omitted original winning sidecars");
        }
        return new SourceObjectPage(page.index(), page.afterPath(), objects, page.sha256(), page.last());
    }

    private static String checksum(LanceTransactionReference reference) {
        var checksum = reference.getSha256();
        if (!checksum.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32 || reference.getSizeBytes() <= 0
                || reference.getSizeBytes() > 64L * 1024 * 1024) {
            throw new IllegalArgumentException("Original winner lacks an immutable bounded byte receipt");
        }
        return HexFormat.of().formatHex(checksum.getDigest().toByteArray());
    }
}
