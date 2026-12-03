package org.pangrova.common.file;

import org.pangrova.common.api.annotation.Internal;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Canonical receipt appendix shared by immutable artifact manifests, independent of storage admission. */
@Internal
public final class ArtifactStorageReceiptDigest {
    private ArtifactStorageReceiptDigest() {}

    /** Logical object identity and its original receipt metadata; neither constitutes a read or write grant. */
    public record Member(String objectId, String s3VersionId, Optional<ExactObjectRevision> exactRevision) {
        public Member {
            Objects.requireNonNull(objectId, "objectId");
            Objects.requireNonNull(s3VersionId, "s3VersionId");
            Objects.requireNonNull(exactRevision, "exactRevision");
        }
    }

    /** Appends the established receipt domains in the manifest's existing canonical member order. */
    public static void appendOrdered(MessageDigest digest, List<Member> ordered) {
        if (ordered.stream().anyMatch(member -> !member.s3VersionId().isEmpty())) {
            update(digest, "artifact-storage-receipts-v1");
            for (Member member : ordered) {
                update(digest, member.objectId());
                update(digest, member.s3VersionId());
            }
        }
        if (ordered.stream().anyMatch(member -> member.exactRevision().isPresent())) {
            update(digest, "artifact-storage-receipts-v2");
            update(digest, Integer.toString(ordered.size()));
            for (Member member : ordered) {
                update(digest, member.objectId());
                if (member.exactRevision().isEmpty()) {
                    update(digest, "");
                } else {
                    fields(member.exactRevision().orElseThrow()).forEach(value -> update(digest, value));
                }
            }
        }
    }

    /** Exact typed receipt fields in their established canonical framing order. */
    public static List<String> fields(ExactObjectRevision revision) {
        return List.of(revision.provider().name(), revision.scopeSha256(), revision.objectKey(),
                revision.versionId(), Long.toString(revision.sizeBytes()));
    }

    private static void update(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }
}
