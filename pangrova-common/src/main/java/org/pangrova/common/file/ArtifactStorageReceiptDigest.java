package org.pangrova.common.file;

import org.pangrova.common.api.annotation.Internal;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** Canonical receipt appendix shared by immutable artifact manifests, independent of storage admission. */
@Internal
public final class ArtifactStorageReceiptDigest {
    private ArtifactStorageReceiptDigest() {}

    /**
     * Appends the established receipt domains directly from the caller's canonical member order.
     * Accessors must provide the immutable values of that same list for every pass. In particular,
     * large generation manifests need not allocate a second list of projected receipt wrappers.
     */
    public static <T> void appendOrdered(MessageDigest digest, List<T> ordered,
            Function<? super T, String> objectId, Function<? super T, String> s3VersionId,
            Function<? super T, Optional<ExactObjectRevision>> exactRevision) {
        boolean legacy = false;
        boolean typed = false;
        for (T member : ordered) {
            legacy |= !Objects.requireNonNull(s3VersionId.apply(member), "s3VersionId").isEmpty();
            typed |= Objects.requireNonNull(exactRevision.apply(member), "exactRevision").isPresent();
            if (legacy && typed) break;
        }
        if (!legacy && !typed) return;
        var lengthFrame = ByteBuffer.allocate(Integer.BYTES);
        if (legacy) {
            update(digest, lengthFrame, "artifact-storage-receipts-v1");
            for (T member : ordered) {
                update(digest, lengthFrame, objectId.apply(member));
                update(digest, lengthFrame, s3VersionId.apply(member));
            }
        }
        if (typed) {
            update(digest, lengthFrame, "artifact-storage-receipts-v2");
            update(digest, lengthFrame, Integer.toString(ordered.size()));
            for (T member : ordered) {
                update(digest, lengthFrame, objectId.apply(member));
                var revision = exactRevision.apply(member);
                if (revision.isEmpty()) {
                    update(digest, lengthFrame, "");
                } else {
                    for (String value : fields(revision.orElseThrow())) {
                        update(digest, lengthFrame, value);
                    }
                }
            }
        }
    }

    /** Exact typed receipt fields in their established canonical framing order. */
    public static List<String> fields(ExactObjectRevision revision) {
        return List.of(revision.provider().name(), revision.scopeSha256(), revision.objectKey(),
                revision.versionId(), Long.toString(revision.sizeBytes()));
    }

    private static void update(MessageDigest digest, ByteBuffer lengthFrame, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        lengthFrame.putInt(0, bytes.length);
        digest.update(lengthFrame.array());
        digest.update(bytes);
    }
}
