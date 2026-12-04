package org.pangrova.common.file;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;

import java.util.AbstractList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/** Exact metadata transcript, not storage admission or provider evidence. */
class ArtifactStorageReceiptDigestTest {
    @Test
    void appendsLargeMixedReceiptListWithoutAnIntermediateProjection() {
        int count = 65_536;
        // A lazy canonical list models metadata pages without retaining additional member wrappers.
        List<Integer> ordered = new AbstractList<>() {
            @Override public Integer get(int index) { return index; }
            @Override public int size() { return count; }
        };
        var digest = Sha256Digests.sha256();
        ArtifactStorageReceiptDigest.appendOrdered(digest, ordered, ArtifactStorageReceiptDigestTest::id,
                ArtifactStorageReceiptDigestTest::legacy, ArtifactStorageReceiptDigestTest::revision);
        // The golden vector comes from independently encoding the existing v1/v2 length-prefixed transcript.
        assertThat(HexFormat.of().formatHex(digest.digest()))
                .isEqualTo("a5f3dad989f800d3f19b7859cdccd790e1fcd6476c97109e9539969daa5c77ef");
    }

    private static String id(int index) {
        return "member-" + index;
    }

    private static String legacy(int index) {
        return index % 3 == 0 ? "v-" + index : "";
    }

    private static Optional<ExactObjectRevision> revision(int index) {
        return switch (index % 3) {
            case 0 -> Optional.of(new ExactObjectRevision(StorageType.S3, "a".repeat(64),
                    "artifact/" + id(index) + ".bin", legacy(index), index + 1L));
            case 1 -> Optional.of(new ExactObjectRevision(StorageType.OSS, "b".repeat(64),
                    "artifact/" + id(index) + ".bin", "oss-" + index, index + 1L));
            default -> Optional.empty();
        };
    }
}
