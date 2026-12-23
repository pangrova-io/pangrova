package org.pangrova.filesystem.oss.blob;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.filesystem.api.blob.BlobObjectId;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

class OssPublicationDraftTest {
    @TempDir
    private Path directory;

    @Test
    void copiedDraftAndEachPartChecksumMatchTheExactSourceIncludingItsShortTail() throws IOException {
        var content = new byte[16 * 1024 * 1024 + 263];
        new Random(392).nextBytes(content);
        verifyCopy(content);
    }

    @Test
    void emptyAndTinyDraftsRetainTheirOriginalChecksumAndLength() throws IOException {
        verifyCopy(new byte[0]);
        verifyCopy(new byte[] {1, 2, 3});
    }

    private void verifyCopy(byte[] bytes) throws IOException {
        var input = Files.createTempFile(directory, "source-", ".bin");
        Files.write(input, bytes);
        var plan = OssBlobPartPlan.forLength(bytes.length);
        var id = new BlobObjectId("a".repeat(64),
                HexFormat.of().formatHex(OssPublicationDraft.digest("SHA-256").digest(bytes)), bytes.length);
        var expectedParts = new ArrayList<String>(plan.partCount());
        int offset = 0;
        for (int part = 0; part < plan.partCount(); part++) {
            int length = Math.toIntExact(plan.partLength(part));
            var digest = OssPublicationDraft.digest("MD5");
            digest.update(bytes, offset, length);
            expectedParts.add(Base64.getEncoder().encodeToString(digest.digest()));
            offset += length;
        }
        Path privateCopy;
        try (var draft = OssPublicationDraft.copy(id, input, plan)) {
            privateCopy = draft.path();
            assertThat(Files.mismatch(input, privateCopy)).isEqualTo(-1);
            assertThat(draft.partChecksums()).containsExactlyElementsOf(expectedParts);
        }
        assertThat(privateCopy).doesNotExist();
    }
}
