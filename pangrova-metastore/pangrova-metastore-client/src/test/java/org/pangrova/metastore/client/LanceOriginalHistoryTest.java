// SPDX-License-Identifier: Apache-2.0
package org.pangrova.metastore.client;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LanceOriginalHistoryTest {
    private static final String MANIFEST = "ab".repeat(32);
    private static final String CONTENT = "cd".repeat(32);

    @Test
    void originalTailAndCountAreMandatoryBeforeOpeningAnyFrame() throws IOException {
        var original = history(2, 400L << 10, false);
        var frames = read(original, 2, fingerprint(2), MANIFEST);
        assertEquals(2, frames.size());
        assertEquals(1, frames.get(0).version());
        assertEquals(fingerprint(2), frames.get(1).fingerprint());
        assertThrows(IllegalArgumentException.class, () -> read(original, 1, fingerprint(2), MANIFEST));
        assertThrows(IllegalArgumentException.class, () -> read(original, 2, fingerprint(1), MANIFEST));
        assertThrows(IllegalArgumentException.class, () -> read(original, 2, fingerprint(2), CONTENT));
        assertThrows(IllegalArgumentException.class, () -> read(history(2, 1, true), 2, fingerprint(1), MANIFEST));
        assertThrows(IllegalArgumentException.class, () -> read(Arrays.copyOf(original, original.length - 1), 2, fingerprint(2), MANIFEST));
    }

    @Test
    void countIndividualAndAggregateByteBudgetsAreIndependent() throws IOException {
        assertEquals(64, read(history(64, 128L << 10, false), 64, fingerprint(64), MANIFEST).size());
        assertThrows(IllegalArgumentException.class, () -> read(history(65, 1, false), 65, fingerprint(65), MANIFEST));
        assertThrows(IllegalArgumentException.class, () -> read(history(1, (400L << 10) + 1, false), 1, fingerprint(1), MANIFEST));
        assertThrows(IllegalArgumentException.class, () -> read(history(64, (128L << 10) + 1, false), 64, fingerprint(64), MANIFEST));
    }

    private static List<LanceProtectedTask.OriginalFrame> read(byte[] bytes, int version, String fingerprint,
            String manifestSha) throws IOException {
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            return LanceProtectedTask.originalHistory(input, version, fingerprint, manifestSha,
                    object("lake/_pangrova/prepared/" + fingerprint + ".manifest", 123, MANIFEST));
        }
    }

    private static byte[] history(int count, long bytes, boolean duplicate) throws IOException {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            out.writeShort(count);
            for (int i = 1; i <= count; i++) {
                var fp = fingerprint(duplicate ? 1 : i);
                out.write(HexFormat.of().parseHex(fp));
                out.write(HexFormat.of().parseHex(MANIFEST));
                ImmutableRootRefCodec.writeObject(out, object("frames/" + fp + "/" + CONTENT + ".pb", bytes, CONTENT));
            }
        }
        return buffer.toByteArray();
    }

    private static String fingerprint(int version) {
        return HexFormat.of().toHexDigits((byte) version).repeat(32);
    }

    private static ObjectRef object(String key, long length, String sha) {
        return new ObjectRef(new ExactObjectRevision(StorageType.S3, "ef".repeat(32), key, "v1", length), sha);
    }
}
