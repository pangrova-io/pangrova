package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.compaction.CompactionStage;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.Base64;

/** Common metadata-only discriminator for placement and bundled SDK parsing; never authorizes a task. */
public final class PaimonDynamicHashCompactionReference {
    public static final int WIRE_VERSION = 2;

    private PaimonDynamicHashCompactionReference() {}

    /** Identifies the format header without decoding file metadata or trusting the caller. */
    public static boolean recognizes(String reference) {
        if (reference == null || reference.length() < 8) return false;
        try {
            byte[] prefix = Base64.getDecoder().decode(reference.substring(0, 8));
            return ByteBuffer.wrap(prefix).getInt() == WIRE_VERSION;
        } catch (IllegalArgumentException | BufferUnderflowException ignored) {
            return false;
        }
    }
    /** Reserve the original rewrite, logical verification and physical readback within the one existing grant. */
    public static long metadataReadBytes(CompactionStage.Attempt attempt, long grant) {
        long input = attempt.group().inputBytes();
        long output = attempt.plan().budget().maxOutputBytesPerGroup();
        // Subtract in rounds: no multiplication overflow or negative remainder may admit a Worker.
        for (int i = 0; i < 2; i++) {
            if (grant < input || grant - input < output) return 0;
            grant -= input + output;
        }
        return grant;
    }
}
