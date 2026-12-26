package org.pangrova.metastore.client;

import java.nio.charset.StandardCharsets;

/** Exact execution and process names shared by anchors, Coordinator fences and root enrollment. */
final class AnchorIdentity {
    static final String ROOT_RECOVERY_EXECUTION = "system/root-recovery/v1";
    private static final int ID_CODE_POINTS = 128;
    static final int MAX_ID_UTF8_BYTES = 4 * ID_CODE_POINTS;
    private static final int INCARNATION_CODE_POINTS = 64;

    private AnchorIdentity() {}

    static void requireId(String id) {
        requireText(id, ID_CODE_POINTS);
    }

    static void requireOrdinaryExecution(String executionId) {
        requireId(executionId);
        if (ROOT_RECOVERY_EXECUTION.equals(executionId)) {
            throw new IllegalArgumentException("Dedicated root recovery execution is not ordinary ownership");
        }
    }

    static void requireProcess(String logicalId, String incarnation) {
        requireId(logicalId);
        requireText(incarnation, INCARNATION_CODE_POINTS);
    }

    private static void requireText(String value, int maxCodePoints) {
        // Rust counts Unicode scalar values. Reject unpaired surrogates before
        // protobuf or getBytes can replace them. Valid UTF-8 therefore occupies
        // at most 512 and 256 bytes respectively, below the 4096-byte text cap.
        if (value == null || value.length() > 2 * maxCodePoints || value.isBlank() || value.indexOf(0) >= 0
                || value.codePointCount(0, value.length()) > maxCodePoints
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("Invalid original identifier");
        }
    }
}
