package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ChangeSetMode;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Deterministic exact-SDK interval commitment for keyed/CDC intervals.
 *
 * <p>Append and partition replacement keep their connector file-delta
 * fingerprints. A grouped interval has no file-delta authority: its exact SDK
 * commitment binds the two original endpoint identities and the Meta-owned
 * grouped membership, so the Worker can independently recompute it from the
 * original endpoint evidence without relabelling a membership digest.</p>
 */
public final class MaterializationIntervalFingerprint {
    private static final String DOMAIN =
            "PANGROVA-MATERIALIZATION-KEYED-INTERVAL-SDK-V17\0";

    private MaterializationIntervalFingerprint() {}

    public static String keyed(ChangeSetMode mode, UUID tableUuid, String root,
            long beforeSnapshot, long targetSnapshot,
            String beforeHeadSha256, String beforeMembershipSha256,
            String targetHeadSha256, String targetMembershipSha256, String groupedSha256) {
        if ((mode != ChangeSetMode.AFFECTED_KEY && mode != ChangeSetMode.CDC)
                || tableUuid == null || tableUuid.equals(new UUID(0, 0))
                || root == null || root.isBlank() || beforeSnapshot <= 0 || targetSnapshot <= 0
                || beforeSnapshot == targetSnapshot
                || !Sha256Digests.isSha256Hex(beforeHeadSha256)
                || !Sha256Digests.isSha256Hex(beforeMembershipSha256)
                || !Sha256Digests.isSha256Hex(targetHeadSha256)
                || !Sha256Digests.isSha256Hex(targetMembershipSha256)
                || !Sha256Digests.isSha256Hex(groupedSha256)) {
            throw new IllegalArgumentException("Incomplete keyed materialization interval commitment");
        }
        var digest = Sha256Digests.sha256();
        digest.update(DOMAIN.getBytes(StandardCharsets.US_ASCII));
        digest.update((byte) MaterializationGroupedMembership.modeTag(mode));
        digest.update(ByteBuffer.allocate(16).putLong(tableUuid.getMostSignificantBits())
                .putLong(tableUuid.getLeastSignificantBits()).array());
        frame(digest, root);
        digest.update(ByteBuffer.allocate(8).putLong(beforeSnapshot).array());
        digest.update(ByteBuffer.allocate(8).putLong(targetSnapshot).array());
        for (var hash : new String[]{beforeHeadSha256, beforeMembershipSha256,
                targetHeadSha256, targetMembershipSha256, groupedSha256}) {
            digest.update(java.util.HexFormat.of().parseHex(hash));
        }
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    private static void frame(java.security.MessageDigest digest, String value) {
        var bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
        digest.update(bytes);
    }
}
