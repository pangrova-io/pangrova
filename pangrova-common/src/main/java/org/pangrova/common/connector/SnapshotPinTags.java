package org.pangrova.common.connector;

import org.pangrova.common.crypto.Sha256Digests;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

/** Canonical persistent owner tags shared by snapshot-retaining connectors. */
public final class SnapshotPinTags {
    public static final String PREFIX = "pangrova_index_";
    public static final String MATERIALIZATION_PREFIX = "pangrova_materialization_";
    public static final String GENERATED_VALUE_OWNER_PREFIX = "generated-value-generation:";
    private static final String VERSION = "_v3_";
    private static final String DATASET_OWNER_PREFIX = "training-dataset:";
    private static final String DATASET_OWNER_SUFFIX = ":generation:0:attempt:dataset-v1";
    private static final HexFormat HEX = HexFormat.of();

    private SnapshotPinTags() {}

    /** Keep even unknown encodings private on case-insensitive local filesystems. */
    public static boolean reservedReference(String name) {
        return name != null && (name.regionMatches(true, 0, PREFIX, 0, PREFIX.length())
                || name.regionMatches(true, 0, MATERIALIZATION_PREFIX, 0, MATERIALIZATION_PREFIX.length()));
    }

    /** User reference mutations cannot impersonate or detach a durable snapshot owner. */
    public static void requireOrdinaryReference(String name) {
        if (reservedReference(name)) {
            throw new IllegalArgumentException("Reference name is reserved for snapshot retention");
        }
    }

    /** A materialization name binds its selected snapshot, without identifying who may detach it. */
    public static void requireMaterializationTarget(String name, long snapshotId) {
        if (name.startsWith(MATERIALIZATION_PREFIX) && !name.endsWith("_" + snapshotId)) {
            throw new IllegalStateException("Materialization reference differs from its selected snapshot");
        }
    }

    /** The Dataset-specific original pin tuple, without a dependency on a connector implementation. */
    public record TrainingDatasetOwner(String indexId, int generation, String attemptId) {}

    /**
     * Derives the original immutable Dataset pin from its version digest.
     * @param versionDigest exact SHA-256 version digest
     * @return the owner tuple used by the owning connector to retain its snapshot
     * @throws IllegalArgumentException when the digest is malformed
     */
    public static TrainingDatasetOwner trainingDatasetOwner(String versionDigest) {
        if (!Sha256Digests.isSha256Hex(versionDigest)) {
            throw new IllegalArgumentException("Dataset snapshot pin requires its exact version digest");
        }
        return new TrainingDatasetOwner(DATASET_OWNER_PREFIX + versionDigest, 0, "dataset-v1");
    }

    /**
     * Parses the full persisted Dataset owner ID, rejecting other owner domains.
     * @param ownerId complete persisted Dataset pin owner ID
     * @return the matching immutable Dataset owner tuple
     * @throws IllegalArgumentException when the ID is malformed or owns another feature
     */
    public static TrainingDatasetOwner requireTrainingDatasetOwnerId(String ownerId) {
        if (ownerId == null || !ownerId.startsWith(DATASET_OWNER_PREFIX) || !ownerId.endsWith(DATASET_OWNER_SUFFIX)
                || ownerId.length() != DATASET_OWNER_PREFIX.length() + 64 + DATASET_OWNER_SUFFIX.length()) {
            throw new IllegalArgumentException("Expected a Training Dataset snapshot owner");
        }
        return trainingDatasetOwner(ownerId.substring(DATASET_OWNER_PREFIX.length(),
                ownerId.length() - DATASET_OWNER_SUFFIX.length()));
    }

    /** Canonical neutral tuple used only by the independent generated-value generation owner. */
    public static String generatedValueOwnerId(String identityDigest) {
        if (!Sha256Digests.isSha256Hex(identityDigest)) {
            throw new IllegalArgumentException("Generated value generation requires its exact owner digest");
        }
        return GENERATED_VALUE_OWNER_PREFIX + identityDigest + ":generation:0:attempt:generated-v1";
    }

    /** Returns the namespace for all snapshots held by this exact index identity. */
    public static String indexPrefix(String indexId) {
        if (indexId == null || indexId.isBlank()) {
            throw new IllegalArgumentException("Index ID is required for snapshot pinning");
        }
        return PREFIX + Sha256Digests.sha256Hex(indexId);
    }

    /** The single owner-tag representation uses delimiter-safe UTF-8 hex. */
    public static String forSnapshot(String indexId, int generation, String attemptId, String snapshotToken) {
        String index = indexPrefix(indexId);
        if (generation < 0 || attemptId == null || attemptId.isBlank()
                || snapshotToken == null || snapshotToken.isBlank()) {
            throw new IllegalArgumentException(
                    "Non-negative generation, attempt and snapshot token are required for snapshot pinning");
        }
        return index + VERSION + generation + "_" + encode(attemptId) + "_" + encode(snapshotToken);
    }

    /** Returns owner evidence only for a canonical tag in this exact index namespace. */
    public static DecodedSnapshotPin decode(String tag, String indexId) {
        if (tag == null || !tag.startsWith(indexPrefix(indexId) + VERSION)) {
            return null;
        }
        return decodeAny(tag);
    }

    /** Unknown encodings carry no owner evidence; malformed current tags fail closed. */
    public static DecodedSnapshotPin decodeAny(String tag) {
        int marker = PREFIX.length() + 64;
        if (tag == null || !tag.startsWith(PREFIX) || tag.length() <= marker
                || !tag.substring(PREFIX.length(), marker).matches("[0-9a-f]{64}")
                || !tag.startsWith(VERSION, marker)) {
            return null;
        }
        DecodedSnapshotPin decoded = parse(tag.substring(marker + VERSION.length()));
        if (decoded == null) {
            throw new IllegalStateException("Malformed or non-canonical Pangrova snapshot pin tag");
        }
        return decoded;
    }

    private static DecodedSnapshotPin parse(String payload) {
        String[] parts = payload.split("_", -1);
        if (parts.length != 3) {
            return null;
        }
        try {
            int generation = Integer.parseInt(parts[0]);
            String attemptId = decodeHex(parts[1]);
            String snapshotToken = decodeHex(parts[2]);
            if (generation < 0 || !Integer.toString(generation).equals(parts[0])
                    || attemptId.isBlank() || snapshotToken.isBlank()
                    || !encode(attemptId).equals(parts[1]) || !encode(snapshotToken).equals(parts[2])) {
                return null;
            }
            return new DecodedSnapshotPin(generation, attemptId, snapshotToken);
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }

    private static String encode(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (!new String(bytes, StandardCharsets.UTF_8).equals(value)) {
            throw new IllegalArgumentException("Snapshot pin components must be valid UTF-8");
        }
        return HEX.formatHex(bytes);
    }

    private static String decodeHex(String value) {
        return new String(HEX.parseHex(value), StandardCharsets.UTF_8);
    }

    public record DecodedSnapshotPin(int generation, String attemptId, String snapshotToken) {}
}
