package org.pangrova.connector.api.index;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Objects;

/** Stable owner of one connector snapshot pin across submission and cleanup retries. */
@Experimental
public record SnapshotPinOwner(String indexId, int generation, String attemptId) {
    private static final String DATASET_PREFIX = "training-dataset:";
    private static final String MATERIALIZATION_PREFIX = "materialization-generation:";

    public SnapshotPinOwner {
        if (indexId == null || indexId.isBlank()) {
            throw new IllegalArgumentException("indexId must not be blank");
        }
        if (generation < 0) {
            throw new IllegalArgumentException("generation must be non-negative");
        }
        if (attemptId == null || attemptId.isBlank()) {
            throw new IllegalArgumentException("attemptId must not be blank");
        }
    }

    /**
     * A Training Dataset version owns its own connector hold, outside the index UUID namespace.
     * Its independent lifecycle ledger, not any index retirement, is the only release authority.
     * Preserve the existing on-disk pin encoding so connector-wide expiry still recognizes the hold.
     */
    public static SnapshotPinOwner forTrainingDataset(String versionDigest) {
        if (versionDigest == null || !versionDigest.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Training Dataset pin identity must be a SHA-256 digest");
        }
        return new SnapshotPinOwner(DATASET_PREFIX + versionDigest, 0, "dataset-v1");
    }

    /** Recognizes only the exact original Dataset member encoding. */
    public boolean isTrainingDataset() {
        if (!indexId.startsWith(DATASET_PREFIX)) return false;
        String digest = indexId.substring(DATASET_PREFIX.length());
        return org.pangrova.common.crypto.Sha256Digests.isSha256Hex(digest)
                && equals(forTrainingDataset(digest));
    }

    /** Requires the original Dataset member encoding before borrowing or releasing a retained snapshot. */
    public SnapshotPinOwner requireTrainingDataset() {
        if (!isTrainingDataset()) {
            throw new IllegalArgumentException("Expected a Training Dataset snapshot owner");
        }
        return this;
    }

    /** The original materialization generation holds its accepted output until its no-reader retirement. */
    public static SnapshotPinOwner forMaterializationGeneration(java.util.UUID generation, java.util.UUID attempt) {
        Objects.requireNonNull(generation);
        Objects.requireNonNull(attempt);
        return new SnapshotPinOwner(MATERIALIZATION_PREFIX + generation, 0, attempt.toString());
    }

    /** Requires the existing neutral pin tuple in its exact independent generation namespace. */
    public SnapshotPinOwner requireMaterializationGeneration() {
        if (!indexId.startsWith(MATERIALIZATION_PREFIX) || !equals(forMaterializationGeneration(
                java.util.UUID.fromString(indexId.substring(MATERIALIZATION_PREFIX.length())),
                java.util.UUID.fromString(attemptId)))) {
            throw new IllegalArgumentException("Expected a materialization generation snapshot owner");
        }
        return this;
    }

    /** Independent generated-value generation owner, never an index descriptor or integer generation. */
    public static SnapshotPinOwner forGeneratedValueGeneration(String identityDigest) {
        return fromId(org.pangrova.common.connector.SnapshotPinTags.generatedValueOwnerId(identityDigest));
    }

    /** Recognizes only the independently typed generated-value generation namespace. */
    public boolean isGeneratedValueGeneration() {
        String prefix = org.pangrova.common.connector.SnapshotPinTags.GENERATED_VALUE_OWNER_PREFIX;
        if (!indexId.startsWith(prefix)) return false;
        String digest = indexId.substring(prefix.length());
        return org.pangrova.common.crypto.Sha256Digests.isSha256Hex(digest)
                && equals(forGeneratedValueGeneration(digest));
    }

    /** Exact generated-value owner, never a Dataset or index owner alias. */
    public SnapshotPinOwner requireGeneratedValueGeneration() {
        if (!isGeneratedValueGeneration()) {
            throw new IllegalArgumentException("Expected a generated-value generation snapshot owner");
        }
        return this;
    }

    /** Existing non-index retained source accepts its two explicitly supported independent owners. */
    public SnapshotPinOwner requireRetainedSourceOwner() {
        if (indexId.startsWith(org.pangrova.common.connector.SnapshotPinTags.GENERATED_VALUE_OWNER_PREFIX)) {
            return requireGeneratedValueGeneration();
        }
        return requireTrainingDataset();
    }

    /** One exact, read-only range while the original query is live. */
    public static SnapshotPinOwner forBlobRead(String executionId) {
        if (executionId == null || executionId.isBlank()) throw new IllegalArgumentException("Missing query owner");
        return new SnapshotPinOwner("blob-read:" + executionId, 0, "window");
    }

    /** Original retained media input is held by its actual write execution until joined publication. */
    public static SnapshotPinOwner forOriginalRetainedMedia(String executionId) {
        if (executionId == null || executionId.isBlank()) {
            throw new IllegalArgumentException("Original retained media requires its write execution");
        }
        return new SnapshotPinOwner("original-blob-write:" + executionId, 0, "retained-media");
    }

    /** Returns the canonical durable identity used by the pin ledger and connector tags. */
    public String id() {
        return indexId + ":generation:" + generation + ":attempt:" + attemptId;
    }

    /** Parses a canonical owner identity without interpreting connector snapshot tokens. */
    public static SnapshotPinOwner fromId(String id) {
        Objects.requireNonNull(id, "id");
        String generationMarker = ":generation:";
        String attemptMarker = ":attempt:";
        int generationAt = id.indexOf(generationMarker);
        int attemptAt = id.indexOf(attemptMarker, generationAt + generationMarker.length());
        if (generationAt <= 0 || attemptAt <= generationAt + generationMarker.length()) {
            throw new IllegalArgumentException("Invalid snapshot pin owner identity");
        }
        try {
            return new SnapshotPinOwner(id.substring(0, generationAt),
                    Integer.parseInt(id.substring(generationAt + generationMarker.length(), attemptAt)),
                    id.substring(attemptAt + attemptMarker.length()));
        } catch (NumberFormatException invalid) {
            throw new IllegalArgumentException("Invalid snapshot pin owner generation", invalid);
        }
    }
}
