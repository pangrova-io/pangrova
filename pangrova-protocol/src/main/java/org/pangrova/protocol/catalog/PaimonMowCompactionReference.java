package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;

import java.util.Optional;

/** Format-owned complete MOW bucket locator; its sealed original task supplies the actual admission. */
@Internal
public record PaimonMowCompactionReference(long snapshot, int bucket, int dataFiles, int physicalObjects,
        long bytes, String sdkDescriptorSha256, String memberSha256) {
    private static final String PREFIX = "paimon-fixed-mow-group-v1:";

    public PaimonMowCompactionReference {
        if (snapshot <= 0 || bucket < 0 || dataFiles <= 0 || physicalObjects < dataFiles || bytes <= 0
                || !Sha256Digests.isSha256Hex(sdkDescriptorSha256) || !Sha256Digests.isSha256Hex(memberSha256)) {
            throw new IllegalArgumentException("Incomplete original MOW compaction group evidence");
        }
    }

    /** The canonical reference binds SDK metadata and each distinct immutable provider member. */
    public String wire() {
        return PREFIX + snapshot + ":" + bucket + ":" + dataFiles + ":" + physicalObjects + ":" + bytes
                + ":" + sdkDescriptorSha256 + ":" + memberSha256;
    }

    /** Canonical original group digest. */
    public String digest() { return Sha256Digests.sha256Hex(wire()); }

    /** The first original MOW stage cohort owns one fixed unpartitioned Parquet bucket. */
    public boolean ownsDataOutput(PaimonStagedObject.Plan plan, String uri) {
        String prefix = plan.root().scope().tableRoot() + "/bucket-" + bucket + "/";
        if (!uri.startsWith(prefix)) return false;
        String name = uri.substring(prefix.length());
        return !name.isEmpty() && !name.contains("/") && name.endsWith(".parquet");
    }

    /**
     * Returns the metadata remainder of this already qualified MOW attempt, or zero if none remains.
     * The existing Worker preflight reserves one pass each for SDK execution and independent readback.
     * Divide before multiplying to keep even a maximal original grant within long arithmetic.
     * This bound neither allocates a grant nor replaces accounting of actual provider ranges.
     */
    public static long metadataReadBytes(CompactionStage.Attempt attempt, long readBytes) {
        long input = attempt.group().inputBytes();
        long output = attempt.plan().budget().maxOutputBytesPerGroup();
        if (input > readBytes / 2 || output > (readBytes - 2 * input) / 2) return 0;
        return readBytes - 2 * input - 2 * output;
    }

    /** Interpret the original group only; this carries no storage or mutation permission. */
    public static Optional<PaimonMowCompactionReference> fromOriginalGroup(CompactionPlan.Group group) {
        String wire = group.inputReference();
        if (!wire.startsWith(PREFIX)) return Optional.empty();
        String[] fields = wire.substring(PREFIX.length()).split(":", -1);
        if (fields.length != 7 || wire.length() > 256) {
            throw new IllegalArgumentException("Unexpected MOW compaction reference shape");
        }
        var reference = new PaimonMowCompactionReference(Long.parseLong(fields[0]), Integer.parseInt(fields[1]),
                Integer.parseInt(fields[2]), Integer.parseInt(fields[3]), Long.parseLong(fields[4]),
                fields[5], fields[6]);
        if (!reference.wire().equals(wire) || !reference.digest().equals(group.inputInventorySha256())
                || group.scope().bucket().orElse(-1) != reference.bucket()
                || group.inputFiles() != reference.dataFiles() || group.inputBytes() != reference.bytes()) {
            throw new IllegalArgumentException("Original MOW compaction reference differs from its sealed group");
        }
        return Optional.of(reference);
    }
}
