package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.catalog.enums.PaimonStagedObjectKind;

import java.util.Optional;
import java.util.UUID;

/** Original complete LOOKUP bucket bound to one retained publication; never grants stage permission. */
@Internal
public record PaimonLookupMorCompactionReference(long snapshot, UUID publicationRevision, int bucket, int dataFiles,
        int physicalObjects, long bytes, String sdkSha256, String memberSha256) {
    private static final int UUID_LENGTH = 36;
    private static final int MAX_REFERENCE_CHARS = 320;
    private static final int MAX_OUTPUT_NAME_CHARS = 100;
    private static final String PREFIX = "paimon-lookup-mor-group-v1:";

    public PaimonLookupMorCompactionReference {
        if (snapshot <= 0 || publicationRevision == null || bucket < 0 || dataFiles < 2
                || physicalObjects < dataFiles || bytes <= 0
                || !Sha256Digests.isSha256Hex(sdkSha256) || !Sha256Digests.isSha256Hex(memberSha256)) {
            throw new IllegalArgumentException("Incomplete original LOOKUP MOR group evidence");
        }
    }

    public String wire() {
        return PREFIX + snapshot + ":" + publicationRevision + ":" + bucket + ":" + dataFiles + ":"
                + physicalObjects + ":" + bytes + ":" + sdkSha256 + ":" + memberSha256;
    }

    public String digest() { return Sha256Digests.sha256Hex(wire()); }

    public enum OutputRole {
        DATA(PaimonStagedObjectKind.LOOKUP_DATA),
        CHANGELOG(PaimonStagedObjectKind.LOOKUP_CHANGELOG),
        DELETION_VECTOR(PaimonStagedObjectKind.LOOKUP_DELETION_VECTOR);

        private final PaimonStagedObjectKind slot;

        OutputRole(PaimonStagedObjectKind slot) { this.slot = slot; }
        public PaimonStagedObjectKind slot() { return slot; }

        /** Interpret only LOOKUP slot kinds; older reservation roles remain distinct. */
        public static Optional<OutputRole> fromSlot(PaimonStagedObjectKind slot) {
            return switch (slot) {
                case LOOKUP_DATA -> Optional.of(DATA);
                case LOOKUP_CHANGELOG -> Optional.of(CHANGELOG);
                case LOOKUP_DELETION_VECTOR -> Optional.of(DELETION_VECTOR);
                case ORDINARY, MOW_DELETION_VECTOR -> Optional.empty();
            };
        }
    }


    /** SDK names are an additional boundary; they do not replace finite slots or byte receipts. */
    public boolean ownsOutput(PaimonStagedObject.Plan plan, String uri, OutputRole role) {
        if (role == null || !publicationRevision.equals(plan.parentRevision())
                || snapshot != plan.parentSnapshot()) return false;
        String table = plan.root().scope().tableRoot();
        if (role == OutputRole.DELETION_VECTOR) return PaimonStagedObject.isMowIndexUri(plan, uri);
        String bucketPrefix = table + "/bucket-" + bucket + "/";
        if (!uri.startsWith(bucketPrefix)) return false;
        return validBucketMember(uri.substring(bucketPrefix.length()), role);
    }

    /** Determine an immutable slot kind solely within the same sealed group and publication. */
    public Optional<OutputRole> outputRole(PaimonStagedObject.Plan plan, String uri) {
        for (var role : OutputRole.values()) {
            if (ownsOutput(plan, uri, role)) return Optional.of(role);
        }
        return Optional.empty();
    }

    static boolean validBucketMember(String name, OutputRole role) {
        String prefix = role == OutputRole.DATA ? "data-" : "changelog-";
        return name.length() <= MAX_OUTPUT_NAME_CHARS && name.startsWith(prefix) && name.endsWith(".parquet")
                && immutableName(name.substring(prefix.length(), name.length() - ".parquet".length()));
    }

    private static boolean immutableName(String name) {
        int separator = name.lastIndexOf('-');
        if (separator != UUID_LENGTH) return false;
        try {
            String uuid = name.substring(0, separator);
            String counter = name.substring(separator + 1);
            int ordinal = Integer.parseInt(counter);
            return UUID.fromString(uuid).toString().equals(uuid)
                    && ordinal >= 0 && Integer.toString(ordinal).equals(counter);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    /** Existing stage grant covers a rewrite, logical verification and immutable output readback. */
    public static long metadataReadBytes(CompactionStage.Attempt attempt, long grant) {
        long input = attempt.group().inputBytes();
        long output = attempt.plan().budget().maxOutputBytesPerGroup();
        for (int pass = 0; pass < 2; pass++) {
            if (grant < input || grant - input < output) return 0;
            grant -= input + output;
        }
        return grant;
    }

    /** Decode only the canonical LOOKUP role and verify the original group inventory. */
    public static Optional<PaimonLookupMorCompactionReference> fromOriginalGroup(CompactionPlan.Group group) {
        String wire = group.inputReference();
        if (!wire.startsWith(PREFIX)) return Optional.empty();
        if (wire.length() > MAX_REFERENCE_CHARS) {
            throw new IllegalArgumentException("LOOKUP MOR reference exceeds the bound");
        }
        String[] fields = wire.substring(PREFIX.length()).split(":", -1);
        if (fields.length != 8) throw new IllegalArgumentException("Unexpected LOOKUP MOR reference shape");
        var reference = new PaimonLookupMorCompactionReference(Long.parseLong(fields[0]), UUID.fromString(fields[1]),
                Integer.parseInt(fields[2]), Integer.parseInt(fields[3]), Integer.parseInt(fields[4]),
                Long.parseLong(fields[5]), fields[6], fields[7]);
        if (!reference.wire().equals(wire) || !reference.digest().equals(group.inputInventorySha256())
                || group.scope().bucket().orElse(-1) != reference.bucket()
                || group.inputFiles() != reference.dataFiles() || group.inputBytes() != reference.bytes()) {
            throw new IllegalArgumentException("LOOKUP MOR reference differs from its original group");
        }
        return Optional.of(reference);
    }
}
