package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** Original SDK15 ordinary maintenance group identity in the existing immutable V300/V249 reference. */
@Internal
public record LanceOrdinaryRewriteGroup(String sourceManifestSha256, String planSha256, long ordinal,
        String sdkTaskSha256, String inventorySha256, int inputFiles, long inputBytes, long physicalRows,
        Profile profile, LanceCompactionAuthority.StageSource.BTreeContributor btreeContributor) {
    private static final String FORMAT = "lance-ordinary-sdk15-v1";
    private static final String INDEXED_FORMAT = "lance-indexed-btree-sdk15-v1";
    private static final int REFERENCE_FIELDS = 20;
    private static final int INDEXED_FIELDS = 23;
    private static final int REFERENCE_LIMIT = 1024;
    private static final long RANGE_BYTES = 8L * 1024 * 1024;
    private static final long DECODED_LIMIT = 64L * 1024 * 1024;
    private static final long ROW_LIMIT = 0xffff_ffffL;
    private static final long TRANSFER_BYTES = 2L * 64 * 1024;

    /** Finite original profile that actually maps to the same pinned SDK's typed ordinary options. */
    public record Profile(long rowBound, long metadataBytes, long decodedBytes, long targetRows,
            long rowsPerGroup, long maxFileBytes, long minFileBytes, long batchRows, long ioBufferBytes,
            long dataCacheBytes, long maxSourceFragments, long maxSourceRows, long maxSourceBytes,
            int deletionThresholdBits) {
        public Profile {
            requireRows(rowBound, targetRows, rowsPerGroup, batchRows, maxSourceRows);
            requireMemory(metadataBytes, decodedBytes, ioBufferBytes, dataCacheBytes);
            if (maxSourceFragments <= 0 || maxSourceFragments > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS
                    || maxFileBytes <= 0 || minFileBytes < 0 || minFileBytes > maxFileBytes || maxSourceBytes <= 0
                    || !Float.isFinite(Float.intBitsToFloat(deletionThresholdBits))) {
                throw new IllegalArgumentException("Invalid original bounded ordinary SDK rewrite profile");
            }
        }

        private static void requireRows(long bound, long... values) {
            if (bound <= 0 || bound > ROW_LIMIT) throw new IllegalArgumentException("Invalid original row bound");
            for (long rows : values) {
                if (rows <= 0 || rows > bound) throw new IllegalArgumentException("Original SDK row bound exceeded");
            }
        }

        private static void requireMemory(long metadata, long decoded, long io, long cache) {
            if (metadata <= 0 || metadata > DECODED_LIMIT || decoded <= 0 || decoded > DECODED_LIMIT
                    || io <= 0 || cache <= 0 || io > decoded || cache > decoded - io) {
                throw new IllegalArgumentException("Original ordinary SDK memory bound exceeded");
            }
        }

        /** Host retained read window and transfer window coexist with SDK metadata/decoding. */
        public long nativeBytes() {
            return Math.addExact(Math.addExact(metadataBytes, decodedBytes), RANGE_BYTES + TRANSFER_BYTES);
        }

        String reference() {
            return rowBound + ":" + metadataBytes + ":" + decodedBytes + ":" + targetRows + ":" + rowsPerGroup
                    + ":" + maxFileBytes + ":" + minFileBytes + ":" + batchRows + ":" + ioBufferBytes + ":"
                    + dataCacheBytes + ":" + maxSourceFragments + ":" + maxSourceRows + ":" + maxSourceBytes
                    + ":" + Integer.toUnsignedString(deletionThresholdBits);
        }
    }

    /** Freeze an ordinary group with no index contributor. */
    public LanceOrdinaryRewriteGroup(String sourceManifestSha256, String planSha256, long ordinal,
            String sdkTaskSha256, String inventorySha256, int inputFiles, long inputBytes, long physicalRows,
            Profile profile) {
        this(sourceManifestSha256, planSha256, ordinal, sdkTaskSha256, inventorySha256,
                inputFiles, inputBytes, physicalRows, profile, null);
    }

    public LanceOrdinaryRewriteGroup {
        Sha256Digests.requireSha256(sourceManifestSha256, "original source manifest");
        Sha256Digests.requireSha256(planSha256, "original SDK plan");
        Sha256Digests.requireSha256(sdkTaskSha256, "original SDK task");
        Sha256Digests.requireSha256(inventorySha256, "original data inventory");
        Objects.requireNonNull(profile);
        if (ordinal < 0 || inputFiles <= 0 || inputBytes <= 0 || physicalRows <= 0
                || physicalRows > profile.rowBound() || inputBytes > profile.maxSourceBytes()) {
            throw new IllegalArgumentException("Invalid original ordinary SDK rewrite group");
        }
    }

    /** Complete canonical source and SDK options for this original durable group. */
    public String inputReference() {
        String header = btreeContributor == null ? FORMAT : INDEXED_FORMAT;
        String common = header + ":" + sourceManifestSha256 + ":" + planSha256 + ":" + ordinal + ":" + sdkTaskSha256
                + ":" + physicalRows + ":" + profile.reference();
        return btreeContributor == null ? common : common + ":" + btreeContributor.segment() + ":"
                + btreeContributor.fieldId() + ":" + btreeContributor.membershipSha256();
    }

    /** Decode only the already frozen ordinary group and its actual original options, never current defaults. */
    public static LanceOrdinaryRewriteGroup fromAttempt(CompactionStage.Attempt attempt) {
        return decode(attempt, false);
    }

    /** The prefix selects a typed decoder only; the exact stage identity must still be authenticated. */
    public static boolean isRecordedBTree(CompactionStage.Attempt attempt) {
        return attempt.group().inputReference().startsWith(INDEXED_FORMAT + ":");
    }

    /** Recorded maintenance reopen can decode an indexed shape, without imparting Worker rights. */
    public static LanceOrdinaryRewriteGroup fromRecordedAttempt(CompactionStage.Attempt attempt) {
        return decode(attempt, true);
    }

    private static LanceOrdinaryRewriteGroup decode(CompactionStage.Attempt attempt, boolean indexedAllowed) {
        var group = attempt.group();
        String reference = group.inputReference();
        if (reference.length() > REFERENCE_LIMIT) {
            throw new IllegalArgumentException("Original SDK rewrite reference exceeds its bound");
        }
        String[] parts = reference.split(":", -1);
        boolean indexed = indexedAllowed && parts.length == INDEXED_FIELDS && INDEXED_FORMAT.equals(parts[0]);
        if (!indexed && (parts.length != REFERENCE_FIELDS || !FORMAT.equals(parts[0]))) {
            throw new IllegalArgumentException("Original ordinary SDK rewrite reference is not supported");
        }
        var btree = indexed ? new LanceCompactionAuthority.StageSource.BTreeContributor(
                UUID.fromString(parts[REFERENCE_FIELDS]), Integer.parseInt(parts[REFERENCE_FIELDS + 1]),
                parts[REFERENCE_FIELDS + 2]) : null;
        int position = 6;
        var profile = new Profile(number(parts[position++]), number(parts[position++]), number(parts[position++]),
                number(parts[position++]), number(parts[position++]), number(parts[position++]),
                number(parts[position++]), number(parts[position++]), number(parts[position++]),
                number(parts[position++]), number(parts[position++]), number(parts[position++]),
                number(parts[position++]), Integer.parseUnsignedInt(parts[position]));
        var original = new LanceOrdinaryRewriteGroup(parts[1], parts[2], number(parts[3]), parts[4],
                group.inputInventorySha256(), group.inputFiles(), group.inputBytes(), number(parts[5]), profile, btree);
        if (!attempt.plan().fingerprint().equals(original.planSha256()) || original.ordinal() != group.ordinal()
                || !original.inputReference().equals(reference)) {
            throw new IllegalArgumentException("Original ordinary SDK group differs from its frozen plan");
        }
        return original;
    }

    private static long number(String text) { return Long.parseLong(text); }

    /** Requires the original source and existing complete Worker resource grant. */
    public void requireOriginal(LanceCompactionAuthority.StageSource original, CompactionStage.Attempt attempt,
            StageResourceGrant grant) {
        var accepted = original.accepted();
        var budget = attempt.plan().budget();
        String manifest = HexFormat.of().formatHex(accepted.getManifestSha256().getDigest().toByteArray());
        if (!sourceManifestSha256.equals(manifest)
                || !Objects.equals(btreeContributor, original.btreeContributor().orElse(null))
                || !equals(fromRecordedAttempt(attempt)) || profile.nativeBytes() > grant.getNativeMemoryBytes()
                || grant.getObjectStoreReadBytes() < inputBytes
                || budget.maxOutputBytesPerGroup() > grant.getObjectStoreReadBytes() - inputBytes
                || grant.getCpuSlots() < 1
                || profile.maxFileBytes() > budget.maxOutputBytesPerGroup()
                || budget.maxOutputBytesPerGroup() > grant.getSpillBytes()
                || budget.maxOutputBytesPerGroup() > grant.getObjectStoreWriteBytes()) {
            throw new IllegalArgumentException("Original ordinary SDK rewrite exceeds its original source or grant");
        }
    }
}
