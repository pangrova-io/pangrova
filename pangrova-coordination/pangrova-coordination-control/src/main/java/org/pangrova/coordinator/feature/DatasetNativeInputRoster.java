package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Exact small-cohort input proof from the original Stage and generated-value owners.
 * This verifier consumes only observations from a separately authorized and fenced
 * Worker read of the admitted immutable artifacts, not a recipe or application report.
 * It is not itself permission to fetch those artifacts or publish a derived Dataset.
 */
final class DatasetNativeInputRoster {
    static final int MAX_ROWS = GeneratedInputWitnessReadContract.MAX_ROWS;
    // First exact proof cohort is intentionally bounded independently of normal query reads.
    static final long MAX_READ_BYTES = GeneratedInputWitnessReadContract.MAX_READ_BYTES;

    private DatasetNativeInputRoster() {}

    record ObservedRow(long ordinal, long physicalPosition, String inputSha256, boolean valuePresent) {
        ObservedRow {
            if (ordinal < 0 || physicalPosition < 0 || !exactDigest(inputSha256) || !valuePresent) {
                throw invalid("Native input row requires a present exact input and vector");
            }
        }
    }

    /** Both descriptors identify the actual complete objects consumed by the original Worker. */
    record ObservedSource(ArtifactObject values, ArtifactObject locators, List<ObservedRow> rows) {
        ObservedSource {
            Objects.requireNonNull(values);
            Objects.requireNonNull(locators);
            if (rows == null || rows.isEmpty() || rows.size() > MAX_ROWS) {
                throw invalid("Native selected input rows exceed the exact proof bound");
            }
            rows = List.copyOf(rows);
        }
    }

    record BoundRow(String memberId, String sourceObjectId, long ordinal, long physicalPosition,
            String inputSha256) {}

    /** Stable under independently returned source ordering, bound to immutable original source and media roots. */
    record BoundRoster(String stageRootSha256, String generationManifestSha256, String sha256,
            List<BoundRow> rows) {
        BoundRoster {
            rows = List.copyOf(rows);
        }
    }

    static BoundRoster verify(DatasetExternalMediaManifest root, DatasetMediaSliceDigests stage,
            ArtifactBinding original, List<ObservedSource> observed) {
        Objects.requireNonNull(root);
        Objects.requireNonNull(stage);
        Objects.requireNonNull(original);
        if (root.members().isEmpty() || root.members().size() > MAX_ROWS || observed == null
                || observed.isEmpty() || observed.size() > MAX_ROWS
                || original.getSplitObjectsCount() > 2 * MAX_ROWS) {
            throw invalid("Native input roster exceeds the exact proof bound");
        }
        var prepared = prepare(original);
        // This initial cohort deliberately accepts only distinct selected content.
        // Equal bytes under different Stage members cannot establish member identity.
        stage.requireDistinct(root);
        var byDigest = new HashMap<String, String>();
        stage.verifiedRoster(root).forEach((member, digest) -> byDigest.put(digest, member));
        var pairs = new HashMap<>(prepared.pairs());
        var rowsByMember = new HashMap<String, BoundRow>();
        for (var source : observed) {
            var pair = pairs.remove(source.values().getSourceObjectId());
            if (pair == null || !pair.values().equals(source.values()) || !pair.locators().equals(source.locators())
                    || source.rows().size() != pair.values().getRowCount()) {
                throw invalid("Native input observations differ from original immutable artifact pair");
            }
            bindRows(source, byDigest, rowsByMember);
        }
        if (!pairs.isEmpty() || !byDigest.isEmpty() || rowsByMember.size() != root.members().size()) {
            throw invalid("Native input roster is incomplete for its original source and Stage root");
        }
        return canonicalRoster(root, original, rowsByMember);
    }

    static GeneratedInputWitnessReadContract.Prepared prepare(ArtifactBinding original) {
        return GeneratedInputWitnessReadContract.prepare(original);
    }

    private static void bindRows(ObservedSource source, Map<String, String> byDigest,
            Map<String, BoundRow> rowsByMember) {
        var positions = new HashSet<Long>();
        for (int ordinal = 0; ordinal < source.rows().size(); ordinal++) {
            var row = source.rows().get(ordinal);
            var member = byDigest.remove(row.inputSha256());
            if (row.ordinal() != ordinal || !positions.add(row.physicalPosition()) || member == null) {
                throw invalid("Native input row has wrong ordinal, duplicate locator or unmatched Stage bytes");
            }
            rowsByMember.put(member, new BoundRow(member, source.values().getSourceObjectId(),
                    row.ordinal(), row.physicalPosition(), row.inputSha256()));
        }
    }

    private static BoundRoster canonicalRoster(DatasetExternalMediaManifest root, ArtifactBinding original,
            Map<String, BoundRow> rowsByMember) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "native-generated-input-roster-v1");
        Sha256Digests.updateUtf8Frame(digest, root.sha256());
        Sha256Digests.updateUtf8Frame(digest, original.getArtifactId());
        Sha256Digests.updateUtf8Frame(digest, original.getGeneration());
        Sha256Digests.updateUtf8Frame(digest, original.getSourceId());
        Sha256Digests.updateUtf8Frame(digest, original.getSourceSnapshot());
        Sha256Digests.updateUtf8Frame(digest, original.getReadEpoch());
        var ordered = new ArrayList<BoundRow>();
        for (var member : root.members()) {
            var row = Objects.requireNonNull(rowsByMember.get(member.memberId()));
            ordered.add(row);
            Sha256Digests.updateUtf8Frame(digest, member.memberId());
            Sha256Digests.updateUtf8Frame(digest, Long.toString(member.offset()));
            Sha256Digests.updateUtf8Frame(digest, Long.toString(member.length()));
            Sha256Digests.updateUtf8Frame(digest, row.sourceObjectId());
            Sha256Digests.updateUtf8Frame(digest, Long.toString(row.ordinal()));
            Sha256Digests.updateUtf8Frame(digest, Long.toString(row.physicalPosition()));
            Sha256Digests.updateUtf8Frame(digest, row.inputSha256());
        }
        return new BoundRoster(root.sha256(), original.getReadEpoch(), HexFormat.of().formatHex(digest.digest()),
                ordered);
    }

    private static boolean exactDigest(String value) {
        return value != null && value.matches("[0-9a-f]{64}");
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }

}
