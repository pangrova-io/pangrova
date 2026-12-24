package org.pangrova.common.connector;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SnapshotPinTagsTest {
    @Test
    void trainingDatasetOwnerIdUsesOnlyTheOriginalNeutralTuple() {
        String digest = "a".repeat(64);
        var owner = SnapshotPinTags.trainingDatasetOwner(digest);
        assertThat(owner.indexId()).isEqualTo("training-dataset:" + digest);
        assertThat(owner.generation()).isZero();
        assertThat(owner.attemptId()).isEqualTo("dataset-v1");
        assertThat(SnapshotPinTags.requireTrainingDatasetOwnerId(
                owner.indexId() + ":generation:0:attempt:dataset-v1")).isEqualTo(owner);
        assertThatThrownBy(() -> SnapshotPinTags.requireTrainingDatasetOwnerId(
                owner.indexId() + ":generation:00:attempt:dataset-v1")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SnapshotPinTags.requireTrainingDatasetOwnerId(
                owner.indexId() + ":generation:0:attempt:ordinary")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void persistentNamesUseTheFullUtf8IdentityAndOpaqueSnapshot() {
        String prefix = "pangrova_index_5f39c6d9f5fd069a7d6a2a74e5d0a8d66d10bfb08cd1854110a4a0faad8f2bc1";
        assertThat(SnapshotPinTags.indexPrefix("索引/a")).isEqualTo(prefix);
        assertThat(SnapshotPinTags.forSnapshot("索引/a", 7, "attempt-1", "snapshot/opaque"))
                .isEqualTo(prefix + "_v3_7_617474656d70742d31_736e617073686f742f6f7061717565");
        assertThat(SnapshotPinTags.indexPrefix(" 索引/a")).isNotEqualTo(prefix);
        assertThat(SnapshotPinTags.decode(
                SnapshotPinTags.forSnapshot("索引/a", 7, "attempt-1", "snapshot/opaque"), "索引/a"))
                .isEqualTo(new SnapshotPinTags.DecodedSnapshotPin(7, "attempt-1", "snapshot/opaque"));
    }

    @Test
    void onlyCanonicalOwnerNamesCarryIdentity() {
        String prefix = SnapshotPinTags.indexPrefix("index-1");
        String current = prefix + "_v3_7_617474656d70742d31_3432";
        var expected = new SnapshotPinTags.DecodedSnapshotPin(7, "attempt-1", "42");
        assertThat(SnapshotPinTags.decode(current, "index-1")).isEqualTo(expected);
        assertThat(SnapshotPinTags.decodeAny(current)).isEqualTo(expected);
        assertThat(SnapshotPinTags.decode(current, "index-2")).isNull();
        for (String unknown : List.of(prefix, prefix + "_42", prefix + "_v2_7_YXR0ZW1wdC0x_NDI=",
                prefix + "_v2_7_617474656d70742d31_3432", prefix + "_v4_unsupported")) {
            assertThat(SnapshotPinTags.decode(unknown, "index-1")).isNull();
            assertThat(SnapshotPinTags.decodeAny(unknown)).isNull();
        }
        assertThatThrownBy(() -> SnapshotPinTags.decodeAny(prefix + "_v3_07_61_3432"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> SnapshotPinTags.decodeAny(prefix + "_v3_7_FF_3432"))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void reservedReferencesCoverUnknownAndCaseAliasedOwnersWithoutClaimingIdentity() {
        for (String name : List.of("pangrova_index_unknown", "PANGROVA_INDEX_unknown",
                "pangrova_materialization_a_42", "PANGROVA_MATERIALIZATION_a_42")) {
            assertThat(SnapshotPinTags.decodeAny(name)).isNull();
            assertThatIllegalArgumentException().isThrownBy(() -> SnapshotPinTags.requireOrdinaryReference(name));
        }
        SnapshotPinTags.requireOrdinaryReference("user_release");
        SnapshotPinTags.requireMaterializationTarget("pangrova_materialization_a_42", 42L);
        assertThatThrownBy(() -> SnapshotPinTags.requireMaterializationTarget("pangrova_materialization_a_42", 2L))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsAnAbsentIndexBeforeNamingAnySnapshot() {
        for (String id : new String[] {null, "", "  "}) {
            assertThatIllegalArgumentException().isThrownBy(() -> SnapshotPinTags.forSnapshot(id, 1, "attempt", "snapshot"))
                    .withMessage("Index ID is required for snapshot pinning");
        }
    }
}
