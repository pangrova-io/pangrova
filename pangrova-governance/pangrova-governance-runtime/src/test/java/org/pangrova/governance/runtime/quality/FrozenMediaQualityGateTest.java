package org.pangrova.governance.runtime.quality;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.AllowedUse;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Assignment;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Member;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Policy;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Split;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Violation;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FrozenMediaQualityGateTest {
    @Test
    void identicalByteOffsetsInDifferentExactObjectsDoNotLeakAcrossSplits() {
        var members = List.of(new Member("one", "a".repeat(64), 0, 10),
                new Member("two", "a".repeat(64).substring(1) + "b", 0, 10));
        var result = FrozenMediaQualityGate.evaluate("b".repeat(64), "c".repeat(64), "d".repeat(64),
                policy("road-a", "road-b"), members);
        assertThat(result.allowsPublication()).isTrue();
    }

    @Test
    void adjacentDistinctWindowsMayBeAssignedAcrossSplitsWithoutALeak() {
        var input = List.of(new Member("one", "a".repeat(64), 0, 10), new Member("two", "a".repeat(64), 10, 1));
        var result = FrozenMediaQualityGate.evaluate("b".repeat(64), "c".repeat(64), "d".repeat(64),
                policy("road-a", "road-b"), input);
        assertThat(result.allowsPublication()).isTrue();
        assertThat(result.splitCounts()).containsEntry(Split.TRAIN, 1).containsEntry(Split.TEST, 1);
        var reshuffled = FrozenMediaQualityGate.evaluate("b".repeat(64), "c".repeat(64), "d".repeat(64),
                policy("road-a", "road-b"),
                List.of(input.get(1), input.get(0)));
        assertThat(reshuffled).isEqualTo(result);
    }

    @Test
    void exactDuplicatesCrossSplitGroupsAndOverlapsBlockTheWholeFrozenCandidate() {
        var inputs = List.of(new Member("one", "a".repeat(64), 0, 10), new Member("two", "a".repeat(64), 0, 10));
        var result = FrozenMediaQualityGate.evaluate("b".repeat(64), "c".repeat(64), "d".repeat(64),
                policy("same-road", "same-road"), inputs);
        assertThat(result.allowsPublication()).isFalse();
        assertThat(result.violations()).containsExactlyInAnyOrder(
                Violation.DUPLICATE_INTERVAL, Violation.CROSS_SPLIT_GROUP, Violation.CROSS_SPLIT_OVERLAP);
        assertThatThrownBy(() -> FrozenMediaQualityGate.evaluate("b".repeat(64), "c".repeat(64), "d".repeat(64),
                policy("road-a", "road-b"), inputs.subList(0, 1))).hasMessageContaining("frozen member");
    }

    @Test
    void emptyMediaAndAnUnmetRequiredSplitBothRejectPublication() {
        var policy = new Policy("v1", List.of(AllowedUse.TRAINING), Map.of(Split.TRAIN, 2),
                List.of(new Assignment("empty", "episode", Split.TRAIN)));
        var report = FrozenMediaQualityGate.evaluate("b".repeat(64), "c".repeat(64), "d".repeat(64), policy,
                List.of(new Member("empty", "a".repeat(64), 0, 0)));
        assertThat(report.violations()).containsExactlyInAnyOrder(Violation.EMPTY_MEDIA, Violation.SPLIT_BELOW_MINIMUM);
        assertThat(report.allowsPublication()).isFalse();
    }

    private static Policy policy(String groupOne, String groupTwo) {
        return new Policy("v1", List.of(AllowedUse.TRAINING), Map.of(Split.TRAIN, 1, Split.TEST, 1),
                List.of(new Assignment("one", groupOne, Split.TRAIN), new Assignment("two", groupTwo, Split.TEST)));
    }
}
