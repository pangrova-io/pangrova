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

    @Test
    void overlappingReviewedCohortBlocksDistinctObjectsEvenWhenBusinessGroupsAreIndependent() {
        var members = List.of(new Member("one", "a".repeat(64), 0, 3), new Member("two", "b".repeat(64), 0, 3),
                new Member("three", "c".repeat(64), 0, 3));
        var assignment = List.of(new Assignment("one", "road-a", Split.TRAIN),
                new Assignment("two", "road-b", Split.TRAIN), new Assignment("three", "road-c", Split.TEST));
        var first = new FrozenMediaQualityGate.Cohort("document", FrozenMediaQualityGate.CohortKind.DOCUMENT,
                "7".repeat(64), List.of("one", "two"));
        var second = new FrozenMediaQualityGate.Cohort("dups", FrozenMediaQualityGate.CohortKind.REVIEWED_NEAR_DUPLICATE,
                "8".repeat(64), List.of("two", "three"));
        var good = new Policy("v2", List.of(AllowedUse.TRAINING), Map.of(Split.TRAIN, 2, Split.TEST, 1),
                assignment, List.of(first));
        assertThat(FrozenMediaQualityGate.evaluate("b".repeat(64), "c".repeat(64), "d".repeat(64), good, members)
                .allowsPublication()).isTrue();
        var bad = new Policy("v2", good.allowedUses(), good.minimumCounts(), assignment, List.of(first, second));
        assertThat(FrozenMediaQualityGate.evaluate("b".repeat(64), "c".repeat(64), "d".repeat(64), bad, members)
                .violations()).containsExactly(Violation.CROSS_SPLIT_COHORT);
        var foreign = new FrozenMediaQualityGate.Cohort("foreign", FrozenMediaQualityGate.CohortKind.DRIVE,
                "9".repeat(64), List.of("one", "different-candidate"));
        assertThatThrownBy(() -> FrozenMediaQualityGate.requireExactRoster(
                new Policy("v2", good.allowedUses(), good.minimumCounts(), assignment, List.of(foreign)),
                java.util.Set.of("one", "two", "three"))).hasMessageContaining("original frozen roster");
    }

    @Test
    void exactQualityCoversMoreThan128PublishedMembersWithoutChangingTheCohortBound() {
        var assignments = java.util.stream.IntStream.range(0, 129)
                .mapToObj(index -> new Assignment("clip-" + index, "trajectory", Split.TRAIN)).toList();
        var rows = java.util.stream.IntStream.range(0, 129)
                .mapToObj(index -> new Member("clip-" + index, "a".repeat(64), index, 1)).toList();
        var policy = new Policy("v1", List.of(AllowedUse.TRAINING), Map.of(Split.TRAIN, 129), assignments);
        var result = FrozenMediaQualityGate.evaluate("b".repeat(64), "c".repeat(64), "d".repeat(64), policy, rows);
        assertThat(result.allowsPublication()).isTrue();
        assertThat(result.splitCounts()).containsEntry(Split.TRAIN, 129);
        assertThatThrownBy(() -> new FrozenMediaQualityGate.Cohort(
                "too-large", FrozenMediaQualityGate.CohortKind.DOCUMENT, "e".repeat(64),
                assignments.stream().map(Assignment::memberId).toList())).isInstanceOf(IllegalArgumentException.class);
    }

    private static Policy policy(String groupOne, String groupTwo) {
        return new Policy("v1", List.of(AllowedUse.TRAINING), Map.of(Split.TRAIN, 1, Split.TEST, 1),
                List.of(new Assignment("one", groupOne, Split.TRAIN), new Assignment("two", groupTwo, Split.TEST)));
    }
}
