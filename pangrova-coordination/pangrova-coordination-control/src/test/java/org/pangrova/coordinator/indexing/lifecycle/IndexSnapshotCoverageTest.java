package org.pangrova.coordinator.indexing.lifecycle;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotFileDelta;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexSnapshotCoverageTest {
    @Test
    void allFourFileDeltaMasksAgreeWithAnIndependentMembershipOracle() {
        for (int base = 0; base < 16; base++) {
            for (int target = 0; target < 16; target++) {
                var coverage = new IndexSnapshotCoverage(files(target), Set.copyOf(paths(base)));
                for (int remove = 0; remove < 16; remove++) {
                    for (int add = 0; add < 16; add++) {
                        // Every removal must consume a base file, every addition must own a
                        // vacant slot, and the independently computed result must equal target.
                        int retained = base & ~remove;
                        boolean expected = (remove & ~base) == 0 && (add & retained) == 0 && (retained | add) == target;
                        assertThat(coverage.proves(new SnapshotFileDelta(files(add), paths(remove)))).isEqualTo(expected);
                    }
                }
            }
        }
    }

    @Test
    void completeCoverageRequiresExactMembershipNotOnlyAFullRatio() {
        var extra = new IndexSnapshotCoverage(files(1), Set.of("0", "1"));
        assertThat(extra.ratio()).isEqualTo(1.0);
        assertThat(extra.exact()).isFalse();
        assertThat(extra.replacement().removed()).containsExactlyInAnyOrder("0", "1");
        assertThat(new IndexSnapshotCoverage(files(1), Set.of("0")).exact()).isTrue();
    }

    @Test
    void samePathChangedFactsAreRemovedAndReaddedAndCannotBeForged() {
        var old = files(1).get(0);
        var changed = new SnapshotDataFile(old.path(), 9, 230, "parquet");
        var delta = SnapshotFileDelta.between(Map.of(old.path(), old), Map.of(changed.path(), changed));
        var target = new IndexSnapshotCoverage(List.of(changed), Set.of(old.path()));
        assertThat(delta.added()).containsExactly(changed);
        assertThat(delta.removed()).containsExactly(old.path());
        assertThat(target.proves(delta)).isTrue();
        assertThat(target.proves(new SnapshotFileDelta(List.of(old), List.of(old.path())))).isFalse();
        assertThatThrownBy(() -> new IndexSnapshotCoverage(List.of(old, changed), Set.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static List<String> paths(int mask) {
        return IntStream.range(0, 4).filter(i -> (mask & (1 << i)) != 0).mapToObj(Integer::toString).toList();
    }

    private static List<SnapshotDataFile> files(int mask) {
        return paths(mask).stream().map(path -> new SnapshotDataFile(path, 1, 4, "parquet")).toList();
    }
}
