package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.junit.jupiter.api.Test;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LiveQueryRecoveryCheckpointTest {
    @Test
    void storedCheckpointIsCanonicalAndCannotBeConfusedWithAnotherFact() throws Exception {
        var fence = new SnapshotReadFence("lake.raw.source", 17, "original-publication",
                "1".repeat(64), "2".repeat(64));
        var frozen = new LiveQueryRecoveryCheckpoint(UUID.randomUUID(), 2, fence, "3".repeat(64), "4".repeat(64), 1, java.util.List.of(1));
        var bytes = frozen.encode();
        assertThat(LiveQueryRecoveryCheckpoint.decode(bytes)).isEqualTo(frozen);
        var prefixed = (" " + new String(bytes, StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> LiveQueryRecoveryCheckpoint.decode(prefixed))
                .hasMessageContaining("Noncanonical");
        assertThatThrownBy(() -> LiveQueryRecoveryCheckpoint.decode(new byte[65_537]))
                .hasMessageContaining("length");
    }

    @Test
    void replayRequiresIdenticalAcceptanceSourceVersionAndFreshPolicySnapshot() throws Exception {
        var source = "lake.raw.source";
        var fence = new SnapshotReadFence(source, 17, "original-publication", "1".repeat(64), "2".repeat(64));
        var graph = UnissuedQueryResultFrontierTest.frozenResult();
        var originalAdmission = UUID.randomUUID();
        var allowed = Map.of(source, PolicySnapshot.empty());
        var frozen = LiveQueryRecoveryCheckpoint.capture(originalAdmission, fence, graph, allowed);
        frozen.requireSameRead(originalAdmission, fence, graph, allowed);
        assertThat(frozen.resultProducers()).containsExactly(graph.transfers().get(0).upstreamStageId());
        assertThat(frozen.resultPartitions()).isOne();
        var newer = new SnapshotReadFence(source, 18, "newer-publication", "1".repeat(64), "2".repeat(64));
        assertThatThrownBy(() -> frozen.requireSameRead(originalAdmission, newer, graph, allowed))
                .hasMessageContaining("original protected plan");
        var filtered = new PolicySnapshot(Optional.of("value IS NOT NULL"), Map.of());
        assertThatThrownBy(() -> frozen.requireSameRead(originalAdmission, fence, graph, Map.of(source, filtered)))
                .hasMessageContaining("original protected plan");
        assertThatThrownBy(() -> frozen.requireSameRead(UUID.randomUUID(), fence, graph, allowed))
                .hasMessageContaining("original protected plan");
        assertThatThrownBy(() -> LiveQueryRecoveryCheckpoint.capture(originalAdmission, fence, graph,
                Map.of("unrelated.table", PolicySnapshot.empty())))
                .hasMessageContaining("exact policy observations");
    }

    @Test
    void policyFingerprintIgnoresMapOrderButNotFiltersMasksOrColumns() {
        var visible = new PolicySnapshot(Optional.empty(), Map.of("amount", Optional.empty()));
        var filtered = new PolicySnapshot(Optional.of("amount > 0"), visible.columnMasks());
        var masked = new PolicySnapshot(Optional.empty(), Map.of("amount", Optional.of("NULL")));
        var another = new PolicySnapshot(Optional.empty(), Map.of("label", Optional.empty()));
        var first = new LinkedHashMap<String, PolicySnapshot>();
        first.put("z", visible);
        first.put("a", filtered);
        var reversed = new LinkedHashMap<String, PolicySnapshot>();
        reversed.put("a", filtered);
        reversed.put("z", visible);
        var digest = LiveQueryRecoveryCheckpoint.policyFingerprint(first);

        assertThat(digest).isEqualTo(LiveQueryRecoveryCheckpoint.policyFingerprint(reversed));
        for (var replacement : java.util.List.of(filtered, masked, another)) {
            reversed.put("z", replacement);
            assertThat(LiveQueryRecoveryCheckpoint.policyFingerprint(reversed)).isNotEqualTo(digest);
        }
    }
}
