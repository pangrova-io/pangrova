package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorResourceRequirement;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedExportPartitionBudgetTest {
    @Test
    void verifiedPairsPreserveTotalAndMaximumAcrossPagesAndRepeatedPublication() {
        var budget = budget();
        var local = artifact("local", false);
        var remote = artifact("remote", true);
        var first = budget.observe(local);
        first.accept("a", 80L);
        first.accept("b", 120L);
        first.accept("c", 50L);
        var second = budget.observe(remote);
        second.accept("c", 150L);
        second.accept("b", 20L);
        second.accept("a", 30L);
        var reuse = budget.observe(local);
        reuse.accept("a", 80L);
        reuse.accept("b", 120L);
        reuse.accept("c", 50L);
        var maxima = budget.finish(List.of(binding(local, 250), binding(remote, 200), binding(local, 250)));
        assertThat(maxima).isEqualTo(new GeneratedExportPartitionBudget.Maxima(250, 150, 450, 200));
    }

    @Test
    void duplicateUnknownMissingAndWrongTotalCannotQualify() {
        var local = artifact("local", false);
        var duplicate = budget().observe(local);
        duplicate.accept("a", 20L);
        assertThatThrownBy(() -> duplicate.accept("a", 20L)).isInstanceOf(IllegalArgumentException.class);
        var unknown = budget().observe(local);
        assertThatThrownBy(() -> unknown.accept("unknown", 20L)).isInstanceOf(IllegalArgumentException.class);
        var missing = budget();
        missing.observe(local).accept("a", 20L);
        assertThatThrownBy(() -> missing.finish(List.of(binding(local, 20))))
                .isInstanceOf(IllegalArgumentException.class);
        var wrong = budget();
        var observed = wrong.observe(local);
        observed.accept("a", 20L);
        observed.accept("b", 20L);
        observed.accept("c", 20L);
        assertThatThrownBy(() -> wrong.finish(List.of(binding(local, 61))))
                .isInstanceOf(IllegalArgumentException.class);
        var overflow = budget().observe(local);
        overflow.accept("a", Long.MAX_VALUE);
        assertThatThrownBy(() -> overflow.accept("b", 1L)).isInstanceOf(ArithmeticException.class);
    }

    private static GeneratedExportPartitionBudget budget() {
        return new GeneratedExportPartitionBudget(List.of(List.of(split("a"), split("b")), List.of(split("c"))));
    }

    private static GenerationSplit split(String id) {
        return GenerationSplit.of(id, id.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static ArtifactBinding artifact(String id, boolean remote) {
        var artifact = ArtifactBinding.newBuilder().setArtifactId(id).setGeneration("generation")
                .setSourceId("source").setSourceSnapshot("snapshot").setReadEpoch("a".repeat(64));
        if (remote) artifact.setOriginalGeneratedValuesStorage(ArtifactStorageAuthority.getDefaultInstance());
        return artifact.build();
    }

    private static OperatorBinding binding(ArtifactBinding artifact, long bytes) {
        return OperatorBinding.newBuilder().addArtifacts(artifact)
                .setResources(OperatorResourceRequirement.newBuilder().setObjectStoreReadBytes(bytes)).build();
    }
}
