package org.pangrova.connector.api.index;

import org.junit.jupiter.api.Test;
import org.pangrova.common.connector.SnapshotPinTags;

import static org.assertj.core.api.Assertions.assertThat;

class SnapshotPinOwnerTest {
    @Test
    void generatedValueAndDatasetRetainIndependentCanonicalOwners() {
        String identity = "a".repeat(64);
        var generated = SnapshotPinOwner.forGeneratedValueGeneration(identity);
        var dataset = SnapshotPinOwner.forTrainingDataset(identity);
        assertThat(generated.requireGeneratedValueGeneration()).isSameAs(generated);
        assertThat(generated.requireRetainedSourceOwner()).isSameAs(generated);
        assertThat(generated.id()).isEqualTo(SnapshotPinTags.generatedValueOwnerId(identity));
        assertThat(SnapshotPinOwner.fromId(generated.id())).isEqualTo(generated);
        assertThat(dataset.requireRetainedSourceOwner()).isSameAs(dataset);
        assertThat(generated.id()).isNotEqualTo(dataset.id());
        assertThat(dataset.isGeneratedValueGeneration()).isFalse();
        var ordinary = new SnapshotPinOwner("ordinary-index", 1, "first");
        assertThat(SnapshotPinOwner.fromId(ordinary.id())).isEqualTo(ordinary);
        assertThat(ordinary.isGeneratedValueGeneration()).isFalse();
    }
}
