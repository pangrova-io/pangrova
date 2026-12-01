package org.pangrova.persistence.indexing.api.metadata;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexFileSelectionTest {

    @Test
    void requiresExactGenerationOpaqueSnapshotSourceAndCurrentWriter() {
        var selection = new IndexFileSelection(7, "snapshot-A9", "selected-a");
        String currentWriter = IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER;
        assertThat(selection.matchesPublication(7, "snapshot-A9", "selected-a", currentWriter)).isTrue();
        assertThat(selection.matchesPublication(6, "snapshot-A9", "selected-a", currentWriter)).isFalse();
        assertThat(selection.matchesPublication(7, "snapshot-A10", "selected-a", currentWriter)).isFalse();
        assertThat(selection.matchesPublication(7, "snapshot-A9", "selected-b", currentWriter)).isFalse();
        assertThat(selection.matchesPublication(7, "snapshot-A9", "selected-a", "unqualified-writer")).isFalse();
    }

    @Test
    void incompleteSelectionIsNotRepresentable() {
        assertThatThrownBy(() -> new IndexFileSelection(-1, "snapshot", "source"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, "", "source"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, null, "source"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, "snapshot", " "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, "snapshot", null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void validatesStrongArtifactIdentity() {
        assertThatThrownBy(() -> new IndexFileMapping(
                "idx", "data", "artifact", 1, 10, "crc32",
                1, "snapshot", 0, Instant.EPOCH, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("SHA-256");
    }
}
