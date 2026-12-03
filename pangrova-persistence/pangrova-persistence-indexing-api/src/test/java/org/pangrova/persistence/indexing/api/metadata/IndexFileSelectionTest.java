package org.pangrova.persistence.indexing.api.metadata;

import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.pangrova.indexing.api.enums.IndexType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexFileSelectionTest {

    @Test
    void requiresExactGenerationOpaqueSnapshotSourceAndScalarType() {
        var selection = new IndexFileSelection(7, "snapshot-A9", "selected-a", IndexType.BTREE);
        assertThat(selection.matchesQualifiedPublication(7, "snapshot-A9", "selected-a", "BTREE")).isTrue();
        assertThat(selection.matchesQualifiedPublication(6, "snapshot-A9", "selected-a", "BTREE")).isFalse();
        assertThat(selection.matchesQualifiedPublication(7, "snapshot-A10", "selected-a", "BTREE")).isFalse();
        assertThat(selection.matchesQualifiedPublication(7, "snapshot-A9", "selected-b", "BTREE")).isFalse();
        assertThat(selection.matchesQualifiedPublication(7, "snapshot-A9", "selected-a", "HASH")).isFalse();
    }

    @Test
    void exactScalarEnvelopeRequiresEveryCanonicalField() {
        var current = IndexGenerationFormat.currentScalar();
        assertThat(current.isExactScalar(IndexType.BTREE, "BTREE")).isTrue();
        assertThat(current.isExactScalar(IndexType.VECTOR, "VECTOR")).isFalse();
        assertThat(current.isExactScalar(IndexType.BTREE, "HASH")).isFalse();
        var otherFormats = java.util.List.of(
                new IndexGenerationFormat("other-envelope", current.majorVersion(), current.minorVersion(),
                        current.schemaSha256(), current.writerBuildId()),
                new IndexGenerationFormat(current.formatId(), current.majorVersion() + 1, current.minorVersion(),
                        current.schemaSha256(), current.writerBuildId()),
                new IndexGenerationFormat(current.formatId(), current.majorVersion(), current.minorVersion() + 1,
                        current.schemaSha256(), current.writerBuildId()),
                new IndexGenerationFormat(current.formatId(), current.majorVersion(), current.minorVersion(),
                        "b".repeat(64), current.writerBuildId()),
                new IndexGenerationFormat(current.formatId(), current.majorVersion(), current.minorVersion(),
                        current.schemaSha256(), "unqualified-writer"));
        assertThat(otherFormats).allMatch(format -> !format.isExactScalar(IndexType.BTREE, "BTREE"));
        assertThat(IndexGenerationFormat.matchesCurrentScalar(IndexType.BTREE, "BTREE", null,
                0, 0, null, null)).isFalse();
    }

    @Test
    void incompleteSelectionIsNotRepresentable() {
        assertThatThrownBy(() -> new IndexFileSelection(-1, "snapshot", "source", IndexType.BTREE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, "", "source", IndexType.BTREE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, null, "source", IndexType.BTREE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, "snapshot", " ", IndexType.BTREE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, "snapshot", null, IndexType.BTREE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, "snapshot", "source", null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IndexFileSelection(0, "snapshot", "source", IndexType.VECTOR))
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
