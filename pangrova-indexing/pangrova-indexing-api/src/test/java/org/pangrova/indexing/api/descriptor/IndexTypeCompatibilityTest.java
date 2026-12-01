package org.pangrova.indexing.api.descriptor;

import org.junit.jupiter.api.Test;
import org.pangrova.indexing.api.enums.IndexType;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class IndexTypeCompatibilityTest {
    @Test
    void decimalRequiresAnExactQualifiedScalarKeyStrategy() {
        for (var type : List.of(IndexType.BTREE, IndexType.BLOOM_FILTER, IndexType.HASH, IndexType.BITMAP)) {
            assertThat(IndexTypeCompatibility.isCompatible(type, "DECIMAL(38,10)")).as(type.name()).isTrue();
        }
        for (var type : List.of(IndexType.SPARSE, IndexType.R_TREE, IndexType.GIN)) {
            assertThat(IndexTypeCompatibility.isCompatible(type, "DECIMAL(38,10)")).as(type.name()).isFalse();
        }
    }

    @Test
    void unqualifiedScalarRepresentationsAreNotAdvertisedAndNativeTypesRemainUnchanged() {
        for (var type : List.of(IndexType.BTREE, IndexType.BLOOM_FILTER, IndexType.HASH, IndexType.BITMAP)) {
            for (var value : List.of("DATE", "TIMESTAMP", "TIME", "VARBINARY", "BINARY", "ARRAY")) {
                assertThat(IndexTypeCompatibility.isCompatible(type, value)).as(type.name() + "/" + value).isFalse();
            }
        }
        assertThat(IndexTypeCompatibility.isCompatible(IndexType.GIN, "ARRAY")).isFalse();
        assertThat(IndexTypeCompatibility.isCompatible(IndexType.BITMAP, "BOOLEAN")).isFalse();
        assertThat(IndexTypeCompatibility.isCompatible(IndexType.BLOOM_FILTER, "BOOLEAN")).isTrue();
        assertThat(IndexTypeCompatibility.isCompatible(IndexType.HASH, "BOOLEAN")).isTrue();
        assertThat(IndexTypeCompatibility.isCompatible(IndexType.BTREE, "BIGINT")).isTrue();
        assertThat(IndexTypeCompatibility.isCompatible(IndexType.BTREE, "VARCHAR(100)")).isTrue();
        assertThat(IndexTypeCompatibility.isCompatible(IndexType.VECTOR, "VECTOR")).isTrue();
        assertThat(IndexTypeCompatibility.isCompatible(IndexType.INVERTED, "VARCHAR")).isTrue();
    }
}
