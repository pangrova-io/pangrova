package org.pangrova.protocol.type;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.LogicalType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VectorLogicalTypeTest {

    @Test
    void storagePreservesDoubleAndBothNullabilityLevelsWithoutWeakeningAi() {
        var storage = VectorLogicalType.create(3, VectorLogicalType.FLOAT64, false, true);
        assertThat(VectorLogicalType.requireStorageDimension(storage)).isEqualTo(3);
        assertThat(storage.getCanonicalSql()).isEqualTo("VECTOR(3,DOUBLE)");
        assertThat(storage.getSubstraitType().getList().getNullability())
                .isEqualTo(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED);
        assertThat(storage.getSubstraitType().getList().getType().getFp64().getNullability())
                .isEqualTo(io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE);
        assertThatThrownBy(() -> VectorLogicalType.requireDimension(storage))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VectorLogicalType.requireDimension(
                VectorLogicalType.create(3, VectorLogicalType.FLOAT32, true, true)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void storageRejectsTamperedPrecisionDimensionAndNullability() {
        var storage = VectorLogicalType.create(9, VectorLogicalType.FLOAT64, true, true);
        assertThatThrownBy(() -> VectorLogicalType.requireStorageDimension(
                storage.toBuilder().setCanonicalSql("VECTOR(9)").build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VectorLogicalType.requireStorageDimension(storage.toBuilder()
                .setSubstraitType(storage.getSubstraitType().toBuilder().setList(
                        storage.getSubstraitType().getList().toBuilder()
                                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_UNSPECIFIED))).build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void roundTripsCanonicalDimensionAndPhysicalEncoding() {
        LogicalType type = VectorLogicalType.create(1_536);

        assertThat(VectorLogicalType.requireDimension(type)).isEqualTo(1_536);
        assertThat(type.getCanonicalSql()).isEqualTo("VECTOR(1536)");
        assertThat(type.getSubstraitType().hasList()).isTrue();
        assertThat(type.getSubstraitType().getList().getType().hasFp32()).isTrue();
    }

    @Test
    void rejectsUnboundedAndTamperedVectorContracts() {
        assertThatThrownBy(() -> VectorLogicalType.requireDimension(
                LogicalType.newBuilder().setCanonicalSql("VECTOR").build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VectorLogicalType.requireDimension(
                VectorLogicalType.create(384).toBuilder()
                        .setCanonicalSql("VECTOR(768)").build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsWideWireDimensionsAsInvalidDeclarationsBeforeNarrowing() throws Exception {
        var valid = VectorLogicalType.create(3);
        for (long dimension : new long[]{Long.MIN_VALUE, Integer.MIN_VALUE - 1L, -1, 0,
                65_536, Integer.MAX_VALUE + 1L, (1L << 32) + 3, Long.MAX_VALUE}) {
            var malformed = valid.toBuilder().setConstraints(0, valid.getConstraints(0).toBuilder()
                    .setIntegerValue(dimension)).build();
            var received = LogicalType.parseFrom(malformed.toByteArray());
            assertThatThrownBy(() -> VectorLogicalType.requireStorageDimension(received))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(Long.toString(dimension));
        }
        for (int dimension : new int[]{1, VectorLogicalType.MAX_DIMENSION}) {
            var boundary = VectorLogicalType.create(dimension, VectorLogicalType.FLOAT64, false, true);
            assertThat(VectorLogicalType.requireStorageDimension(boundary)).isEqualTo(dimension);
        }
    }

    @Test
    void rejectsDimensionsOutsideStorageContract() {
        assertThatThrownBy(() -> VectorLogicalType.create(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VectorLogicalType.create(65_536))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
