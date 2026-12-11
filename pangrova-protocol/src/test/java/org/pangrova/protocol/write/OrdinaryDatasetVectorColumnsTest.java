package org.pangrova.protocol.write;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.connector.api.metadata.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.types.VectorType;
import org.pangrova.types.ArrayType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;
import org.pangrova.types.primitive.BigIntType;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;

class OrdinaryDatasetVectorColumnsTest {
    @Test void originalTypedOrdinalsKeepFloatAndDoubleIndependentOfOrdinaryArrays() {
        var declared = List.of(
                new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT, OptionalInt.empty(), BigIntType.INSTANCE),
                new ConnectorTableMetadata.Column("embedding", PangrovaType.VECTOR, OptionalInt.empty(),
                        new VectorType(4, VectorElementType.FLOAT)),
                new ConnectorTableMetadata.Column("array", PangrovaType.ARRAY, OptionalInt.empty(),
                        new ArrayType(BigIntType.INSTANCE)),
                new ConnectorTableMetadata.Column("features", PangrovaType.VECTOR, OptionalInt.empty(),
                        new VectorType(8, VectorElementType.DOUBLE)));
        var qualified = new Original(declared, NativeDatasetSchemaProfile.ORDINARY_VECTOR);
        var encoded = OrdinaryDatasetVectorColumns.encode(qualified);
        assertThat(encoded).hasSize(2);
        assertThat(encoded.get(0).getColumnOrdinal()).isOne();
        assertThat(encoded.get(0).getType()).isEqualTo(VectorLogicalType.create(4));
        assertThat(encoded.get(1).getColumnOrdinal()).isEqualTo(3);
        assertThat(encoded.get(1).getType()).isEqualTo(VectorLogicalType.create(8, VectorLogicalType.FLOAT64, true, false));
        assertThat(OrdinaryDatasetVectorColumns.encode(new Original(declared, NativeDatasetSchemaProfile.STANDARD)))
                .isEmpty();
    }

    private record Original(List<ConnectorTableMetadata.Column> nativeDatasetFileColumns,
            NativeDatasetSchemaProfile nativeDatasetSchemaProfile) implements ConnectorOutputTableHandle {
        @Override public Optional<NativeDatasetFileLimits> nativeDatasetFileLimits() {
            return Optional.of(new NativeDatasetFileLimits(1_048_576, 1_048_576, 32_768, 1));
        }
        @Override public Optional<NativeWriteAllocation> nativeWriteAllocation() {
            return Optional.of(new NativeWriteAllocation("s3://bucket/lake/table.lance", NativeWriteOperation.CREATE,
                    0, new byte[32], "original-write", "_pangrova/write-staging/original-write", "original-generation",
                    nativeDatasetFileColumns.stream().map(ConnectorTableMetadata.Column::name).toList()));
        }
    }
}
