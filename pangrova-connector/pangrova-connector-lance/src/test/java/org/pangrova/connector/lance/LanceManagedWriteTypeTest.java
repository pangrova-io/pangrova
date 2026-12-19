package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.types.ArrayType;
import org.pangrova.types.MapType;
import org.pangrova.types.NullOnlyType;
import org.pangrova.types.RowField;
import org.pangrova.types.RowType;
import org.pangrova.types.Type;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.VectorElementType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.types.primitive.DecimalType;
import org.pangrova.types.primitive.IntegerType;
import org.pangrova.types.primitive.VarcharType;

import java.util.List;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceManagedWriteTypeTest {
    @Test
    void mapIsRejectedAtEveryNestingDepthWithoutBreakingStoredTypeDecoding() {
        var map = new MapType(IntegerType.INSTANCE, new VarcharType(20));
        var rowWithMap = new RowType(List.of(new RowField("attributes", map)));
        for (Type type : List.of(map, new ArrayType(map), rowWithMap,
                new ArrayType(new RowType(List.of(new RowField("nested", rowWithMap)))))) {
            var column = column(type);
            assertThat(column.metadata().parameterizedType()).isEqualTo(type);
            assertThatThrownBy(column::requireManagedWriteSupported)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Lance managed write does not support MAP in column payload");
        }
    }

    @Test
    void existingNonMapDeclarationsAreUnchanged() {
        for (Type type : List.of(IntegerType.INSTANCE, new DecimalType(18, 2),
                new ArrayType(new VarcharType(30)),
                new RowType(List.of(new RowField("values", new ArrayType(IntegerType.INSTANCE)))),
                new VectorType(3, VectorElementType.DOUBLE))) {
            var column = column(type);
            assertThatCode(column::requireManagedWriteSupported).doesNotThrowAnyException();
            assertThat(column.metadata().parameterizedType()).isEqualTo(type);
        }
    }

    @Test
    void nullOnlyColumnsRetainTheirConcreteLogicalTypeThroughStoredNestedMetadata() {
        for (Type type : List.of(NullOnlyType.INSTANCE, new ArrayType(NullOnlyType.INSTANCE),
                new RowType(List.of(new RowField("missing", NullOnlyType.INSTANCE),
                        new RowField("samples", new ArrayType(NullOnlyType.INSTANCE)))))) {
            var column = column(type);
            column.requireManagedWriteSupported();
            var reopened = column.metadata();
            assertThat(reopened.type()).isEqualTo(PangrovaTypeConverter.toPangrovaType(type));
            assertThat(reopened.parameterizedType()).isEqualTo(type);
            assertThat(reopened.parameterizedType().getTypeSignature()).isEqualTo(column.signature());
        }
    }

    private static LanceColumn column(Type type) {
        return LanceColumn.from(new ConnectorTableMetadata.Column("payload",
                PangrovaTypeConverter.toPangrovaType(type), OptionalInt.empty(), type));
    }
}
