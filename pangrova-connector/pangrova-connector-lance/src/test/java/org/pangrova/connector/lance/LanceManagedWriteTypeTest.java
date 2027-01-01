package org.pangrova.connector.lance;

import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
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

    @Test
    void recursiveFixedSizeListDeclarationRetainsDimensionsAndFieldOrder() {
        var item = Field.nullable("item", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
        var firstVector = new Field("embedding", FieldType.notNullable(new ArrowType.FixedSizeList(3)),
                List.of(item));
        var historyVector = new Field("item", FieldType.notNullable(new ArrowType.FixedSizeList(3)), List.of(item));
        var history = new Field("history", FieldType.notNullable(ArrowType.List.INSTANCE), List.of(historyVector));
        var payload = new Field("payload", FieldType.notNullable(ArrowType.Struct.INSTANCE), List.of(firstVector, history));
        var schema = new Schema(List.of(Field.notNullable("id", new ArrowType.Int(64, true)), payload));
        var declaration = LanceFixtureSchema.metadata(new SchemaTableName("sdk", "nested"),
                schema.serializeAsMessage());
        var vector = new VectorType(3, VectorElementType.FLOAT);
        var expected = new RowType(List.of(new RowField("embedding", vector),
                new RowField("history", new ArrayType(vector))));
        assertThat(declaration.columns()).containsExactly("id", "payload");
        var nested = declaration.typedColumns().get(1);
        assertThat(nested.parameterizedType()).isEqualTo(expected);
        var column = LanceColumn.from(nested);
        assertThatCode(column::requireManagedWriteSupported).doesNotThrowAnyException();
        assertThat(column.metadata().parameterizedType()).isEqualTo(expected);
        assertThat(column.signature()).isEqualTo(expected.getTypeSignature());
    }

    private static LanceColumn column(Type type) {
        return LanceColumn.from(new ConnectorTableMetadata.Column("payload",
                PangrovaTypeConverter.toPangrovaType(type), OptionalInt.empty(), type));
    }
}
