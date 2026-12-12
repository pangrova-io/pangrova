package org.pangrova.transport.client;

import org.pangrova.transport.client.result.ResultBatch;
import org.pangrova.transport.client.schema.VectorDeclaration;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.schema.enums.VectorElementType;
import org.pangrova.transport.client.exception.TransportException;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArrowBatchDecoderVectorTest {

    @Test
    void canonicalMapEntriesAndNestedTextBecomeJavaValues() {
        Field key = new Field("key", FieldType.notNullable(new ArrowType.Utf8()), null);
        Field value = new Field("value", FieldType.nullable(new ArrowType.Utf8()), null);
        Field entries = new Field("entries", FieldType.notNullable(new ArrowType.Struct()),
                List.of(key, value));
        Field map = new Field("props", FieldType.nullable(new ArrowType.Map(false)),
                List.of(entries));
        Object raw = List.of(
                Map.of("key", new Text("color"), "value", new Text("red")),
                Map.of("key", new Text("size"), "value", new Text("large")));

        assertThat(ArrowBatchDecoder.normalizeComplexValue(raw, map))
                .isEqualTo(Map.of("color", "red", "size", "large"));
        assertThatThrownBy(() -> ArrowBatchDecoder.normalizeComplexValue(List.of(
                Map.of("key", new Text("color"), "value", new Text("red")),
                Map.of("key", new Text("color"), "value", new Text("blue"))), map))
                .isInstanceOf(TransportException.class)
                .hasMessageContaining("duplicate key");
    }

    @ParameterizedTest
    @CsvSource({"false,false,false,false", "false,false,false,true", "false,false,true,false", "false,false,true,true",
            "false,true,false,false", "false,true,false,true", "false,true,true,false", "false,true,true,true",
            "true,false,false,false", "true,false,false,true", "true,false,true,false", "true,false,true,true",
            "true,true,false,false", "true,true,false,true", "true,true,true,false", "true,true,true,true"})
    void fullSchemaControlsCoordinatesForBothLayoutsEvenWhenTheBatchIsEmpty(
            boolean doublePrecision, boolean fixed, boolean parentNullable, boolean childNullable) throws Exception {
        Field field = vectorField(doublePrecision, fixed, parentNullable, childNullable);
        var expectedType = new VectorDeclaration(3, doublePrecision
                ? VectorElementType.FLOAT64 : VectorElementType.FLOAT32,
                parentNullable, childNullable);
        ResultBatch empty = ArrowBatchDecoder.decode(emptyBatch(new Schema(List.of(field))));
        assertThat(empty.rows()).isEmpty();
        assertThat(empty.columns().get(0).vector()).contains(expectedType);
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(field)), allocator)) {
            root.allocateNew();
            fillVector(root.getVector(0), doublePrecision, childNullable);
            if (parentNullable) root.getVector(0).setNull(2);
            root.setRowCount(parentNullable ? 3 : 2);
            ResultBatch decoded = ArrowBatchDecoder.decode(writeRoot(root));
            assertThat(decoded.columns()).isEqualTo(empty.columns());
            Object first = decoded.rows().get(0)[0];
            Object nonNull = decoded.rows().get(1)[0];
            if (doublePrecision && childNullable) {
                assertThat(first).isInstanceOf(Double[].class);
                assertThat((Double[]) first).containsExactly(1.0000000000000002, null, 3.5);
                assertThat((Double[]) nonNull).containsExactly(1.0000000000000002, -123456789.12345679, 3.5);
            } else if (doublePrecision) {
                assertThat(first).isInstanceOf(double[].class);
                assertThat((double[]) first).containsExactly(1.0000000000000002, -123456789.12345679, 3.5);
            } else if (childNullable) {
                assertThat(first).isInstanceOf(Float[].class);
                assertThat((Float[]) first).containsExactly(0.25f, null, 3.5f);
                assertThat((Float[]) nonNull).containsExactly(0.25f, -0.5f, 3.5f);
            } else {
                assertThat(first).isInstanceOf(float[].class);
                assertThat((float[]) first).containsExactly(0.25f, -0.5f, 3.5f);
            }
            assertThat(nonNull.getClass()).isEqualTo(first.getClass());
            if (parentNullable) assertThat(decoded.rows().get(2)[0]).isNull();
        }
    }

    @Test
    void requiredRowsAndRequiredCoordinatesRejectNullRatherThanInventingZero() throws Exception {
        Field field = vectorField(true, false, false, false);
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(field)), allocator)) {
            root.allocateNew();
            fillVector(root.getVector(0), true, true);
            root.setRowCount(2);
            assertThatThrownBy(() -> ArrowBatchDecoder.decode(writeRoot(root)))
                    .isInstanceOf(TransportException.class).hasMessageContaining("required Double VECTOR coordinate is null");
            root.getVector(0).setNull(0);
            assertThatThrownBy(() -> ArrowBatchDecoder.decode(writeRoot(root)))
                    .isInstanceOf(TransportException.class).hasMessageContaining("required VECTOR row");
        }
    }

    /**
     * A driver must compile and read results without the Coordinator's wire schema on its classpath,
     * so no descriptor accessor may expose a generated protocol or Substrait type.
     */
    @Test
    void descriptorSurfaceExposesNoWireSchemaTypes() {
        for (var apiClass : List.of(ColumnDescriptor.class, ResultBatch.class)) {
            for (var component : apiClass.getRecordComponents()) {
                assertThat(component.getType().getName())
                        .as("%s record component %s", apiClass.getSimpleName(), component.getName())
                        .doesNotStartWith("org.pangrova.protocol.")
                        .doesNotStartWith("io.substrait.");
            }
        }
    }

    @Test
    void declarationsRejectDimensionsOutsideTheStorageContract() {
        assertThatThrownBy(() -> new VectorDeclaration(0, VectorElementType.FLOAT32, true, false))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("dimension");
        assertThatThrownBy(() -> new VectorDeclaration(65_536, VectorElementType.FLOAT32, true, false))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("dimension");
        assertThatThrownBy(() -> new VectorDeclaration(3, null, true, false))
                .isInstanceOf(NullPointerException.class);
        assertThat(new VectorDeclaration(3, VectorElementType.FLOAT64, true, false).canonicalSql())
                .isEqualTo("VECTOR(3,DOUBLE)");
        assertThat(new VectorDeclaration(3, VectorElementType.FLOAT32, true, true).canonicalSql())
                .isEqualTo("VECTOR(3)");
    }

    @Test
    void descriptorsRejectDetachedOrInconsistentLogicalDeclarations() {
        var declaration = new VectorDeclaration(3, VectorElementType.FLOAT64, false, true);
        assertThatThrownBy(() -> new ColumnDescriptor("v", Types.ARRAY, "VECTOR(3,DOUBLE)", 3, 0, false,
                Optional.empty(), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ColumnDescriptor("v", Types.ARRAY, "VECTOR(3)", 3, 0, false,
                Optional.of(declaration), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ColumnDescriptor("v", Types.ARRAY, "VECTOR(3,DOUBLE)", 2, 0, false,
                Optional.of(declaration), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ColumnDescriptor("v", Types.DOUBLE, "VECTOR(3,DOUBLE)", 3, 0, false,
                Optional.of(declaration), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ColumnDescriptor("v", Types.ARRAY, "VECTOR(3,DOUBLE)", 3, 0, true,
                Optional.of(declaration), Optional.empty())).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void slicedBuffersRespectActualRowOffsetsAndDecodedValuesOutliveTheBuffers(boolean fixed) {
        Field field = vectorField(true, fixed, true, true);
        Double[] decoded;
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(field)), allocator)) {
            root.allocateNew();
            fillVector(root.getVector(0), true, true);
            root.setRowCount(2);
            var transfer = root.getVector(0).getTransferPair(allocator);
            try (FieldVector slice = (FieldVector) transfer.getTo()) {
                transfer.splitAndTransfer(1, 1);
                decoded = (Double[]) ArrowBatchDecoder.decodeVectorField(slice, 0);
            }
        }
        assertThat(decoded).containsExactly(1.0000000000000002, -123456789.12345679, 3.5);
    }

    private static Field vectorField(boolean doublePrecision, boolean fixed,
                                     boolean parentNullable, boolean childNullable) {
        Field child = new Field("item", new FieldType(childNullable, new ArrowType.FloatingPoint(
                doublePrecision ? FloatingPointPrecision.DOUBLE : FloatingPointPrecision.SINGLE), null), null);
        return new Field("embedding", new FieldType(parentNullable,
                fixed ? new ArrowType.FixedSizeList(3) : ArrowType.List.INSTANCE, null,
                Map.of("ARROW:extension:name", "pangrova.vector", "ARROW:extension:metadata", "3")), List.of(child));
    }

    private static void fillVector(FieldVector vector, boolean doublePrecision, boolean withNull) {
        FieldVector values = vector instanceof ListVector list ? list.getDataVector()
                : ((FixedSizeListVector) vector).getDataVector();
        for (int row = 0; row < 2; row++) {
            if (vector instanceof ListVector list) list.startNewValue(row);
            else ((FixedSizeListVector) vector).setNotNull(row);
            int offset = row * 3;
            if (doublePrecision) {
                ((Float8Vector) values).setSafe(offset, 1.0000000000000002);
                ((Float8Vector) values).setSafe(offset + 1, -123456789.12345679);
                ((Float8Vector) values).setSafe(offset + 2, 3.5);
            } else {
                ((Float4Vector) values).setSafe(offset, 0.25f);
                ((Float4Vector) values).setSafe(offset + 1, -0.5f);
                ((Float4Vector) values).setSafe(offset + 2, 3.5f);
            }
            if (withNull && row == 0) values.setNull(offset + 1);
            if (vector instanceof ListVector list) list.endValue(row, 3);
        }
    }

    private static final Field FLOAT_CHILD = new Field(
            "item", FieldType.notNullable(new ArrowType.FloatingPoint(
                    FloatingPointPrecision.SINGLE)), null);

    @Test
    void fixedVectorTwoRowsDecodeFromOfficialArrowStream() throws Exception {
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = VectorSchemaRoot.create(
                     new Schema(List.of(fixedFloatVectorField("embedding", 3))), allocator)) {
            root.allocateNew();
            var vector = (FixedSizeListVector) root.getVector(0);
            setFixedFloatRow(vector, 0, 0.1f, 0.2f, 0.3f);
            setFixedFloatRow(vector, 1, 0.4f, 0.5f, 0.6f);
            root.setRowCount(2);

            ResultBatch result = ArrowBatchDecoder.decode(writeRoot(root));
            assertThat(result.columns().get(0).typeName()).isEqualTo("VECTOR(3)");
            assertThat(result.rows()).hasSize(2);
            assertThat((float[]) result.rows().get(0)[0]).containsExactly(0.1f, 0.2f, 0.3f);
            assertThat((float[]) result.rows().get(1)[0]).containsExactly(0.4f, 0.5f, 0.6f);
        }
    }

    @Test
    void fixedVectorPreservesNullableParentFromOfficialArrowStream() throws Exception {
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = VectorSchemaRoot.create(
                     new Schema(List.of(fixedFloatVectorField("v", 2))), allocator)) {
            root.allocateNew();
            var vector = (FixedSizeListVector) root.getVector(0);
            setFixedFloatRow(vector, 0, 1.0f, 2.0f);
            vector.setNull(1);
            root.setRowCount(2);

            ResultBatch result = ArrowBatchDecoder.decode(writeRoot(root));
            assertThat(result.columns().get(0).allowsNull()).isTrue();
            assertThat(result.rows()).hasSize(2);
            assertThat((float[]) result.rows().get(0)[0]).containsExactly(1.0f, 2.0f);
            assertThat(result.rows().get(1)[0]).isNull();
        }
    }

    @Test
    void scalarDescriptorCarriesNoVectorDeclaration() throws Exception {
        var scalar = new Field("col", FieldType.nullable(new ArrowType.Utf8()), null);
        ResultBatch result = ArrowBatchDecoder.decode(emptyBatch(new Schema(List.of(scalar))));
        var descriptor = result.columns().get(0);
        assertThat(descriptor.name()).isEqualTo("col");
        assertThat(descriptor.sqlType()).isEqualTo(Types.VARCHAR);
        assertThat(descriptor.vector()).isEmpty();
        assertThat(descriptor.vectorArrayClass()).isEmpty();
        assertThat(result.rows()).isEmpty();
    }

    @Test
    void mixedScalarsAndFixedVectorRetainColumnOrderFromOfficialArrowStream() throws Exception {
        var fields = List.of(new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null),
                fixedFloatVectorField("emb", 3),
                new Field("name", FieldType.nullable(new ArrowType.Utf8()), null));
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(fields), allocator)) {
            root.allocateNew();
            ((IntVector) root.getVector(0)).setSafe(0, 42);
            setFixedFloatRow((FixedSizeListVector) root.getVector(1), 0, 0.5f, 0.6f, 0.7f);
            ((VarCharVector) root.getVector(2)).setSafe(0, "test".getBytes(StandardCharsets.UTF_8));
            root.setRowCount(1);

            ResultBatch result = ArrowBatchDecoder.decode(writeRoot(root));
            assertThat(result.columns()).extracting(ColumnDescriptor::name).containsExactly("id", "emb", "name");
            assertThat(result.rows()).hasSize(1);
            Object[] row = result.rows().get(0);
            assertThat(row[0]).isEqualTo(42);
            assertThat((float[]) row[1]).containsExactly(0.5f, 0.6f, 0.7f);
            assertThat(row[2]).isEqualTo("test");
        }
    }

    private static Field fixedFloatVectorField(String name, int dimension) {
        return new Field(name, new FieldType(true, new ArrowType.FixedSizeList(dimension), null,
                Map.of("ARROW:extension:name", "pangrova.vector",
                        "ARROW:extension:metadata", Integer.toString(dimension))), List.of(FLOAT_CHILD));
    }

    private static void setFixedFloatRow(FixedSizeListVector vector, int row, float... values) {
        vector.setNotNull(row);
        var coordinates = (Float4Vector) vector.getDataVector();
        int offset = row * values.length;
        for (int index = 0; index < values.length; index++) {
            coordinates.setSafe(offset + index, values[index]);
        }
    }

    @Test
    void annotatedVectorRoundTripsWithoutConvertingOrdinaryFloatArray() throws Exception {
        byte[] ipc = listBatch("2", new float[] {0.25f, -0.5f}, true);

        ResultBatch result = ArrowBatchDecoder.decode(ipc);

        assertThat(result.columns()).hasSize(2);
        assertThat(result.columns().get(0).typeName()).isEqualTo("VECTOR(2)");
        assertThat(result.columns().get(0).sqlType()).isEqualTo(Types.ARRAY);
        assertThat(result.columns().get(0).precision()).isEqualTo(2);
        assertThat(result.columns().get(1).typeName()).doesNotContain("VECTOR");
        assertThat(result.rows()).hasSize(1);
        assertThat(result.rows().get(0)[0]).isEqualTo(new float[] {0.25f, -0.5f});
        assertThat(result.rows().get(0)[1]).isInstanceOf(List.class);
    }

    @Test
    void annotatedVectorRejectsDimensionMismatch() throws Exception {
        byte[] ipc = listBatch("3", new float[] {0.25f, -0.5f}, false);

        assertThatThrownBy(() -> ArrowBatchDecoder.decode(ipc))
                .isInstanceOf(TransportException.class)
                .hasMessageContaining("declared dimension 3");
    }

    @Test
    void storageVectorPreservesIeeeValuesWithoutApplyingAiInputConstraints() throws Exception {
        byte[] ipc = listBatch("2", new float[] {Float.NaN, -0.5f}, false);

        assertThat((float[]) ArrowBatchDecoder.decode(ipc).rows().get(0)[0])
                .containsExactly(Float.NaN, -0.5f);
    }

    @Test
    void annotatedVectorRejectsInvalidDimensionMetadata() throws Exception {
        byte[] ipc = listBatch("0", new float[] {0.25f, -0.5f}, false);

        assertThatThrownBy(() -> ArrowBatchDecoder.decode(ipc))
                .isInstanceOf(TransportException.class)
                .hasMessageContaining("positive decimal dimension");
    }

    @Test
    void annotatedVectorRejectsWrongStorageTypeBeforeReadingRows() throws Exception {
        Field integerChild = new Field("item",
                FieldType.notNullable(new ArrowType.Int(32, true)), null);
        Field vector = new Field("embedding", new FieldType(true,
                ArrowType.List.INSTANCE, null,
                Map.of("ARROW:extension:name", "pangrova.vector",
                        "ARROW:extension:metadata", "2")), List.of(integerChild));
        byte[] ipc = emptyBatch(new Schema(List.of(vector)));

        assertThatThrownBy(() -> ArrowBatchDecoder.decode(ipc))
                .isInstanceOf(TransportException.class)
                .hasMessageContaining("List<Float32|Float64> storage");
    }

    @Test
    void doubleVectorPreservesPrecisionAndOrdinaryArrayIdentity() throws Exception {
        double[] coordinates = {1.0000000000000002, -123456789.12345679};
        Field child = new Field("item", FieldType.notNullable(new ArrowType.FloatingPoint(
                FloatingPointPrecision.DOUBLE)), null);
        Field vector = new Field("embedding", new FieldType(true, ArrowType.List.INSTANCE, null,
                Map.of("ARROW:extension:name", "pangrova.vector",
                        "ARROW:extension:metadata", "2")), List.of(child));
        Field ordinary = new Field("ordinary", FieldType.nullable(ArrowType.List.INSTANCE), List.of(child));
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(vector, ordinary)), allocator)) {
            root.allocateNew();
            for (int col = 0; col < 2; col++) {
                ListVector list = (ListVector) root.getVector(col);
                list.startNewValue(0);
                Float8Vector values = (Float8Vector) list.getDataVector();
                values.setSafe(0, coordinates[0]);
                values.setSafe(1, coordinates[1]);
                list.endValue(0, 2);
            }
            root.setRowCount(1);
            ResultBatch result = ArrowBatchDecoder.decode(writeRoot(root));
            assertThat(result.columns().get(0).typeName()).isEqualTo("VECTOR(2,DOUBLE)");
            assertThat(result.rows().get(0)[0]).isEqualTo(coordinates);
            assertThat(result.rows().get(0)[1]).isEqualTo(List.of(coordinates[0], coordinates[1]));
            assertThat(coordinates[0]).isNotEqualTo((double) (float) coordinates[0]);
        }
    }

    @Test
    void storageVectorRejectsDimensionBeyondCanonicalMaximumEvenForEmptyBatch() throws Exception {
        Field vector = new Field("embedding", new FieldType(true, ArrowType.List.INSTANCE, null,
                Map.of("ARROW:extension:name", "pangrova.vector",
                        "ARROW:extension:metadata", "65536")), List.of(FLOAT_CHILD));
        byte[] ipc = emptyBatch(new Schema(List.of(vector)));
        assertThatThrownBy(() -> ArrowBatchDecoder.decode(ipc))
                .isInstanceOf(TransportException.class).hasMessageContaining("maximum 65535");
    }

    /**
     * Physical storage cannot represent a Pangrova logical type, so a declaration the client does not
     * interpret must refuse rather than reach a driver as storage under the promised column name.
     */
    @Test
    void unknownPangrovaExtensionIsRefusedBeforeRowsAreRead() throws Exception {
        Field blob = new Field("payload", new FieldType(true, new ArrowType.LargeBinary(), null,
                Map.of("ARROW:extension:name", "pangrova.blob")), null);
        assertThatThrownBy(() -> ArrowBatchDecoder.decode(emptyBatch(new Schema(List.of(blob)))))
                .isInstanceOf(TransportException.class)
                .hasMessageContaining("pangrova.blob")
                .satisfies(failure -> assertThat(((TransportException) failure).transportErrorCode())
                        .isEqualTo("TRANSPORT_RESULT_SCHEMA_MISMATCH"));
    }

    /** A nested declaration is the same contract breach, so the guard cannot stop at top level. */
    @Test
    void unknownPangrovaExtensionIsRefusedInsideANestedField() throws Exception {
        Field child = new Field("shape", new FieldType(true, new ArrowType.Int(32, true), null,
                Map.of("ARROW:extension:name", "pangrova.geometry")), null);
        Field row = new Field("geom_row", FieldType.nullable(new ArrowType.Struct()), List.of(child));
        assertThatThrownBy(() -> ArrowBatchDecoder.decode(emptyBatch(new Schema(List.of(row)))))
                .isInstanceOf(TransportException.class)
                .hasMessageContaining("pangrova.geometry");
    }

    /** Arrow's extension contract lets a reader fall back to storage outside the Pangrova namespace. */
    @Test
    void foreignExtensionStillDecodesThroughItsStorageLayout() throws Exception {
        Field blob = new Field("payload", new FieldType(true, new ArrowType.LargeBinary(), null,
                Map.of("ARROW:extension:name", "lance.blob.v2")), null);
        ResultBatch result = ArrowBatchDecoder.decode(emptyBatch(new Schema(List.of(blob))));
        assertThat(result.columns()).hasSize(1);
        assertThat(result.rows()).isEmpty();
    }

    private static byte[] listBatch(
            String dimension, float[] coordinates, boolean withOrdinaryArray)
            throws Exception {
        Field vector = new Field("embedding", new FieldType(true,
                ArrowType.List.INSTANCE, null,
                Map.of("ARROW:extension:name", "pangrova.vector",
                        "ARROW:extension:metadata", dimension)), List.of(FLOAT_CHILD));
        List<Field> fields = withOrdinaryArray
                ? List.of(vector, new Field("ordinary_array",
                        FieldType.nullable(ArrowType.List.INSTANCE), List.of(FLOAT_CHILD)))
                : List.of(vector);
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(fields), allocator)) {
            root.allocateNew();
            for (int col = 0; col < fields.size(); col++) {
                ListVector list = (ListVector) root.getVector(col);
                list.startNewValue(0);
                Float4Vector child = (Float4Vector) list.getDataVector();
                for (int i = 0; i < coordinates.length; i++) {
                    child.setSafe(i, coordinates[i]);
                }
                list.endValue(0, coordinates.length);
            }
            root.setRowCount(1);
            return writeRoot(root);
        }
    }

    private static byte[] emptyBatch(Schema schema) throws Exception {
        try (RootAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            root.allocateNew();
            root.setRowCount(0);
            return writeRoot(root);
        }
    }

    private static byte[] writeRoot(VectorSchemaRoot root) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (ArrowStreamWriter writer = new ArrowStreamWriter(
                root, null, Channels.newChannel(output))) {
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        return output.toByteArray();
    }
}
