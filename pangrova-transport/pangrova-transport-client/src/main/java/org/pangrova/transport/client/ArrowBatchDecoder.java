/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.transport.client;

import org.pangrova.transport.client.result.ResultBatch;
import org.pangrova.transport.client.schema.VectorDeclaration;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.exception.TransportException;

import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.transport.client.schema.enums.VectorElementType;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.extension.UuidType;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.ExtensionTypeRegistry;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;

/**
 * Decodes Arrow IPC stream bytes into a type-erased {@link ResultBatch}.
 * All Arrow imports are confined to this class; callers in {@code client-*} modules
 * work only with {@link ResultBatch} and {@link ColumnDescriptor}.
 *
 * <p>Allocates a bounded local {@link RootAllocator} per call and releases it
 * immediately after decoding, avoiding allocator leaks.</p>
 */
public final class ArrowBatchDecoder {

    private static final long DECODE_ALLOCATOR_LIMIT = 512L * 1024 * 1024;

    /** Reported decimal-digit precision of an Arrow {@code Int(64)} column in JDBC metadata. */
    private static final int INT64_DECIMAL_PRECISION = 19;
    /** Reported decimal-digit precision of an Arrow {@code FloatingPoint(DOUBLE)} column in JDBC metadata. */
    private static final int DOUBLE_DECIMAL_PRECISION = 15;
    /** Reported display precision of an Arrow {@code Timestamp} column (date + time + fractional digits). */
    private static final String EXTENSION_NAME_KEY = "ARROW:extension:name";
    private static final String EXTENSION_METADATA_KEY = "ARROW:extension:metadata";
    private static final String VECTOR_EXTENSION_NAME = "pangrova.vector";
    /** Namespace whose declarations this client alone defines, so an unknown member is a defect here. */
    private static final String PANGROVA_EXTENSION_PREFIX = "pangrova.";
    private static final Set<String> INTERPRETABLE_PANGROVA_EXTENSIONS = Set.of(VECTOR_EXTENSION_NAME);

    static {
        ExtensionTypeRegistry.register(UuidType.INSTANCE);
    }

    private ArrowBatchDecoder() {}

    /**
     * Decodes Arrow IPC bytes into a {@link ResultBatch}.
     *
     * @param arrowIpcBytes Arrow IPC stream format bytes
     * @return decoded result batch; {@link ResultBatch#EMPTY} for null or empty input
     */
    public static ResultBatch decode(byte[] arrowIpcBytes) {
        return decode(arrowIpcBytes, Integer.MAX_VALUE, DECODE_ALLOCATOR_LIMIT);
    }

    /** Decodes under explicit row and allocation bounds, before creating Java row objects. */
    public static ResultBatch decode(byte[] arrowIpcBytes, int maxRows, long maxAllocatorBytes) {
        if (maxRows < 0 || maxAllocatorBytes <= 0) {
            throw new IllegalArgumentException("Decoder limits must be non-negative rows and positive bytes");
        }
        if (arrowIpcBytes == null || arrowIpcBytes.length == 0) {
            return ResultBatch.EMPTY;
        }
        try (BufferAllocator allocator = new RootAllocator(maxAllocatorBytes);
             ByteArrayInputStream bais = new ByteArrayInputStream(arrowIpcBytes);
             ArrowStreamReader reader = new ArrowStreamReader(bais, allocator)) {
            return readAllBatches(reader, maxRows);
        } catch (IOException | UnsupportedOperationException e) {
            throw new TransportException("DECODE_FAILED",
                    "Failed to decode Arrow IPC bytes: " + e.getMessage(), e);
        }
    }

    private static ResultBatch readAllBatches(ArrowStreamReader reader, int maxRows) throws IOException {
        VectorSchemaRoot root = reader.getVectorSchemaRoot();
        List<ColumnDescriptor> columns = buildColumns(ResultSchemaIdentity.capture(root.getSchema(), reader).logical());
        if (columns.isEmpty()) {
            return ResultBatch.EMPTY;
        }
        List<Object[]> rows = new ArrayList<>();
        while (reader.loadNextBatch()) {
            if (root.getRowCount() > maxRows - rows.size()) {
                throw new TransportException("RESULT_ROW_LIMIT_EXCEEDED",
                        "Result exceeds the requested row limit", null);
            }
            appendRows(root, columns, rows, reader);
        }
        return new ResultBatch(columns, rows);
    }

    private static void appendRows(VectorSchemaRoot root, List<ColumnDescriptor> columns, List<Object[]> rows,
            DictionaryProvider dictionaries) {
        int rowCount = root.getRowCount();
        List<FieldVector> vectors = root.getFieldVectors();
        for (int row = 0; row < rowCount; row++) {
            Object[] values = new Object[vectors.size()];
            for (int col = 0; col < vectors.size(); col++) {
                values[col] = extractValue(vectors.get(col), row, columns.get(col), dictionaries);
            }
            rows.add(values);
        }
    }

    static Object extractValue(FieldVector vector, int row, ColumnDescriptor column,
            DictionaryProvider dictionaries) {
        var encoding = vector.getField().getDictionary();
        if (encoding != null) {
            if (vector.isNull(row)) {
                return nullableValue(column);
            }
            var dictionary = dictionaries.lookup(encoding.getId());
            if (dictionary == null || !(vector instanceof BaseIntVector indexes)) {
                throw new TransportException("DECODE_FAILED",
                        "Arrow dictionary is missing its integer index data", null);
            }
            long selected = indexes.getValueAsLong(row);
            if (selected < 0 || selected >= dictionary.getVector().getValueCount()) {
                throw new TransportException("DECODE_FAILED",
                        "Arrow dictionary index differs from its value domain", null);
            }
            // Dereference only this requested value. No decoded dictionary batch
            // or Java row collection is allocated by a live cursor.
            return extractPhysicalValue(dictionary.getVector(), (int) selected, column, dictionaries);
        }
        return extractPhysicalValue(vector, row, column, dictionaries);
    }

    private static Object nullableValue(ColumnDescriptor column) {
        if (!column.allowsNull()) {
            throw new TransportException("DECODE_FAILED", "Required Arrow result field is null", null);
        }
        return null;
    }

    private static Object extractPhysicalValue(FieldVector vector, int row, ColumnDescriptor column,
            DictionaryProvider dictionaries) {
        if (column.vector().isPresent()) {
            return decodeVectorField(vector, row, column.precision(), column.allowsNull());
        }
        if (vector.isNull(row)) {
            return nullableValue(column);
        }
        if (vector instanceof IntVector iv) return iv.get(row);
        if (vector instanceof BigIntVector bv) return bv.get(row);
        // A FLOAT(32) value keeps its declared 32-bit domain: widening it here made getObject() return a
        // type the column never declared.
        if (vector instanceof Float4Vector fv) return fv.get(row);
        if (vector instanceof Float8Vector dv) return dv.get(row);
        if (vector instanceof VarCharVector sv) return new String(sv.get(row), StandardCharsets.UTF_8);
        if ("UUID".equals(column.sqlTypeName())) return normalizeUuidValue(vector.getObject(row));
        return extractComplexValue(vector, row, dictionaries);
    }

    /**
     * Returns whether this field declares the Pangrova VECTOR Arrow extension.
     *
     * @param field Arrow schema field
     * @return true only for a field with the Pangrova VECTOR extension name
     */
    public static boolean isVectorField(Field field) {
        Map<String, String> metadata = field.getMetadata();
        return metadata != null
                && VECTOR_EXTENSION_NAME.equals(metadata.get(EXTENSION_NAME_KEY));
    }

    /**
     * Decodes one annotated VECTOR field, enforcing its exact Arrow schema.
     *
     * @param vector Arrow vector with the Pangrova VECTOR extension
     * @param row zero-based row index
     * @return primitive coordinates for required children, boxed coordinates for nullable children, or null
     */
    public static Object decodeVectorField(FieldVector vector, int row) {
        if (!isVectorField(vector.getField())) {
            throw invalidVector("field does not declare the Pangrova VECTOR extension");
        }
        Field field = vector.getField();
        return decodeVectorField(vector, row, vectorDimension(field), field.isNullable());
    }

    private static Object decodeVectorField(FieldVector vector, int row, int dimension, boolean allowsNull) {
        if (vector.isNull(row)) {
            if (!allowsNull) throw invalidVector("required VECTOR row is null");
            return null;
        }
        return extractVectorValue(vector, row, dimension);
    }

    private static Object extractComplexValue(FieldVector vector, int row, DictionaryProvider dictionaries) {
        if (vector instanceof BitVector bv) return bv.get(row) != 0;
        try {
            return normalizeComplexValue(vector.getObject(row), vector.getField(), dictionaries);
        } catch (DateTimeException | ArithmeticException malformed) {
            throw new TransportException("DECODE_FAILED", "Invalid Arrow result value", malformed);
        }
    }

    /** Converts Arrow nested values using the declared field type, including MAP entries. */
    public static Object normalizeComplexValue(Object value, Field field) {
        return normalizeComplexValue(value, field, null);
    }

    private static Object normalizeComplexValue(Object value, Field field, DictionaryProvider dictionaries) {
        if (field.getDictionary() != null && dictionaries != null) {
            return value == null ? null : normalizeDictionaryValue(value, field, dictionaries);
        }
        if (uuidDeclaration(field)) return normalizeUuidValue(value);
        if (value == null) return null;
        if (ArrowTemporalValues.supports(field.getType())) {
            return ArrowTemporalValues.normalize(value, field.getType());
        }
        if (value instanceof Text || value instanceof CharSequence && !(value instanceof String)) {
            return value.toString();
        }
        if (field.getType() instanceof ArrowType.Map) {
            return normalizeMapValue(value, field, dictionaries);
        }
        if (value instanceof Map<?, ?> struct) {
            Map<String, Object> result = new java.util.LinkedHashMap<>();
            for (Field child : field.getChildren()) {
                result.put(child.getName(), normalizeComplexValue(struct.get(child.getName()), child, dictionaries));
            }
            return result;
        }
        if (value instanceof List<?> list) {
            return normalizeListValue(list, field, dictionaries);
        }
        return value;
    }

    private static Object normalizeDictionaryValue(Object value, Field field, DictionaryProvider dictionaries) {
        var dictionary = dictionaries.lookup(field.getDictionary().getId());
        if (dictionary == null || !(value instanceof Number index)) {
            throw new TransportException("DECODE_FAILED", "Arrow dictionary is missing its integer index data", null);
        }
        long selected = index.longValue();
        var values = dictionary.getVector();
        if (selected < 0 || selected >= values.getValueCount()) {
            throw new TransportException("DECODE_FAILED",
                    "Arrow dictionary index differs from its value domain", null);
        }
        Field storage = values.getField();
        Field logical = new Field(field.getName(),
                new FieldType(field.isNullable(), storage.getType(), null, field.getMetadata()), storage.getChildren());
        // The nested cell is an index in memory format, not the logical value.
        // Keep its field metadata and recurse through the dictionary value's
        // own children, which may themselves be dictionary encoded.
        return normalizeComplexValue(values.getObject((int) selected), logical, dictionaries);
    }

    private static Object normalizeUuidValue(Object value) {
        if (value == null || value instanceof UUID) return value;
        if (value instanceof byte[] bytes && bytes.length == UuidType.UUID_BYTE_WIDTH) {
            ByteBuffer binary = ByteBuffer.wrap(bytes);
            return new UUID(binary.getLong(), binary.getLong());
        }
        throw new TransportException("DECODE_FAILED", "UUID requires a canonical 16-byte value",
                new IllegalArgumentException("Unexpected UUID storage value: " + value.getClass().getName()));
    }

    private static Object normalizeListValue(List<?> list, Field field, DictionaryProvider dictionaries) {
        if (field.getChildren().size() != 1) {
            throw new TransportException("DECODE_FAILED", "Arrow list has no unique element field", null);
        }
        Field element = field.getChildren().get(0);
        return list.stream().map(item -> normalizeComplexValue(item, element, dictionaries)).toList();
    }

    private static Map<Object, Object> normalizeMapValue(Object value, Field field, DictionaryProvider dictionaries) {
        if (!(value instanceof List<?> entries) || field.getChildren().size() != 1
                || field.getChildren().get(0).getChildren().size() != 2) {
            throw new TransportException("DECODE_FAILED", "Arrow MAP has invalid entries", null);
        }
        Field pair = field.getChildren().get(0);
        Field keyField = pair.getChildren().get(0);
        Field valueField = pair.getChildren().get(1);
        Map<Object, Object> result = new java.util.LinkedHashMap<>();
        for (Object entry : entries) {
            if (!(entry instanceof Map<?, ?> item)) {
                throw new TransportException("DECODE_FAILED", "Arrow MAP entry is not a key-value struct", null);
            }
            Object key = normalizeComplexValue(item.get(keyField.getName()), keyField, dictionaries);
            Object element = normalizeComplexValue(item.get(valueField.getName()), valueField, dictionaries);
            if (key == null || result.containsKey(key)) {
                throw new TransportException("DECODE_FAILED", "Arrow MAP contains null or duplicate key", null);
            }
            result.put(key, element);
        }
        return result;
    }

    private static Object extractVectorValue(FieldVector vector, int row, int dimension) {
        FieldVector data;
        int first;
        int end;
        if (vector instanceof ListVector list) {
            data = list.getDataVector();
            first = list.getElementStartIndex(row);
            end = list.getElementEndIndex(row);
        } else if (vector instanceof FixedSizeListVector list) {
            data = list.getDataVector();
            first = list.getElementStartIndex(row);
            end = list.getElementEndIndex(row);
        } else {
            throw invalidVector("VECTOR extension requires a list storage type");
        }
        if (first < 0 || end > data.getValueCount() || end - first != dimension) {
            throw invalidVector("VECTOR value length differs from declared dimension " + dimension);
        }
        boolean nullable = vector.getField().getChildren().get(0).isNullable();
        if (data instanceof Float4Vector floats) return floatCoordinates(floats, first, dimension, nullable);
        if (data instanceof Float8Vector doubles) return doubleCoordinates(doubles, first, dimension, nullable);
        throw invalidVector("VECTOR coordinates must match declared floating point precision");
    }

    private static Object floatCoordinates(Float4Vector values, int first, int size, boolean nullable) {
        if (nullable) {
            Float[] result = new Float[size];
            for (int index = 0; index < size; index++) result[index] = values.getObject(first + index);
            return result;
        }
        float[] result = new float[size];
        for (int index = 0; index < size; index++) {
            if (values.isNull(first + index)) throw invalidVector("required Float VECTOR coordinate is null");
            result[index] = values.get(first + index);
        }
        return result;
    }

    private static Object doubleCoordinates(Float8Vector values, int first, int size, boolean nullable) {
        if (nullable) {
            Double[] result = new Double[size];
            for (int index = 0; index < size; index++) result[index] = values.getObject(first + index);
            return result;
        }
        double[] result = new double[size];
        for (int index = 0; index < size; index++) {
            if (values.isNull(first + index)) throw invalidVector("required Double VECTOR coordinate is null");
            result[index] = values.get(first + index);
        }
        return result;
    }

    static List<ColumnDescriptor> buildColumns(Schema schema) {
        return schema.getFields().stream().map(ArrowBatchDecoder::toDescriptor).toList();
    }

    private static ColumnDescriptor toDescriptor(Field field) {
        requireInterpretableExtension(field);
        ArrowType type = field.getType();
        if (uuidDeclaration(field)) {
            return new ColumnDescriptor(field.getName(), Types.OTHER, "UUID", 0, 0,
                    field.isNullable(), Optional.empty(), Optional.empty());
        }
        int vectorDimension = vectorDimension(field);
        if (vectorDimension > 0) {
            VectorDeclaration declaration = vectorDeclaration(field, vectorDimension);
            return new ColumnDescriptor(
                    field.getName(), Types.ARRAY,
                    declaration.canonicalSql(), vectorDimension, 0, field.isNullable(),
                    Optional.of(declaration), Optional.empty());
        }
        if (isArrayType(type)) {
            if (field.getChildren().size() != 1) {
                throw new TransportException("DECODE_FAILED", "Arrow ARRAY has no unique element field", null);
            }
            ColumnDescriptor element = toDescriptor(field.getChildren().get(0));
            return new ColumnDescriptor(field.getName(), Types.ARRAY,
                    "ARRAY(" + element.sqlTypeName() + ")", resolvePrecision(type), 0,
                    field.isNullable(), Optional.empty(), Optional.of(element));
        }
        if (type instanceof ArrowType.Struct || type instanceof ArrowType.Map) {
            return structuralDescriptor(field, sqlTypeName(field));
        }
        return new ColumnDescriptor(field.getName(), sqlType(type), sqlTypeName(field),
                resolvePrecision(type), resolveScale(type), field.isNullable(),
                Optional.empty(), Optional.empty());
    }

    /**
     * Builds a field whose SQL name is composed from its children, keeping the child descriptors unreachable
     * from {@link ColumnDescriptor} because a client cannot navigate a result through them.
     */
    private static ColumnDescriptor structuralDescriptor(Field field, String sqlTypeName) {
        return new ColumnDescriptor(field.getName(), Types.OTHER, sqlTypeName, 0, 0, field.isNullable(),
                Optional.empty(), Optional.empty());
    }

    /**
     * Refuses a Pangrova extension this client cannot interpret, at any nesting depth.
     *
     * <p>Storage layout alone cannot represent a Pangrova logical type, so decoding it would hand a
     * driver caller a value whose type name is the physical storage. A third-party extension keeps
     * Arrow's own behavior of degrading to its storage, because its meaning is not this client's to
     * define.</p>
     */
    private static void requireInterpretableExtension(Field field) {
        Map<String, String> metadata = field.getMetadata();
        String extension = metadata == null ? null : metadata.get(EXTENSION_NAME_KEY);
        if (extension != null && extension.startsWith(PANGROVA_EXTENSION_PREFIX)
                && !INTERPRETABLE_PANGROVA_EXTENSIONS.contains(extension)) {
            throw new TransportException("TRANSPORT_RESULT_SCHEMA_MISMATCH",
                    "Result field " + field.getName() + " declares the unsupported Pangrova extension "
                            + extension, null);
        }
        for (Field child : field.getChildren()) {
            requireInterpretableExtension(child);
        }
    }

    /** A Flight reader may materialize physical storage before extension registration. */
    private static boolean uuidDeclaration(Field field) {
        if (field.getType() instanceof UuidType) return true;
        if (!UuidType.EXTENSION_NAME.equals(field.getMetadata().get(EXTENSION_NAME_KEY))) return false;
        try {
            UuidType.INSTANCE.deserialize(field.getType(),
                    field.getMetadata().getOrDefault(EXTENSION_METADATA_KEY, ""));
        } catch (UnsupportedOperationException | IllegalArgumentException failure) {
            throw new TransportException("DECODE_FAILED", "Invalid canonical UUID declaration", failure);
        }
        return true;
    }

    private static VectorDeclaration vectorDeclaration(Field field, int dimension) {
        Field element = field.getChildren().get(0);
        ArrowType.FloatingPoint precision = (ArrowType.FloatingPoint) element.getType();
        return new VectorDeclaration(dimension,
                precision.getPrecision() == FloatingPointPrecision.DOUBLE
                        ? VectorElementType.FLOAT64 : VectorElementType.FLOAT32,
                field.isNullable(), element.isNullable());
    }

    private static int vectorDimension(Field field) {
        if (!isVectorField(field)) {
            return 0;
        }
        Map<String, String> metadata = field.getMetadata();
        if (!(field.getType() instanceof ArrowType.List
                || field.getType() instanceof ArrowType.FixedSizeList)
                || field.getChildren().size() != 1
                || !(field.getChildren().get(0).getType() instanceof ArrowType.FloatingPoint fp)
                || (fp.getPrecision() != FloatingPointPrecision.SINGLE
                        && fp.getPrecision() != FloatingPointPrecision.DOUBLE)) {
            throw invalidVector("VECTOR extension requires List<Float32|Float64> storage");
        }
        String encodedDimension = metadata.get(EXTENSION_METADATA_KEY);
        if (encodedDimension == null || !encodedDimension.matches("[1-9][0-9]*")) {
            throw invalidVector("VECTOR extension requires a positive decimal dimension");
        }
        try {
            int dimension = Integer.parseInt(encodedDimension);
            if (dimension > VectorLogicalType.MAX_DIMENSION) {
                throw invalidVector("VECTOR extension dimension exceeds canonical storage maximum 65535");
            }
            if (field.getType() instanceof ArrowType.FixedSizeList fixed
                    && fixed.getListSize() != dimension) {
                throw invalidVector("VECTOR extension dimension differs from storage width");
            }
            return dimension;
        } catch (NumberFormatException failure) {
            throw invalidVector("VECTOR extension dimension exceeds integer range");
        }
    }

    private static TransportException invalidVector(String message) {
        return new TransportException("DECODE_FAILED", message, null);
    }

    /**
     * The JDBC code for one result field, chosen from the SQL type the engine publishes rather than its
     * Arrow storage.
     *
     * <p>A shape outside the engine's result vocabulary is refused here instead of being narrowed to
     * {@code Types.OTHER}: a guessed code silently misrepresents every value of the column, and this decoder
     * has no faithful conversion for it either. Unsigned integers, {@code Duration} and interval storages are
     * in that set because neither the native export contract nor the coordinator's own result writer can
     * produce them, and no SQL type of this engine describes them. Every other Arrow storage is accepted:
     * temporal units because each has one SQL type and the decoder normalizes all of them, and the binary and
     * character families because staged object columns legitimately arrive as {@code LargeBinary} or
     * {@code FixedSizeBinary} under a foreign Arrow extension.</p>
     */
    static int sqlType(ArrowType type) {
        if (type instanceof ArrowType.Bool) return Types.BOOLEAN;
        if (type instanceof ArrowType.Int intType) return signedIntegerSqlType(intType);
        if (type instanceof ArrowType.FloatingPoint floatingPoint) {
            // The engine spells a 32-bit float FLOAT; Types.REAL is the JDBC code whose domain matches it,
            // which is also what the VECTOR element and ARRAY binding paths of this client already report.
            return floatingPoint.getPrecision() == FloatingPointPrecision.SINGLE ? Types.REAL : Types.DOUBLE;
        }
        if (type instanceof ArrowType.Decimal) return Types.DECIMAL;
        if (type instanceof ArrowType.Utf8 || type instanceof ArrowType.LargeUtf8) return Types.VARCHAR;
        if (type instanceof ArrowType.Binary || type instanceof ArrowType.LargeBinary) return Types.VARBINARY;
        if (type instanceof ArrowType.FixedSizeBinary) return Types.BINARY;
        if (type instanceof ArrowType.Date) return Types.DATE;
        if (type instanceof ArrowType.Time) return Types.TIME;
        if (type instanceof ArrowType.Timestamp timestamp) {
            return ArrowTemporalValues.hasTimezone(timestamp)
                    ? Types.TIMESTAMP_WITH_TIMEZONE : Types.TIMESTAMP;
        }
        if (type instanceof ArrowType.Null) return Types.NULL;
        if (isArrayType(type)) return Types.ARRAY;
        return Types.OTHER;
    }

    private static int signedIntegerSqlType(ArrowType.Int intType) {
        if (!intType.getIsSigned()) throw unsupportedStorage(intType);
        return switch (intType.getBitWidth()) {
            case 8 -> Types.TINYINT;
            case 16 -> Types.SMALLINT;
            case 32 -> Types.INTEGER;
            case 64 -> Types.BIGINT;
            default -> throw unsupportedStorage(intType);
        };
    }

    /**
     * The canonical SQL name of one result field, which is what {@link java.sql.ResultSetMetaData} publishes to
     * a client and therefore must never be the Arrow physical type.
     *
     * <p>Arrow's {@code toString()} ("Int(64)", "Timestamp(MILLISECOND, NULL)") is storage: no SQL grammar
     * accepts it, and it contradicted the {@code ARRAY(<element>)} and {@code VECTOR(<dimension>)} spellings
     * the same descriptor already carries for composites. Parameters follow the engine's own declared contract,
     * where a temporal precision is the number of fractional-second digits.</p>
     */
    private static String sqlTypeName(Field field) {
        if (uuidDeclaration(field)) return "UUID";
        int vectorDimension = vectorDimension(field);
        if (vectorDimension > 0) return vectorDeclaration(field, vectorDimension).canonicalSql();
        ArrowType type = field.getType();
        if (type instanceof ArrowType.Int intType) return signedIntegerTypeName(intType);
        if (type instanceof ArrowType.FloatingPoint floatingPoint) {
            return floatingPoint.getPrecision() == FloatingPointPrecision.SINGLE ? "FLOAT" : "DOUBLE";
        }
        if (type instanceof ArrowType.Decimal decimal) {
            return "DECIMAL(" + decimal.getPrecision() + "," + decimal.getScale() + ")";
        }
        if (type instanceof ArrowType.Bool) return "BOOLEAN";
        if (type instanceof ArrowType.Utf8 || type instanceof ArrowType.LargeUtf8) return "VARCHAR";
        if (type instanceof ArrowType.Binary || type instanceof ArrowType.LargeBinary) return "VARBINARY";
        if (type instanceof ArrowType.FixedSizeBinary fixedSizeBinary) {
            return "BINARY(" + fixedSizeBinary.getByteWidth() + ")";
        }
        if (type instanceof ArrowType.Date) return "DATE";
        if (type instanceof ArrowType.Time) return "TIME(" + resolveScale(type) + ")";
        if (type instanceof ArrowType.Timestamp timestamp) {
            return (ArrowTemporalValues.hasTimezone(timestamp) ? "TIMESTAMP_TZ(" : "TIMESTAMP(")
                    + resolveScale(timestamp) + ")";
        }
        if (type instanceof ArrowType.Null) return "NULL_ONLY";
        if (isArrayType(type)) {
            return "ARRAY(" + sqlTypeName(field.getChildren().get(0)) + ")";
        }
        if (type instanceof ArrowType.Struct) return rowTypeName(field);
        if (type instanceof ArrowType.Map) return mapTypeName(field);
        throw unsupportedStorage(type);
    }

    /** {@code ROW(field TYPE, ...)}: the same composition the engine's own type declaration prints. */
    private static String rowTypeName(Field field) {
        var fields = new StringJoiner(",", "ROW(", ")");
        for (Field child : field.getChildren()) {
            fields.add(child.getName() + " " + sqlTypeName(child));
        }
        return fields.toString();
    }

    /** A MAP field stores its entry Struct as its only child, which carries the key and value fields. */
    private static String mapTypeName(Field field) {
        if (field.getChildren().size() != 1 || field.getChildren().get(0).getChildren().size() != 2) {
            throw new TransportException("TRANSPORT_RESULT_SCHEMA_MISMATCH",
                    "Result MAP field has no key and value child pair", null);
        }
        List<Field> entries = field.getChildren().get(0).getChildren();
        return "MAP(" + sqlTypeName(entries.get(0)) + "," + sqlTypeName(entries.get(1)) + ")";
    }

    private static String signedIntegerTypeName(ArrowType.Int intType) {
        if (!intType.getIsSigned()) throw unsupportedStorage(intType);
        return switch (intType.getBitWidth()) {
            case 8 -> "TINYINT";
            case 16 -> "SMALLINT";
            case 32 -> "INTEGER";
            case 64 -> "BIGINT";
            default -> throw unsupportedStorage(intType);
        };
    }

    private static TransportException unsupportedStorage(ArrowType type) {
        return new TransportException("TRANSPORT_RESULT_SCHEMA_MISMATCH",
                "Result field declares the Arrow storage " + type
                        + ", which is not a type this engine publishes", null);
    }

    private static boolean isArrayType(ArrowType type) {
        return type instanceof ArrowType.List || type instanceof ArrowType.LargeList
                || type instanceof ArrowType.FixedSizeList;
    }

    private static int resolvePrecision(ArrowType type) {
        if (type instanceof ArrowType.Decimal decimal) return decimal.getPrecision();
        if (type instanceof ArrowType.FixedSizeBinary fixedSizeBinary) {
            return Math.toIntExact(fixedSizeBinary.getByteWidth());
        }
        if (type instanceof ArrowType.Int intType) {
            return switch (intType.getBitWidth()) {
                case 8 -> 3;
                case 16 -> 5;
                case 32 -> 10;
                case 64 -> INT64_DECIMAL_PRECISION;
                default -> 0;
            };
        }
        if (type instanceof ArrowType.FloatingPoint fp) {
            return switch (fp.getPrecision()) {
                case SINGLE -> 7;
                case DOUBLE -> DOUBLE_DECIMAL_PRECISION;
                default -> 0;
            };
        }
        if (type instanceof ArrowType.Time || type instanceof ArrowType.Timestamp) {
            // The engine declares a temporal type by its fractional-second digits, so precision and scale
            // report the same domain rather than a scale the client cannot reconcile with a zero precision.
            return resolveScale(type);
        }
        if (type instanceof ArrowType.FixedSizeList fsl) return fsl.getListSize();
        if (type instanceof ArrowType.FixedSizeBinary binary) return binary.getByteWidth();
        return 0;
    }

    private static int resolveScale(ArrowType type) {
        if (type instanceof ArrowType.Decimal decimal) return decimal.getScale();
        if (type instanceof ArrowType.Time time) return ArrowTemporalValues.fractionalDigits(time.getUnit());
        if (type instanceof ArrowType.Timestamp timestamp) {
            return ArrowTemporalValues.fractionalDigits(timestamp.getUnit());
        }
        return 0;
    }
}
