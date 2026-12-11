package org.pangrova.batch.arrow;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.extension.JsonType;
import org.apache.arrow.vector.extension.UuidType;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.types.DeclaredType;
import org.pangrova.types.TypeSignature.TypeParameter;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Writes one exact declared row image as standard Arrow stream IPC. An absent
 * top-level member is omitted from the physical schema, distinct from a present
 * null. Nested rows retain their complete declaration and may not silently lose
 * a member. The caller owns its bounded allocator and output lifetime.
 */
@Internal
public final class ArrowRowImageWriter {
    private static final int MAX_DEPTH = 32;
    private static final int MAX_FIELDS = 4096;
    private static final int DECIMAL_BITS = 128;
    private static final int TIME32_BITS = 32;
    private static final int TIME64_BITS = 64;
    private static final int MAX_DECIMAL_PRECISION = 38;
    private static final int MILLI_PRECISION = 3;
    private static final int MICRO_PRECISION = 6;
    private static final int NANO_PRECISION = 9;

    private ArrowRowImageWriter() {}

    /** Writes a one-row, self-describing stream without acquiring an independent allocation owner. */
    public static void write(DeclaredType declaration, Map<String, Object> members,
            BufferAllocator allocator, OutputStream output) throws IOException {
        Objects.requireNonNull(allocator, "owned allocator");
        Objects.requireNonNull(output, "owned bounded output");
        var fields = rowFields(declaration, 0, new FieldBudget());
        requireMembers(fields, members, false);
        List<Field> present = fields.stream().filter(field -> members.containsKey(field.getName())).toList();
        try (VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(present), allocator)) {
            for (var vector : root.getFieldVectors()) vector.setInitialCapacity(1);
            root.allocateNew();
            for (var vector : root.getFieldVectors()) {
                var value = normalize(vector.getField(), members.get(vector.getName()));
                ArrowValueWriter.forVector(vector).write(0, value);
            }
            root.setRowCount(1);
            // Arrow's writer closes its channel. The image codec cannot close its caller's output.
            try (var writer = new ArrowStreamWriter(root, null, new NonClosingOutput(output))) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
        }
    }

    private static List<Field> rowFields(DeclaredType type, int depth, FieldBudget budget) {
        if (!"ROW".equals(type.signature().base())) throw unsupported("Expected a declared row");
        return childFields(type, depth, budget);
    }

    private static List<Field> childFields(DeclaredType type, int depth, FieldBudget budget) {
        requireShape(type, type.signature().parameters().size());
        List<Field> fields = new ArrayList<>();
        var names = new HashSet<String>();
        for (int i = 0; i < type.children().size(); i++) {
            TypeParameter parameter = type.signature().parameters().get(i);
            String name = parameter.fieldName();
            if (name == null || name.isBlank() || !names.add(name)) throw unsupported("Invalid row field name");
            fields.add(field(name, type.children().get(i), depth + 1, budget));
        }
        return List.copyOf(fields);
    }

    private static Field field(String name, DeclaredType type, int depth, FieldBudget budget) {
        if (depth > MAX_DEPTH) throw unsupported("Row image nesting exceeds its declaration bound");
        budget.visit();
        return switch (type.signature().base()) {
            case "ROW" -> field(name, type, ArrowType.Struct.INSTANCE, rowFields(type, depth, budget));
            case "ARRAY" -> collection(name, type, depth, budget);
            case "MAP" -> map(name, type, depth, budget);
            default -> scalar(name, type);
        };
    }

    private static Field collection(String name, DeclaredType type, int depth, FieldBudget budget) {
        requireShape(type, 1);
        return field(name, type, ArrowType.List.INSTANCE,
                List.of(field(ListVector.DATA_VECTOR_NAME, type.children().get(0), depth + 1, budget)));
    }

    private static Field map(String name, DeclaredType type, int depth, FieldBudget budget) {
        requireShape(type, 2);
        var key = type.children().get(0);
        if (key.nullable() || !key.children().isEmpty()) throw unsupported("Map requires a non-null scalar key");
        var entry = new Field(MapVector.DATA_VECTOR_NAME, FieldType.notNullable(ArrowType.Struct.INSTANCE),
                List.of(field(MapVector.KEY_NAME, key, depth + 1, budget),
                        field(MapVector.VALUE_NAME, type.children().get(1), depth + 1, budget)));
        return field(name, type, new ArrowType.Map(false), List.of(entry));
    }

    private static void requireShape(DeclaredType type, int children) {
        var parameters = type.signature().parameters();
        if (parameters.size() != children || type.children().size() != children) {
            throw unsupported("Row image declaration has inconsistent children");
        }
        for (int i = 0; i < children; i++) {
            if (!type.children().get(i).signature().equals(parameters.get(i).typeSignature())) {
                throw unsupported("Row image declaration has inconsistent child type");
            }
        }
    }

    private static Field scalar(String name, DeclaredType type) {
        if (!type.children().isEmpty()) throw unsupported("Scalar row image declaration has children");
        String base = type.signature().base();
        if (!List.of("VARCHAR", "DECIMAL", "TIME", "TIMESTAMP", "TIMESTAMP_TZ").contains(base)) {
            requireParameters(type, 0);
        }
        if ("JSON".equals(base)) {
            var extension = new JsonType(ArrowType.Utf8.INSTANCE);
            // Keep the exact producer text as the standard Arrow semantic JSON extension.
            return new Field(name, new FieldType(type.nullable(), extension.storageType(), null,
                    Map.of("ARROW:extension:name", JsonType.EXTENSION_NAME,
                            "ARROW:extension:metadata", extension.serialize())), List.of());
        }
        if ("UUID".equals(base)) {
            // Standard Arrow UUID retains a 16-byte value with its semantic declaration,
            // even before the extension registry is initialized.
            return new Field(name, new FieldType(type.nullable(), UuidType.STORAGE_TYPE, null,
                    Map.of("ARROW:extension:name", UuidType.EXTENSION_NAME,
                            "ARROW:extension:metadata", UuidType.INSTANCE.serialize())), List.of());
        }
        ArrowType arrow = switch (base) {
            case "TINYINT" -> new ArrowType.Int(Byte.SIZE, true);
            case "SMALLINT" -> new ArrowType.Int(Short.SIZE, true);
            case "INTEGER" -> new ArrowType.Int(Integer.SIZE, true);
            case "BIGINT" -> new ArrowType.Int(Long.SIZE, true);
            case "FLOAT" -> new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
            case "DOUBLE" -> new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
            case "BOOLEAN" -> ArrowType.Bool.INSTANCE;
            case "VARCHAR" -> {
                requireParameters(type, 1);
                if (parameter(type, 0) != Integer.MAX_VALUE) {
                    throw unsupported("Row image VARCHAR must have an unbounded source declaration");
                }
                yield ArrowType.Utf8.INSTANCE;
            }
            case "VARBINARY" -> ArrowType.Binary.INSTANCE;
            case "DATE" -> new ArrowType.Date(DateUnit.DAY);
            case "TIME" -> time(type);
            case "TIMESTAMP" -> timestamp(type, null);
            case "TIMESTAMP_TZ" -> timestamp(type, "UTC");
            case "DECIMAL" -> decimal(type);
            default -> throw unsupported("Unsupported declared Arrow image type: " + type.signature().base());
        };
        return field(name, type, arrow, List.of());
    }

    private static ArrowType time(DeclaredType type) {
        // Unparameterized SQL TIME retains its existing microsecond domain.
        // Source-image declarations preserve the producer's actual precision and Arrow width.
        if (type.signature().parameters().isEmpty()) {
            return new ArrowType.Time(TimeUnit.MICROSECOND, TIME64_BITS);
        }
        requireParameters(type, 1);
        return switch (parameter(type, 0)) {
            case MILLI_PRECISION -> new ArrowType.Time(TimeUnit.MILLISECOND, TIME32_BITS);
            case MICRO_PRECISION -> new ArrowType.Time(TimeUnit.MICROSECOND, TIME64_BITS);
            case NANO_PRECISION -> new ArrowType.Time(TimeUnit.NANOSECOND, TIME64_BITS);
            default -> throw unsupported("Unsupported source-image TIME precision");
        };
    }

    private static ArrowType timestamp(DeclaredType type, String timezone) {
        requireParameters(type, 1);
        int precision = parameter(type, 0);
        TimeUnit unit = switch (precision) {
            case 0 -> TimeUnit.SECOND;
            case MILLI_PRECISION -> TimeUnit.MILLISECOND;
            case MICRO_PRECISION -> TimeUnit.MICROSECOND;
            case NANO_PRECISION -> TimeUnit.NANOSECOND;
            default -> throw unsupported("Unsupported timestamp precision");
        };
        return new ArrowType.Timestamp(unit, timezone);
    }

    private static ArrowType decimal(DeclaredType type) {
        requireParameters(type, 2);
        int precision = parameter(type, 0);
        int scale = parameter(type, 1);
        if (precision <= 0 || precision > MAX_DECIMAL_PRECISION || scale < 0 || scale > precision) {
            throw unsupported("Unsupported decimal precision or scale");
        }
        return new ArrowType.Decimal(precision, scale, DECIMAL_BITS);
    }

    private static void requireParameters(DeclaredType type, int count) {
        if (type.signature().parameters().size() != count) {
            throw unsupported("Declared scalar has inconsistent parameters");
        }
    }

    private static int parameter(DeclaredType type, int ordinal) {
        var result = type.signature().parameters().get(ordinal).longValue();
        if (result == null) throw unsupported("Declared type requires a numeric parameter");
        return Math.toIntExact(result);
    }

    private static Field field(String name, DeclaredType type, ArrowType arrow, List<Field> children) {
        return new Field(name, new FieldType(type.nullable(), arrow, null), children);
    }

    private static void requireMembers(List<Field> fields, Map<?, ?> members, boolean complete) {
        var names = new HashSet<String>();
        for (var field : fields) names.add(field.getName());
        if (!names.containsAll(members.keySet()) || (complete && !members.keySet().containsAll(names))) {
            throw unsupported("Row image membership differs from its declared fields");
        }
    }

    private static Object normalize(Field field, Object value) {
        if (value == null) return null;
        ArrowType type = field.getType();
        if (type instanceof ArrowType.Struct) return normalizeRow(field, (Map<?, ?>) value);
        if (type instanceof ArrowType.Map) return normalizeMap(field, (Map<?, ?>) value);
        if (type instanceof ArrowType.List) {
            return ((List<?>) value).stream().map(item -> normalize(field.getChildren().get(0), item)).toList();
        }
        if (type instanceof ArrowType.Int integer) return normalizeInteger(integer, value);
        if (type instanceof JsonType
                || JsonType.EXTENSION_NAME.equals(field.getMetadata().get("ARROW:extension:name"))) {
            if (!(value instanceof String text) || !StandardCharsets.UTF_8.newEncoder().canEncode(text)) {
                throw unsupported("JSON image needs its exact source UTF-8 text");
            }
            CanonicalJsonMapper.requireJsonDocument(text);
            return text;
        }
        if (type instanceof UuidType
                || UuidType.EXTENSION_NAME.equals(field.getMetadata().get("ARROW:extension:name"))) {
            return normalizeUuid(value);
        }
        return value;
    }

    private static List<Object> normalizeRow(Field field, Map<?, ?> members) {
        requireMembers(field.getChildren(), members, true);
        return field.getChildren().stream().map(child -> normalize(child, members.get(child.getName()))).toList();
    }

    private static List<?> normalizeMap(Field field, Map<?, ?> members) {
        var pair = field.getChildren().get(0).getChildren();
        return members.entrySet().stream().map(entry -> Arrays.asList(normalize(pair.get(0), entry.getKey()),
                normalize(pair.get(1), entry.getValue()))).toList();
    }

    private static UUID normalizeUuid(Object value) {
        if (value instanceof UUID uuid) return uuid;
        // The declared Debezium UUID's literal wire type is STRING. Do not
        // infer UUID from any ordinary string column or silently change its value.
        if (!(value instanceof String text)) throw unsupported("UUID image needs its canonical source value");
        UUID uuid = UUID.fromString(text);
        if (!uuid.toString().equals(text)) throw unsupported("UUID image needs its canonical source value");
        return uuid;
    }

    private static Object normalizeInteger(ArrowType.Int integer, Object value) {
        if (!(value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long)) {
            throw unsupported("Arrow image integer requires an exact integral value");
        }
        long number = ((Number) value).longValue();
        return switch (integer.getBitWidth()) {
            case Byte.SIZE -> {
                if (number < Byte.MIN_VALUE || number > Byte.MAX_VALUE) throw unsupported("TINYINT overflow");
                yield Byte.valueOf((byte) number);
            }
            case Short.SIZE -> {
                if (number < Short.MIN_VALUE || number > Short.MAX_VALUE) throw unsupported("SMALLINT overflow");
                yield Short.valueOf((short) number);
            }
            case Integer.SIZE -> Integer.valueOf(Math.toIntExact(number));
            case Long.SIZE -> Long.valueOf(number);
            default -> throw unsupported("Unsupported integer width");
        };
    }

    private static IllegalArgumentException unsupported(String message) {
        return new IllegalArgumentException(message);
    }

    private static final class FieldBudget {
        private int remaining = MAX_FIELDS;

        private void visit() {
            if (remaining-- <= 0) throw unsupported("Too many declared row image fields");
        }
    }

    private static final class NonClosingOutput extends OutputStream {
        private final OutputStream output;

        private NonClosingOutput(OutputStream output) {
            this.output = output;
        }

        @Override
        public void write(int value) throws IOException {
            output.write(value);
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            output.write(bytes, offset, length);
        }
    }
}
