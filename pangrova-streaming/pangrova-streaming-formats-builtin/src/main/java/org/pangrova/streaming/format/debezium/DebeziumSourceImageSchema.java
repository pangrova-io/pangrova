package org.pangrova.streaming.format.debezium;

import org.pangrova.streaming.format.debezium.exception.UnsupportedDebeziumSchemaException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.data.Timestamp;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.cdc.CdcSourceImageSchema;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.types.DeclaredType;
import org.pangrova.types.TypeSignature;
import org.pangrova.types.TypeSignature.TypeParameter;
import org.pangrova.types.primitive.VarcharType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Projects only actual supported Kafka Connect source-image schemas. */
final class DebeziumSourceImageSchema {
    private static final int MAX_DEPTH = 32;
    private static final int MAX_FIELDS = 4096;
    private static final int MAX_DECIMAL_PRECISION = 38;
    private static final int MILLI_PRECISION = 3;
    private static final int MICRO_PRECISION = 6;
    private static final int NANO_PRECISION = 9;
    private static final Set<String> DATE_TYPES = Set.of(Date.LOGICAL_NAME, "io.debezium.time.Date");

    private DebeziumSourceImageSchema() {}

    static Optional<CdcSourceImageSchema> observe(ObjectMapper mapper, SourceRecord record) {
        if (record.value() == null) {
            return Optional.empty();
        }
        try {
            JsonNode root = mapper.readTree(record.value());
            if (root == null || !root.isObject() || !root.has("payload")) {
                return Optional.empty();
            }
            JsonNode schema = root.path("schema");
            if (!"struct".equals(schema.path("type").asText())) {
                return Optional.empty();
            }
            var before = field(schema, "before");
            var after = field(schema, "after");
            if (!"struct".equals(before.path("type").asText())
                    || !"struct".equals(after.path("type").asText())) {
                return Optional.empty();
            }
            var budget = new DeclarationBudget();
            var declarations = new CdcSourceImageSchema.Images(
                    declared(before, 0, budget), declared(after, 0, budget));
            return Optional.of(new CdcSourceImageSchema(Sha256Digests.sha256Hex(record.value()),
                    Sha256Digests.sha256Hex(mapper.writeValueAsBytes(schema)), List.of(declarations)));
        } catch (IOException | UnsupportedDebeziumSchemaException unavailable) {
            // The ordinary decoder is unchanged. A real-time sink cannot use
            // an incomplete or unsupported declaration as an image contract.
            return Optional.empty();
        }
    }

    private static JsonNode field(JsonNode schema, String wanted) {
        JsonNode found = null;
        for (JsonNode child : schema.path("fields")) {
            if (wanted.equals(child.path("field").asText())) {
                if (found != null) throw new UnsupportedDebeziumSchemaException();
                found = child;
            }
        }
        if (found == null) throw new UnsupportedDebeziumSchemaException();
        return found;
    }

    private static DeclaredType declared(JsonNode schema, int depth, DeclarationBudget budget) {
        budget.visit();
        if (depth > MAX_DEPTH || !schema.path("optional").isBoolean()) {
            throw new UnsupportedDebeziumSchemaException();
        }
        boolean nullable = schema.path("optional").booleanValue();
        String kind = schema.path("type").asText("");
        String name = schema.path("name").asText("");
        if (Decimal.LOGICAL_NAME.equals(name)) {
            requireKind(kind, "bytes");
            return decimal(schema, nullable);
        }
        if (DATE_TYPES.contains(name)) {
            requireKind(kind, "int32");
            return scalar("DATE", nullable);
        }
        DeclaredType time = time(name, kind, nullable);
        if (time != null) return time;
        DeclaredType timestamp = timestamp(name, kind, nullable);
        if (timestamp != null) return timestamp;
        if ("io.debezium.data.Json".equals(name)) {
            requireKind(kind, "string");
            return scalar("JSON", nullable);
        }
        if ("io.debezium.data.Uuid".equals(name)) {
            requireKind(kind, "string");
            return scalar("UUID", nullable);
        }
        if ("io.debezium.data.Bits".equals(name) && "bytes".equals(kind)) {
            return scalar("VARBINARY", nullable);
        }
        if (!name.isEmpty() && (!"struct".equals(kind) || "io.debezium.data.VariableScaleDecimal".equals(name))) {
            throw new UnsupportedDebeziumSchemaException();
        }
        return structuralOrPrimitive(schema, nullable, kind, depth, budget);
    }

    private static DeclaredType structuralOrPrimitive(JsonNode schema, boolean nullable, String kind, int depth,
            DeclarationBudget budget) {
        return switch (kind) {
            case "struct" -> row(schema, nullable, depth, budget);
            case "array" -> collection("ARRAY", nullable,
                    List.of(declared(schema.path("items"), depth + 1, budget)));
            case "map" -> map(schema, nullable, depth, budget);
            case "int8" -> scalar("TINYINT", nullable);
            case "int16" -> scalar("SMALLINT", nullable);
            case "int32" -> scalar("INTEGER", nullable);
            case "int64" -> scalar("BIGINT", nullable);
            case "float" -> scalar("FLOAT", nullable);
            case "double" -> scalar("DOUBLE", nullable);
            case "boolean" -> scalar("BOOLEAN", nullable);
            case "bytes" -> scalar("VARBINARY", nullable);
            case "string" -> new DeclaredType(VarcharType.UNBOUNDED.getTypeSignature(), nullable, List.of());
            default -> throw new UnsupportedDebeziumSchemaException();
        };
    }

    private static DeclaredType row(JsonNode schema, boolean nullable, int depth, DeclarationBudget budget) {
        JsonNode fields = schema.path("fields");
        if (!fields.isArray() || fields.isEmpty() || fields.size() > MAX_FIELDS) {
            throw new UnsupportedDebeziumSchemaException();
        }
        List<DeclaredType> children = new ArrayList<>();
        List<TypeParameter> parameters = new ArrayList<>();
        var names = new HashSet<String>();
        for (JsonNode field : fields) {
            String name = field.path("field").asText("");
            if (name.isBlank() || !names.add(name)) throw new UnsupportedDebeziumSchemaException();
            var child = declared(field, depth + 1, budget);
            children.add(child);
            parameters.add(TypeParameter.ofNamedType(name, child.signature()));
        }
        return new DeclaredType(new TypeSignature("ROW", parameters), nullable, children);
    }

    private static DeclaredType map(JsonNode schema, boolean nullable, int depth, DeclarationBudget budget) {
        var key = declared(schema.path("keys"), depth + 1, budget);
        var value = declared(schema.path("values"), depth + 1, budget);
        if (key.nullable() || !key.children().isEmpty() || "VARBINARY".equals(key.signature().base())) {
            throw new UnsupportedDebeziumSchemaException();
        }
        return collection("MAP", nullable, List.of(key, value));
    }

    private static DeclaredType collection(String base, boolean nullable, List<DeclaredType> children) {
        var signature = new TypeSignature(base,
                children.stream().map(child -> TypeParameter.ofType(child.signature())).toList());
        return new DeclaredType(signature, nullable, children);
    }

    private static DeclaredType scalar(String base, boolean nullable) {
        return new DeclaredType(new TypeSignature(base), nullable, List.of());
    }

    private static DeclaredType decimal(JsonNode schema, boolean nullable) {
        JsonNode parameters = schema.path("parameters");
        int scale = number(parameters.path(Decimal.SCALE_FIELD));
        int precision = number(parameters.path("connect.decimal.precision"));
        if (precision <= 0 || precision > MAX_DECIMAL_PRECISION || scale < 0 || scale > precision) {
            throw new UnsupportedDebeziumSchemaException();
        }
        return new DeclaredType(new TypeSignature("DECIMAL",
                List.of(TypeParameter.ofLong(precision), TypeParameter.ofLong(scale))), nullable, List.of());
    }

    private static int number(JsonNode node) {
        try {
            if (node.isIntegralNumber() && node.canConvertToInt()) return node.intValue();
            if (node.isTextual()) return Integer.parseInt(node.textValue());
        } catch (NumberFormatException malformed) {
            throw new UnsupportedDebeziumSchemaException();
        }
        throw new UnsupportedDebeziumSchemaException();
    }

    private static DeclaredType time(String name, String kind, boolean nullable) {
        int precision = switch (name) {
            case Time.LOGICAL_NAME, "io.debezium.time.Time" -> MILLI_PRECISION;
            case "io.debezium.time.MicroTime" -> MICRO_PRECISION;
            case "io.debezium.time.NanoTime" -> NANO_PRECISION;
            default -> -1;
        };
        if (precision < 0) return null;
        requireKind(kind, precision == MILLI_PRECISION ? "int32" : "int64");
        return new DeclaredType(new TypeSignature("TIME", List.of(TypeParameter.ofLong(precision))),
                nullable, List.of());
    }

    private static DeclaredType timestamp(String name, String kind, boolean nullable) {
        int precision = switch (name) {
            case Timestamp.LOGICAL_NAME, "io.debezium.time.Timestamp" -> MILLI_PRECISION;
            case "io.debezium.time.MicroTimestamp" -> MICRO_PRECISION;
            case "io.debezium.time.NanoTimestamp", "io.debezium.time.ZonedTimestamp" -> NANO_PRECISION;
            default -> -1;
        };
        if (precision < 0) return null;
        boolean zoned = "io.debezium.time.ZonedTimestamp".equals(name);
        requireKind(kind, zoned ? "string" : "int64");
        String base = zoned ? "TIMESTAMP_TZ" : "TIMESTAMP";
        return new DeclaredType(new TypeSignature(base, List.of(TypeParameter.ofLong(precision))), nullable, List.of());
    }

    private static void requireKind(String actual, String expected) {
        if (!expected.equals(actual)) throw new UnsupportedDebeziumSchemaException();
    }

    private static final class DeclarationBudget {
        private int remaining = MAX_FIELDS;

        private void visit() {
            if (remaining-- <= 0) throw new UnsupportedDebeziumSchemaException();
        }
    }

}
