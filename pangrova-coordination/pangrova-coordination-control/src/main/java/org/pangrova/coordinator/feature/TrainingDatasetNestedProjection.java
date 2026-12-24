package org.pangrova.coordinator.feature;

import io.substrait.proto.NamedStruct;
import io.substrait.proto.Type;
import org.pangrova.parser.api.ast.type.DataTypeSpec;
import org.pangrova.parser.build.type.RawSqlTypeParser;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.types.enums.PangrovaType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** One bounded logical-to-physical verifier for Dataset arrays and named sample structs. */
final class TrainingDatasetNestedProjection {
    private static final int MAX_TYPE_DEPTH = 8;
    private static final int MAX_TYPE_CHARACTERS = 4096;
    private static final int MAX_STRUCT_FIELDS = 32;

    private TrainingDatasetNestedProjection() {}

    static boolean declared(String name) {
        String trimmed = name.stripLeading();
        return trimmed.regionMatches(true, 0, "ARRAY", 0, "ARRAY".length())
                || trimmed.regionMatches(true, 0, "STRUCT", 0, "STRUCT".length());
    }

    static void verifyDeclaration(String declaration) {
        schemaOf(declaration);
    }

    static boolean matches(String declared, String compiledName, NamedStruct schema, int ordinal) {
        var expected = schemaOf(declared);
        return expected.equals(schemaOf(compiledName))
                && expected.matches(schema.getStruct().getTypes(ordinal), schema, ordinal, List.of());
    }

    private static Shape schemaOf(String declaration) {
        if (declaration.length() > MAX_TYPE_CHARACTERS) {
            throw new IllegalArgumentException(
                    "Nested Training Dataset ARRAY/STRUCT declaration exceeds its size bound");
        }
        // Bound the parser recursion before parsing. A doubled quote in a SQL
        // identifier flips the state twice; parentheses in identifiers are data.
        int depth = 0;
        boolean quoted = false;
        for (int i = 0; i < declaration.length(); i++) {
            char value = declaration.charAt(i);
            if (value == '"') {
                quoted = !quoted;
            } else if (!quoted && value == '(') {
                if (++depth > MAX_TYPE_DEPTH) {
                    throw new IllegalArgumentException("Nested Training Dataset ARRAY/STRUCT exceeds its depth bound");
                }
            } else if (!quoted && value == ')' && --depth < 0) {
                throw new IllegalArgumentException("Unbalanced Training Dataset ARRAY/STRUCT declaration");
            }
        }
        try {
            Shape shape = shapeOf(RawSqlTypeParser.parse(declaration));
            if (shape instanceof Scalar) {
                throw new IllegalArgumentException("Expected a nested ARRAY/STRUCT type");
            }
            return shape;
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Unsupported Training Dataset ARRAY/STRUCT declaration", invalid);
        }
    }

    private static Shape shapeOf(DataTypeSpec spec) {
        if (spec instanceof DataTypeSpec.ArrayType array) {
            return new ArrayShape(shapeOf(array.elementType()));
        }
        if (spec instanceof DataTypeSpec.StructType struct) {
            if (struct.fields().size() > MAX_STRUCT_FIELDS) {
                throw new IllegalArgumentException("Training Dataset STRUCT exceeds its width bound");
            }
            var names = new HashSet<String>();
            var fields = new ArrayList<ProjectedField>();
            for (var field : struct.fields()) {
                if (field.name().isBlank() || !names.add(field.name())) {
                    throw new IllegalArgumentException("Training Dataset STRUCT has missing or repeated field names");
                }
                fields.add(new ProjectedField(field.name(), shapeOf(field.type())));
            }
            if (fields.size() == 2 && fields.get(0).name().equalsIgnoreCase("data")
                    && fields.get(1).name().equalsIgnoreCase("uri")
                    && fields.get(0).type().equals(new Scalar(PangrovaType.VARBINARY))
                    && fields.get(1).type().equals(new Scalar(PangrovaType.VARCHAR))) {
                throw new IllegalArgumentException(
                        "Managed Blob rows must use the dedicated retained snapshot contract");
            }
            return new StructShape(List.copyOf(fields));
        }
        if (spec instanceof DataTypeSpec.PrimitiveType primitive && primitive.declaredLength().isEmpty()) {
            PangrovaType kind = PangrovaType.fromSqlTypeName(primitive.baseType().name());
            return switch (kind) {
                case BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, DOUBLE, VARCHAR,
                        DATE, TIME, TIMESTAMP, VARBINARY -> new Scalar(kind);
                default -> throw new IllegalArgumentException("Unsupported Training Dataset nested scalar");
            };
        }
        throw new IllegalArgumentException(
                "Nested Training Dataset does not admit FILE, VECTOR, MAP or parameterized types");
    }

    private static List<Integer> descend(List<Integer> path, int child) {
        var next = new ArrayList<Integer>(path.size() + 1);
        next.addAll(path);
        next.add(child);
        return List.copyOf(next);
    }

    private sealed interface Shape permits ArrayShape, StructShape, Scalar {
        boolean matches(Type type, NamedStruct schema, int ordinal, List<Integer> path);
    }

    private record ArrayShape(Shape element) implements Shape {
        @Override
        public boolean matches(Type type, NamedStruct schema, int ordinal, List<Integer> path) {
            return type.hasList() && element.matches(type.getList().getType(), schema, ordinal, descend(path, 0));
        }
    }

    private record ProjectedField(String name, Shape type) {}

    private record StructShape(List<ProjectedField> fields) implements Shape {
        @Override
        public boolean matches(Type type, NamedStruct schema, int ordinal, List<Integer> path) {
            if (!type.hasStruct() || fields.size() != type.getStruct().getTypesCount()) return false;
            for (int i = 0; i < fields.size(); i++) {
                List<Integer> childPath = descend(path, i);
                var field = fields.get(i);
                if (!field.name().equals(SubstraitRelationLayout.nameAtTypePath(schema, ordinal, childPath))
                        || !field.type().matches(type.getStruct().getTypes(i), schema, ordinal, childPath)) {
                    return false;
                }
            }
            return true;
        }
    }

    private record Scalar(PangrovaType kind) implements Shape {
        @Override
        public boolean matches(Type type, NamedStruct schema, int ordinal, List<Integer> path) {
            return switch (kind) {
                case BOOLEAN -> type.hasBool();
                case TINYINT -> type.hasI8();
                case SMALLINT -> type.hasI16();
                case INTEGER -> type.hasI32();
                case BIGINT -> type.hasI64();
                case FLOAT -> type.hasFp32();
                case DOUBLE -> type.hasFp64();
                case VARCHAR -> type.hasString();
                case VARBINARY -> type.hasBinary();
                case DATE -> type.hasDate();
                case TIME -> type.hasPrecisionTime();
                case TIMESTAMP -> type.hasPrecisionTimestamp();
                default -> false;
            };
        }
    }
}
