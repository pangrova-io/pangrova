package org.pangrova.coordinator.feature;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Immutable variable tensor: original binary values and their projected integer-list shapes. */
public record TrainingDatasetVariableTensorLayout(String column, String shapeColumn, String dtype,
        List<String> axes, String byteOrder, String unit) {
    static final String FIELD = "variable_tensor_columns";
    private static final Set<String> FIELDS = Set.of("shape_column", "dtype", "axes", "byte_order", "unit");

    public TrainingDatasetVariableTensorLayout {
        axes = List.copyOf(axes);
    }

    static List<TrainingDatasetVariableTensorLayout> read(JsonNode root) {
        var declarations = root.get(FIELD);
        if (declarations == null) {
            return List.of();
        }
        var fixed = TrainingDatasetTensorLayout.read(root);
        if (!declarations.isObject() || declarations.isEmpty()
                || declarations.size() + fixed.size() > TrainingDatasetTensorLayout.MAX_COLUMNS) {
            throw invalid();
        }
        var result = new ArrayList<TrainingDatasetVariableTensorLayout>();
        declarations.fields().forEachRemaining(field -> {
            String column = field.getKey();
            var descriptor = field.getValue();
            var keys = new HashSet<String>();
            descriptor.fieldNames().forEachRemaining(keys::add);
            String shapeColumn = descriptor.path("shape_column").textValue();
            var schema = root.path("schema");
            if (!descriptor.isObject() || !keys.equals(FIELDS) || shapeColumn == null || column.equals(shapeColumn)
                    || !"VARBINARY".equals(schema.path(column).textValue())
                    || !"ARRAY(INTEGER)".equals(schema.path(shapeColumn).textValue())
                    || fixed.stream().anyMatch(layout -> layout.column().equals(column))) {
                throw invalid();
            }
            var shape = JsonNodeFactory.instance.arrayNode();
            var axes = descriptor.path("axes");
            if (!axes.isArray() || axes.isEmpty() || axes.size() > 8) {
                throw invalid();
            }
            axes.forEach(ignored -> shape.add(0));
            var normalized = ((ObjectNode) descriptor).deepCopy();
            normalized.remove("shape_column");
            normalized.set("shape", shape);
            var validated = TrainingDatasetTensorLayout.readColumn(column, normalized);
            result.add(new TrainingDatasetVariableTensorLayout(column, shapeColumn, validated.dtype(),
                    validated.axes(), validated.byteOrder(), validated.unit()));
        });
        return List.copyOf(result);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid variable tensor Dataset layout or integer-list projection");
    }
}
