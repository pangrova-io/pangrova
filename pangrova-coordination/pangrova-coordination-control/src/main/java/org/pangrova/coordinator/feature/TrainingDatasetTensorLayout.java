package org.pangrova.coordinator.feature;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Fixed-size, uncompressed C-order tensor carried by an original Dataset VARBINARY column. */
public record TrainingDatasetTensorLayout(String column, String dtype, List<Integer> shape, List<String> axes,
        String byteOrder, String unit, int byteLength) {
    static final String FIELD = "tensor_columns";
    private static final int MAX_RANK = 8;
    private static final int MAX_COLUMNS = 32;
    private static final int MAX_DIMENSION = 16 * 1024 * 1024;
    private static final int MAX_BYTES = 16 * 1024 * 1024;
    private static final Set<String> FIELDS = Set.of("dtype", "shape", "axes", "byte_order", "unit");
    private static final Map<String, Integer> BYTE_WIDTH = Map.ofEntries(
            Map.entry("int8", 1), Map.entry("uint8", 1), Map.entry("int16", 2), Map.entry("uint16", 2),
            Map.entry("int32", 4), Map.entry("uint32", 4), Map.entry("int64", 8), Map.entry("uint64", 8),
            Map.entry("float16", 2), Map.entry("float32", 4), Map.entry("float64", 8));

    public TrainingDatasetTensorLayout {
        shape = List.copyOf(shape);
        axes = List.copyOf(axes);
    }

    static List<TrainingDatasetTensorLayout> read(JsonNode root) {
        JsonNode declared = root.get(FIELD);
        if (declared == null) {
            return List.of();
        }
        if (!declared.isObject() || declared.isEmpty() || declared.size() > MAX_COLUMNS) {
            throw invalid();
        }
        var result = new ArrayList<TrainingDatasetTensorLayout>();
        declared.fields().forEachRemaining(field -> {
            String column = field.getKey();
            if (!"VARBINARY".equals(root.path("schema").path(column).textValue())) {
                throw new IllegalArgumentException("Fixed Tensor Dataset column requires declared VARBINARY");
            }
            result.add(readColumn(column, field.getValue()));
        });
        return List.copyOf(result);
    }

    private static TrainingDatasetTensorLayout readColumn(String column, JsonNode descriptor) {
        var keys = new HashSet<String>();
        descriptor.fieldNames().forEachRemaining(keys::add);
        if (!descriptor.isObject() || !keys.equals(FIELDS)) {
            throw invalid();
        }
        String dtype = exactText(descriptor.path("dtype"));
        Integer width = BYTE_WIDTH.get(dtype);
        String byteOrder = exactText(descriptor.path("byte_order"));
        String unit = exactText(descriptor.path("unit"));
        var dimensions = descriptor.path("shape");
        var axisNames = descriptor.path("axes");
        if (width == null || (!"little".equals(byteOrder) && !"big".equals(byteOrder))
                || !unit.matches("[A-Za-z0-9][A-Za-z0-9_./*^%-]{0,31}")
                || !dimensions.isArray() || dimensions.size() > MAX_RANK
                || !axisNames.isArray() || dimensions.size() != axisNames.size()) {
            throw invalid();
        }
        var shape = new ArrayList<Integer>();
        var axes = new ArrayList<String>();
        for (int i = 0; i < dimensions.size(); i++) {
            var dimension = dimensions.get(i);
            String axis = exactText(axisNames.get(i));
            if (!dimension.isIntegralNumber() || !dimension.canConvertToInt()
                    || dimension.intValue() < 0 || dimension.intValue() > MAX_DIMENSION
                    || !axis.matches("[A-Za-z_][A-Za-z0-9_]{0,31}") || axes.contains(axis)) {
                throw invalid();
            }
            shape.add(dimension.intValue());
            axes.add(axis);
        }
        int boundedStrideSpan = width;
        for (int dimension : shape) {
            int visibleDimension = Math.max(1, dimension);
            if (boundedStrideSpan > MAX_BYTES / visibleDimension) {
                throw invalid();
            }
            boundedStrideSpan *= visibleDimension;
        }
        int bytes = shape.contains(0) ? 0 : boundedStrideSpan;
        return new TrainingDatasetTensorLayout(column, dtype, shape, axes, byteOrder, unit, bytes);
    }

    private static String exactText(JsonNode value) {
        if (!value.isTextual() || value.textValue().isBlank()) {
            throw invalid();
        }
        return value.textValue();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid fixed Tensor Dataset layout");
    }
}
