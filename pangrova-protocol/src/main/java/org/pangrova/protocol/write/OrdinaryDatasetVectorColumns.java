package org.pangrova.protocol.write;

import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetSchemaProfile;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.OrdinaryDatasetVectorColumn;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;

import java.util.ArrayList;
import java.util.List;

/** Exact projection of only the connector-declared ordinary VECTOR columns. */
public final class OrdinaryDatasetVectorColumns {
    private OrdinaryDatasetVectorColumns() {}

    /** The same frozen handle is independently decoded by the actual Worker. */
    public static List<OrdinaryDatasetVectorColumn> encode(ConnectorOutputTableHandle handle) {
        if (handle.nativeDatasetSchemaProfile() != NativeDatasetSchemaProfile.ORDINARY_VECTOR) {
            return List.of();
        }
        var columns = handle.nativeDatasetFileColumns();
        var allocation = handle.nativeWriteAllocation().orElseThrow();
        if (handle.nativeDatasetFileLimits().isEmpty()
                || !columns.stream().map(column -> column.name()).toList().equals(allocation.writeColumnNames())) {
            throw new IllegalArgumentException("Ordinary VECTOR declaration differs from the exact output allocation");
        }
        var result = new ArrayList<OrdinaryDatasetVectorColumn>();
        for (int ordinal = 0; ordinal < columns.size(); ordinal++) {
            var column = columns.get(ordinal);
            if (column.type() != PangrovaType.VECTOR) continue;
            if (!(column.parameterizedType() instanceof VectorType vector)) {
                throw new IllegalArgumentException("Ordinary VECTOR requires its exact declared element type");
            }
            var element = switch (vector.elementType()) {
                case FLOAT -> VectorLogicalType.FLOAT32;
                case DOUBLE -> VectorLogicalType.FLOAT64;
            };
            var logical = VectorLogicalType.create(vector.dimension(), element, true, false);
            result.add(OrdinaryDatasetVectorColumn.newBuilder().setColumnOrdinal(ordinal).setType(logical).build());
        }
        if (result.isEmpty()) {
            throw new IllegalArgumentException("Ordinary VECTOR schema profile lacks a declared VECTOR column");
        }
        return List.copyOf(result);
    }
}
