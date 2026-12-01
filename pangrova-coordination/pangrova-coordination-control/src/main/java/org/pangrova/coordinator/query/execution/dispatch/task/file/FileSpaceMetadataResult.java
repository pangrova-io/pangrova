package org.pangrova.coordinator.query.execution.dispatch.task.file;

import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Declares native FILE-space result types independently of whether rows are present. */
final class FileSpaceMetadataResult {
    private FileSpaceMetadataResult() {}

    static StatementResult of(List<TypedRow> rows, List<String> columns, Map<String, PangrovaType> typedColumns) {
        var types = new LinkedHashMap<String, PangrovaType>();
        for (String column : columns) {
            types.put(column, typedColumns.getOrDefault(column, PangrovaType.VARCHAR));
        }
        if (!columns.containsAll(typedColumns.keySet())) {
            throw new IllegalArgumentException("FILE metadata type must identify a declared result column");
        }
        return new StatementResult(rows, columns, null, StatementCategory.QUERY, types);
    }
}
