package org.pangrova.testing.integration.e2e.connector;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.stats.SimpleStatsEvolutions;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.InternalRowUtils;

import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** The SDK FilesTable renders byte-array bounds as Java object identities rather than values. */
final class PaimonFileStatisticsOracle {
    private PaimonFileStatisticsOracle() {}

    static void canonicalizeBinaryBounds(FileStoreTable table, List<Map<String, Object>> rows) {
        var byPath = new HashMap<String, Map<String, Object>>();
        for (var row : rows) {
            String path = (String) row.get("file_path");
            if (path == null || byPath.putIfAbsent(path, row) != null) {
                throw new AssertionError("Missing or duplicate SDK file path: " + path);
            }
        }
        var schemas = table.schemaManager();
        var evolutions = new SimpleStatsEvolutions(id -> schemas.schema(id).fields(), table.schema().id());
        // Match the official FilesTable scan, including level zero files.
        for (var split : table.newScan().withLevelFilter(level -> true).plan().splits()) {
            var data = (DataSplit) split;
            for (var file : data.dataFiles()) {
                String path = file.externalPath().orElse(data.bucketPath() + "/" + file.fileName());
                var row = byPath.remove(path);
                if (row == null) {
                    throw new AssertionError("No unique SDK FilesTable row for " + path);
                }
                List<String> writeColumns = file.writeCols();
                if (writeColumns == null) {
                    var schema = schemas.schema(file.schemaId());
                    var physicalFields = schema.dataFileSchema(null).fields();
                    if (physicalFields.size() != schema.fields().size()) {
                        writeColumns = physicalFields.stream().map(DataField::name).toList();
                    }
                }
                var stats = evolutions.getOrCreate(file.schemaId(), writeColumns)
                        .evolution(file.valueStats(), file.rowCount(), file.valueStatsCols());
                row.put("min_value_stats", formatBounds(stats.minValues(), evolutions.tableDataFields()));
                row.put("max_value_stats", formatBounds(stats.maxValues(), evolutions.tableDataFields()));
            }
        }
        if (!byPath.isEmpty()) {
            throw new AssertionError("SDK FilesTable rows without matching data-file statistics: " + byPath.keySet());
        }
    }

    private static String formatBounds(InternalRow bounds, List<DataField> fields) {
        Map<String, Object> values = new TreeMap<>();
        int length = Math.min(bounds.getFieldCount(), fields.size());
        for (int index = 0; index < length; index++) {
            DataField field = fields.get(index);
            Object value = InternalRowUtils.get(bounds, index, field.type());
            values.put(field.name(), value instanceof byte[] bytes ? "0x" + HexFormat.of().formatHex(bytes) : value);
        }
        return values.toString();
    }
}
