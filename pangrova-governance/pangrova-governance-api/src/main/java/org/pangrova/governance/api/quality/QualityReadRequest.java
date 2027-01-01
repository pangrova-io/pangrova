package org.pangrova.governance.api.quality;

import org.pangrova.governance.api.enums.QualityQueryType;

import org.pangrova.governance.api.lineage.SourceSnapshot;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** A rule read is structured data; only the query adapter may parse its expression and construct SQL. */
public record QualityReadRequest(long ruleId, String catalog, String schema, String table, UUID tableId,
                                 String expression, QualityQueryType type, Map<String, SourceSnapshot> sources) {
    public QualityReadRequest {
        if (ruleId <= 0) {
            throw new IllegalArgumentException("Quality read requires a positive rule ID");
        }
        requireTarget(catalog, schema, table, tableId);
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("Quality expression is required");
        }
        Objects.requireNonNull(type, "type");
        sources = Map.copyOf(sources);
        if (type == QualityQueryType.COUNTS && !sources.isEmpty()) {
            throw new IllegalArgumentException("Only a sample read can reuse observed quality sources");
        }
    }

    /** Validate a target before allocating a rule or submitting a read. */
    public static void requireTarget(String catalog, String schema, String table, UUID tableId) {
        requireName(catalog, "catalog");
        requireName(schema, "schema");
        requireName(table, "table");
        Objects.requireNonNull(tableId, "Stable table ID is required");
    }

    private static void requireName(String name, String part) {
        if (name == null || name.isBlank() || name.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Quality " + part + " identifier is required and cannot contain NUL");
        }
    }
}
