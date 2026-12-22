package org.pangrova.connector.iceberg.read;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Type.PrimitiveType;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.pangrova.common.api.annotation.Internal;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Logical equality-key binding. This alone does not attest the columns of an actual delete file. */
@Internal
public final class IcebergEqualityKeyFields {
    private IcebergEqualityKeyFields() {}

    /** SDK-declared order matters for the composite key, including when a field was renamed. */
    public record EqualityFieldMapping(int id, String plannedName, String selectedName, String primitiveType) {
        public PrimitiveType selectedType() {
            return Types.fromPrimitiveString(primitiveType);
        }
    }

    /** Resolve every SDK-declared key ID without partial binding or name-based fallback. */
    public static List<EqualityFieldMapping> bind(List<Integer> ids, Schema plannedSchema, Schema selectedSchema) {
        if (ids == null || ids.isEmpty()) {
            throw new IllegalArgumentException("Iceberg equality delete requires at least one declared field ID");
        }
        var seen = new HashSet<Integer>();
        var fields = new ArrayList<EqualityFieldMapping>();
        for (Integer id : ids) {
            if (id == null || id <= 0 || !seen.add(id)) {
                throw new IllegalArgumentException("Invalid or duplicate Iceberg equality-delete field ID");
            }
            var planned = topLevel(plannedSchema, id);
            var selected = topLevel(selectedSchema, id);
            if (!planned.type().isPrimitiveType() || !planned.type().equals(selected.type())) {
                throw new UnsupportedOperationException(
                        "Iceberg equality delete requires the same qualified scalar type for field ID " + id);
            }
            var type = selected.type().asPrimitiveType();
            String canonicalType = type.toString();
            if (!type.equals(Types.fromPrimitiveString(canonicalType))) {
                throw new UnsupportedOperationException("Iceberg equality key type has no exact scalar identity");
            }
            fields.add(new EqualityFieldMapping(id, planned.name(), selected.name(), canonicalType));
        }
        return List.copyOf(fields);
    }

    private static NestedField topLevel(Schema schema, int id) {
        return schema.columns().stream().filter(column -> column.fieldId() == id)
                .findFirst().orElseThrow(() -> new UnsupportedOperationException(
                        "Iceberg equality delete requires a top-level field with ID " + id + " in both schemas"));
    }

    /** The existing name-only wire is not capable of carrying a historical rename. */
    public static List<String> stableNames(List<EqualityFieldMapping> fields) {
        var names = new ArrayList<String>();
        for (var field : fields) {
            if (!field.plannedName().equals(field.selectedName())) {
                throw new UnsupportedOperationException(
                        "Iceberg equality delete requires an ID-aware wire for renamed field " + field.id());
            }
            names.add(field.selectedName());
        }
        return List.copyOf(names);
    }
}
