package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;

/** Ordered original fields and, only when guaranteed by the format, its next non-reusable field ID. */
@Experimental
public record NativeDatasetOriginalSchema(List<NativeDatasetOriginalField> fields, OptionalInt nextFieldId) {
    public NativeDatasetOriginalSchema {
        Objects.requireNonNull(nextFieldId);
        fields = List.copyOf(fields);
        if (fields.isEmpty() || fields.size() > 256
                || fields.stream().map(NativeDatasetOriginalField::name).distinct().count() != fields.size()
                || fields.stream().map(NativeDatasetOriginalField::fieldId).distinct().count() != fields.size()
                || nextFieldId.isPresent() && fields.stream().anyMatch(f -> f.fieldId() >= nextFieldId.getAsInt())) {
            throw new IllegalArgumentException("Invalid original dataset fields or allocation boundary");
        }
    }
}
