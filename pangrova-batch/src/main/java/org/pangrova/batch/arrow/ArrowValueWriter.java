package org.pangrova.batch.arrow;

import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.complex.StructVector;
import org.pangrova.common.api.annotation.Internal;

import java.util.List;
import java.util.Objects;

/** Writes typed values into an already owned Arrow batch, without a separate allocation owner. */
@Internal
public final class ArrowValueWriter {
    private ArrowValueWriter() {}

    /** Binds scalar or ordered struct values to their exact declared field layout. */
    public static ArrowScalarWriter.Writer forVector(FieldVector vector) {
        Objects.requireNonNull(vector, "Owned Arrow vector");
        if (vector instanceof StructVector struct) return structWriter(struct);
        return ArrowScalarWriter.forVector(vector);
    }

    private static ArrowScalarWriter.Writer structWriter(StructVector struct) {
        var children = struct.getChildrenFromFields();
        var writers = children.stream().map(ArrowValueWriter::forVector).toList();
        return (row, value) -> {
            if (value == null) {
                if (!struct.getField().isNullable()) {
                    throw new IllegalArgumentException("Required Arrow struct cannot be null: " + struct.getName());
                }
                // The null parent masks required children. Clear stale physical
                // child cells without applying the independent child contract.
                clearMaskedCell(struct, row);
            } else {
                var fields = (List<?>) value;
                if (fields.size() != writers.size()) {
                    throw new IllegalArgumentException("Arrow struct differs from its declared field layout");
                }
                struct.setIndexDefined(row);
                for (int i = 0; i < writers.size(); i++) writers.get(i).write(row, fields.get(i));
            }
        };
    }

    private static void clearMaskedCell(FieldVector vector, int row) {
        vector.setNull(row);
        if (vector instanceof StructVector struct) {
            for (var child : struct.getChildrenFromFields()) clearMaskedCell(child, row);
        }
    }
}
