package org.pangrova.connector.iceberg.read;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergEqualityKeyFieldsTest {
    private static final Schema PLANNED = new Schema(optional(7, "old", Types.LongType.get()),
            optional(11, "second", Types.IntegerType.get()));

    @Test
    void bindsByIdInSdkOrderAndKeepsOldAndNewNamesSeparate() {
        var selected = new Schema(optional(11, "second", Types.IntegerType.get()),
                optional(7, "new", Types.LongType.get()));
        var fields = IcebergEqualityKeyFields.bind(List.of(11, 7), PLANNED, selected);
        assertThat(fields).extracting(IcebergEqualityKeyFields.EqualityFieldMapping::id).containsExactly(11, 7);
        assertThat(fields.get(1).plannedName()).isEqualTo("old");
        assertThat(fields.get(1).selectedName()).isEqualTo("new");
        assertThatThrownBy(() -> IcebergEqualityKeyFields.stableNames(fields))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("renamed field 7");
    }

    @Test
    void doesNotUseARecreatedSameNameFieldOrSilentlyDropAnId() {
        var recreated = new Schema(optional(17, "old", Types.LongType.get()),
                optional(11, "second", Types.IntegerType.get()));
        assertThatThrownBy(() -> IcebergEqualityKeyFields.bind(List.of(11, 7), PLANNED, recreated))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("ID 7");
    }

    @Test
    void rejectsDuplicateEmptyNestedAndUnqualifiedTypeChanges() {
        var promoted = new Schema(optional(11, "second", Types.LongType.get()));
        var nested = new Schema(optional(17, "parent",
                Types.StructType.of(optional(11, "second", Types.IntegerType.get()))));
        assertThatThrownBy(() -> IcebergEqualityKeyFields.bind(List.of(11, 11), PLANNED, PLANNED))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("duplicate");
        assertThatThrownBy(() -> IcebergEqualityKeyFields.bind(List.of(), PLANNED, PLANNED))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IcebergEqualityKeyFields.bind(List.of(11), PLANNED, nested))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("top-level");
        assertThatThrownBy(() -> IcebergEqualityKeyFields.bind(List.of(11), PLANNED, promoted))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("scalar type");
    }

    @Test
    void immutableDescriptorPreservesDecimalPrecisionAndTimestampZone() {
        var decimal = Types.DecimalType.of(19, 7);
        var timestamp = Types.TimestampType.withZone();
        var input = new Schema(optional(1, "decimal", decimal), optional(2, "timestamp", timestamp));
        var mappings = IcebergEqualityKeyFields.bind(List.of(1, 2), input, input);
        assertThat(mappings).extracting(IcebergEqualityKeyFields.EqualityFieldMapping::selectedType)
                .containsExactly(decimal, timestamp);
        var changed = new Schema(optional(1, "decimal", Types.DecimalType.of(19, 6)),
                optional(2, "timestamp", Types.TimestampType.withoutZone()));
        assertThatThrownBy(() -> IcebergEqualityKeyFields.bind(List.of(2), input, changed))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("scalar type");
    }

    @Test
    void preservesTheStableNameWireOrderForIdenticalSchemas() {
        assertThat(IcebergEqualityKeyFields.stableNames(
                IcebergEqualityKeyFields.bind(List.of(11, 7), PLANNED, PLANNED)))
                .containsExactly("second", "old");
    }
}
