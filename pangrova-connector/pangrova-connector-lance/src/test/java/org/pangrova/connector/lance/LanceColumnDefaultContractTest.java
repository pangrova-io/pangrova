package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.ColumnValue;

import java.util.Optional;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceColumnDefaultContractTest {
    @Test
    void physicalColumnConversionHandlesOrdinaryDeclarationsWithoutSilentlyDroppingDefault() {
        var plain = new ConnectorTableMetadata.Column("priority", PangrovaType.BIGINT);
        var column = LanceColumn.from(plain);
        assertThat(column.metadata().name()).isEqualTo("priority");
        assertThat(column.metadata().type()).isEqualTo(PangrovaType.BIGINT);
        assertThat(column.metadata().writeDefault()).isEmpty();
        var defaulted = new ConnectorTableMetadata.Column("priority", PangrovaType.BIGINT,
                OptionalInt.empty(), null, Optional.of(ColumnValue.of(42L)));
        assertThatThrownBy(() -> LanceColumn.from(defaulted))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("column DEFAULT");
    }
}
