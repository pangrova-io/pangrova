package org.pangrova.connector.paimon.write;

import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.pangrova.types.value.TypedRow;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonBinaryDecimalCoercionTest {
    @Test
    void binarySourceDecimalPreservesExactValueOrRefusesImplicitRounding() {
        var converter = new PaimonRowConverter(DataTypes.ROW(
                DataTypes.FIELD(0, "amount", DataTypes.DECIMAL(30, 2))));
        var wide = TypedRow.builder().putRaw("amount", 0x1.0p62).build();
        var half = TypedRow.builder().putRaw("amount", 0.5f).build();
        assertThat(converter.convert(wide).getDecimal(0, 30, 2).toBigDecimal())
                .isEqualTo(new BigDecimal("4611686018427387904.00"));
        assertThat(converter.convert(half).getDecimal(0, 30, 2).toBigDecimal())
                .isEqualTo(new BigDecimal("0.50"));
        var fraction = TypedRow.builder().putRaw("amount", 0.1d).build();
        assertThatThrownBy(() -> converter.convert(fraction))
                .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class)
                .hasMessageContaining("amount").hasMessageContaining("DECIMAL");
    }

}
