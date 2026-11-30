package org.pangrova.common.text;

import java.math.BigDecimal;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SqlNumericLiteralsTest {
    @Test
    void rendersExactBoundedDecimalTokens() {
        assertThat(SqlNumericLiterals.decimal(new BigDecimal("42"))).isEqualTo("42E+0");
        assertThat(SqlNumericLiterals.decimal(new BigDecimal("3.10"))).isEqualTo("3.10");
        assertThat(SqlNumericLiterals.decimal(new BigDecimal("1E-38")))
                .isEqualTo("0." + "0".repeat(37) + "1");
        assertThat(SqlNumericLiterals.decimal(new BigDecimal("9".repeat(38))))
                .isEqualTo("9".repeat(38) + "E+0");
        assertThat(SqlNumericLiterals.decimal(new BigDecimal("0E+1000000"))).isEqualTo("0E+0");
        assertThatThrownBy(() -> SqlNumericLiterals.decimal(new BigDecimal("1E+38")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqlNumericLiterals.decimal(new BigDecimal("1E-39")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
