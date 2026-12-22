package org.pangrova.client.http;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SqlParametersTest {
    @Test
    void sharesSqlLexerBoundariesAndNeverRescansValues() {
        String sql = "SELECT 3-?, '?''?', \"a\"\"?\", `b``?`, /* ? */ ? -- ?\r, ?";
        assertThat(SqlParameters.bind(sql, Arrays.asList(-2, "a'?--", null)))
                .isEqualTo("SELECT 3- -2, '?''?', \"a\"\"?\", `b``?`, /* ? */ 'a''?--' -- ?\r, NULL");
        assertThat(SqlParameters.bind("SELECT ?, ?, ?, ?", List.of(true, new byte[]{0, -1},
                BigInteger.ONE.shiftLeft(63), new BigDecimal("1.2300"))))
                .isEqualTo("SELECT TRUE, X'00ff', 9223372036854775808E+0, 1.2300");
    }

    @Test
    void rejectsMismatchedCountsUnsafeTypesAndOutOfDomainNumbers() {
        assertThatThrownBy(() -> SqlParameters.bind("SELECT '?'", List.of("extra")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqlParameters.bind("SELECT ?", List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        var numeric = new BigDecimal("1") {
            @Override public String toPlainString() { throw new AssertionError("untrusted formatter"); }
        };
        assertThatThrownBy(() -> SqlParameters.bind("SELECT ?", List.of(numeric)))
                .isInstanceOf(IllegalArgumentException.class);
        for (Object value : List.of(Double.NaN, Float.POSITIVE_INFINITY, new BigDecimal("1e10000000"))) {
            assertThatThrownBy(() -> SqlParameters.bind("SELECT ?", List.of(value)))
                    .isInstanceOf(ArithmeticException.class);
        }
    }
}
