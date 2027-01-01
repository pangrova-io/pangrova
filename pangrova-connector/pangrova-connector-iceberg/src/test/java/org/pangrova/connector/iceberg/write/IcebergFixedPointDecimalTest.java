package org.pangrova.connector.iceberg.write;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.exception.ConnectorException;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual fixed-point business math; the Iceberg SDK adapter has independent integration tests. */
class IcebergFixedPointDecimalTest {

    @Test
    void wideFixedPointMaterializationPreservesScaleAndRejectsUnrepresentableValuesBeforeWriting() {
        for (String exact : List.of("12345678901234567890.12345678", "-0.00000001",
                "9999999999999999999999.99999999", "-9999999999999999999999.99999999")) {
            var source = new BigDecimal(exact);
            var normalized = IcebergFixedPointDecimal.require(source, 30, 8, "amount");
            assertThat(normalized.equals(source)).isTrue(); // scale is part of the exact output value
            assertThat(normalized.scale()).isEqualTo(8);
        }
        var widened = IcebergFixedPointDecimal.require(new BigDecimal("42.1200"), 30, 8, "amount");
        assertThat(widened.equals(new BigDecimal("42.12000000"))).isTrue();
        var trailing = IcebergFixedPointDecimal.require(new BigDecimal("42.1234567800"), 30, 8, "amount");
        assertThat(trailing.equals(new BigDecimal("42.12345678"))).isTrue();
        for (Object invalid : List.of(new BigDecimal("0.000000001"),
                new BigDecimal("10000000000000000000000.00000000"), new BigDecimal(BigInteger.ONE, Integer.MIN_VALUE),
                new BigInteger("10000000000000000000000"), "42.0")) {
            assertThatThrownBy(() -> IcebergFixedPointDecimal.require(invalid, 30, 8, "amount"))
                    .isInstanceOf(ConnectorException.class)
                    .hasMessageContaining("amount").hasMessageContaining("DECIMAL(30,8)");
        }
    }

    @Test
    void integralFloatingAndZeroDomainsRemainExact() {
        for (Object integer : List.of(42, (short) 42, (byte) 42, 42L, BigInteger.valueOf(42))) {
            var value = IcebergFixedPointDecimal.require(integer, 30, 8, "amount");
            assertThat(value.equals(new BigDecimal("42.00000000"))).isTrue();
        }
        var half = IcebergFixedPointDecimal.require(0.5d, 30, 8, "amount");
        assertThat(half.equals(new BigDecimal("0.50000000"))).isTrue();
        var zero = IcebergFixedPointDecimal.require(
                new BigDecimal(BigInteger.ZERO, Integer.MIN_VALUE), 30, 8, "amount");
        assertThat(zero.equals(new BigDecimal("0.00000000"))).isTrue();
        assertThatThrownBy(() -> IcebergFixedPointDecimal.require(0.1d, 30, 8, "amount"))
                .isInstanceOf(ConnectorException.class);
    }
}
