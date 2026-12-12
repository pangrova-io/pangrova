package org.pangrova.connector.api.write;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.exception.ConnectorException;

import java.math.BigDecimal;
import java.math.BigInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A declared column domain is a promise about stored values, so a value that does not fit must
 * refuse the row rather than be narrowed.
 */
class ExactValueCoercionTest {

    @Test
    void aMagnitudeBeyondTheDomainRefusesInsteadOfWrapping() {
        // An unsigned MySQL int reaches an INTEGER column as 4294967295; narrowing wrote -1.
        assertThatThrownBy(() -> ExactValueCoercion.toInt(4294967295L, "qty"))
                .isInstanceOf(ConnectorException.class)
                .hasMessageContaining("qty")
                .hasMessageContaining("INTEGER");
        assertThatThrownBy(() -> ExactValueCoercion.toShort(70000, "flags"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("flags");
        assertThatThrownBy(() -> ExactValueCoercion.toByte(200, "status"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("status");
        assertThatThrownBy(() -> ExactValueCoercion.toLong(new BigInteger("9223372036854775808"), "big"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("big");
    }

    @Test
    void aFractionRefusesRatherThanRoundingTowardZero() {
        assertThatThrownBy(() -> ExactValueCoercion.toInt(new BigDecimal("1.5"), "count"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("count");
        assertThatThrownBy(() -> ExactValueCoercion.toLong(2.75d, "total"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("total");
    }

    @Test
    void aValueAlreadyInsideTheDomainKeepsItsExactValue() {
        assertThat(ExactValueCoercion.toInt(5L, "n")).isEqualTo(5);
        assertThat(ExactValueCoercion.toInt(new BigDecimal("5.00"), "n")).isEqualTo(5);
        assertThat(ExactValueCoercion.toInt(BigInteger.valueOf(Integer.MAX_VALUE), "n"))
                .isEqualTo(Integer.MAX_VALUE);
        assertThat(ExactValueCoercion.toInt(Integer.MIN_VALUE, "n")).isEqualTo(Integer.MIN_VALUE);
        assertThat(ExactValueCoercion.toLong(Integer.MIN_VALUE, "n")).isEqualTo(Integer.MIN_VALUE);
        assertThat(ExactValueCoercion.toByte(Byte.MIN_VALUE, "n")).isEqualTo(Byte.MIN_VALUE);
    }

    @Test
    void bigIntKeepsTheWholeRepresentableSixtyFourBitValue() {
        assertThat(ExactValueCoercion.toLong(1529507596945104L, "timestamp_micros"))
                .isEqualTo(1529507596945104L);
        assertThat(ExactValueCoercion.toLong(new BigDecimal("4294967296.00"), "counter"))
                .isEqualTo(4294967296L);
        assertThat(ExactValueCoercion.toLong(BigInteger.valueOf(Long.MAX_VALUE), "n"))
                .isEqualTo(Long.MAX_VALUE);
        assertThat(ExactValueCoercion.toLong(Long.MIN_VALUE, "n")).isEqualTo(Long.MIN_VALUE);
    }

    @Test
    void exactBinaryFloatingIntegersDoNotRoundThroughDecimalText() {
        assertThat(ExactValueCoercion.toLong(0x1.0p62, "n")).isEqualTo(1L << 62);
        assertThat(ExactValueCoercion.toLong(-0x1.0p62f, "n")).isEqualTo(-(1L << 62));
        assertThat(ExactValueCoercion.toLong(Math.nextDown(0x1.0p63), "n")).isEqualTo(Long.MAX_VALUE - 1023L);
        assertThat(ExactValueCoercion.toLong(-0x1.0p63, "n")).isEqualTo(Long.MIN_VALUE);
        assertThatThrownBy(() -> ExactValueCoercion.toLong(0x1.0p63, "n"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("n");
        assertThatThrownBy(() -> ExactValueCoercion.toLong(Math.nextDown(-0x1.0p63), "n"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("n");
    }

    /** A declared single-precision column loses precision by definition; only overflow is a refusal. */
    @Test
    void aFloatingDomainRefusesOnlyAnUnrepresentableMagnitude() {
        assertThat(ExactValueCoercion.toFloat(0.1d, "ratio")).isEqualTo(0.1f);
        assertThat(ExactValueCoercion.toDouble(Double.NaN, "ratio")).isNaN();
        assertThat(ExactValueCoercion.toFloat(Float.POSITIVE_INFINITY, "ratio"))
                .isEqualTo(Float.POSITIVE_INFINITY);
        assertThatThrownBy(() -> ExactValueCoercion.toFloat(1e300d, "ratio"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("ratio");
        assertThatThrownBy(() -> ExactValueCoercion.toDouble(new BigDecimal("1e400"), "ratio"))
                .isInstanceOf(ConnectorException.class).hasMessageContaining("ratio");
    }

    @Test
    void binaryDecimalUsesTheExactBinaryValueAndRefusesUnrepresentableScaleOrPrecision() {
        assertThat(ExactValueCoercion.binaryToDecimal(0x1.0p62, 30, 2, "amount"))
                .isEqualTo(new BigDecimal("4611686018427387904.00"));
        assertThat(ExactValueCoercion.binaryToDecimal(-0x1.0p63, 30, 2, "amount"))
                .isEqualTo(new BigDecimal("-9223372036854775808.00"));
        assertThat(ExactValueCoercion.binaryToDecimal(0.5f, 10, 2, "amount"))
                .isEqualTo(new BigDecimal("0.50"));
        assertThat(ExactValueCoercion.binaryToDecimal(0.1f, 30, 27, "amount"))
                .isEqualTo(new BigDecimal("0.100000001490116119384765625"));
        assertThat(ExactValueCoercion.binaryToDecimal(-0.0d, 10, 2, "amount"))
                .isEqualTo(new BigDecimal("0.00"));
        for (double value : new double[]{0.1d, 0.1f, Double.NaN, Double.POSITIVE_INFINITY, 1000}) {
            assertThatThrownBy(() -> ExactValueCoercion.binaryToDecimal(value, 3, 2, "amount"))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("amount")
                    .hasMessageContaining("DECIMAL(3,2)");
        }
    }

    @Test
    void aNonNumericValueIsNamedInTheFailure() {
        assertThatThrownBy(() -> ExactValueCoercion.toInt("seven", "count"))
                .isInstanceOf(ConnectorException.class)
                .hasMessageContaining("count")
                .hasMessageContaining("seven");
    }

    /** The failure stays branchable as data, so a sink can report the offending column to its caller. */
    @Test
    void theFailureCarriesTheConnectorWriteErrorCode() {
        assertThatThrownBy(() -> ExactValueCoercion.toInt(4294967295L, "qty"))
                .isInstanceOfSatisfying(ConnectorException.class,
                        failure -> assertThat(failure.getErrorCode().getCode()).isEqualTo("CONNECTOR-0002"));
    }
}
