package org.pangrova.testing.testkit.result;

import org.junit.jupiter.api.Test;
import org.pangrova.types.value.TypedRow;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ResultValidatorTest {
    @Test
    void orderedRowsCompareExactMatchingTypedValues() {
        ResultValidator.assertEqualsOrdered(List.of(row(1, "alpha"), row(2, "beta")),
                List.of(row(1, "alpha"), row(2, "beta")));
    }

    @Test
    void unorderedRowsCompareWithoutChangingEitherInput() {
        var expected = List.of(row(1, "alpha"), row(2, "beta"));
        var actual = List.of(row(2, "beta"), row(1, "alpha"));
        ResultValidator.assertEqualsUnordered(expected, actual);
        ResultValidator.assertEqualsOrdered(List.of(row(1, "alpha"), row(2, "beta")), expected);
        ResultValidator.assertEqualsOrdered(List.of(row(2, "beta"), row(1, "alpha")), actual);
    }

    @Test
    void differentOrdinaryValuesStillProduceAnAssertion() {
        assertThatThrownBy(() -> ResultValidator.assertEqualsOrdered(
                List.of(row(1, "alpha")), List.of(row(1, "beta"))))
                .isInstanceOf(AssertionError.class);
    }

    private static TypedRow row(int id, String label) {
        return TypedRow.builder().putInt("id", id).putString("label", label).build();
    }
}
