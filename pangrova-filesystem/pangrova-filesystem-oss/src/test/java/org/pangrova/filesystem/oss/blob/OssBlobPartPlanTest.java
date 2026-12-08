package org.pangrova.filesystem.oss.blob;

import java.io.IOException;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OssBlobPartPlanTest {
    @Test
    void emptyAndSmallObjectsStayOnTheSingleRequestPath() throws IOException {
        assertThat(OssBlobPartPlan.forLength(0).partLength(0)).isZero();
        var boundary = OssBlobPartPlan.forLength(16L * 1024 * 1024);
        assertThat(boundary.multipart()).isFalse();
        assertThat(boundary.partCount()).isEqualTo(1);
        assertThat(boundary.partLength(0)).isEqualTo(boundary.length());
        var next = OssBlobPartPlan.forLength(boundary.length() + 137);
        assertThat(next.multipart()).isTrue();
        assertThat(next.partCount()).isEqualTo(2);
        assertThat(next.partLength(0)).isEqualTo(boundary.length());
        assertThat(next.partLength(1)).isEqualTo(137);
    }

    @Test
    void largerObjectsAdaptPartSizeWithoutExceedingTheProviderCeiling() throws IOException {
        long largestPart = 5L * 1024 * 1024 * 1024;
        long largest = 10_000L * largestPart;
        for (long length : new long[]{largestPart + 1, 1024L * 1024 * 1024 * 1024, largest - 1, largest}) {
            var plan = OssBlobPartPlan.forLength(length);
            assertThat(plan.partCount()).isPositive().isLessThanOrEqualTo(10_000);
            long observed = 0;
            for (int i = 0; i < plan.partCount(); i++) {
                long partLength = plan.partLength(i);
                assertThat(partLength).isPositive().isLessThanOrEqualTo(largestPart);
                if (i < plan.partCount() - 1) assertThat(partLength).isGreaterThanOrEqualTo(5L * 1024 * 1024);
                observed += partLength;
            }
            assertThat(observed).isEqualTo(length);
        }
        assertThatThrownBy(() -> OssBlobPartPlan.forLength(largest + 1)).isInstanceOf(IOException.class);
    }
}
