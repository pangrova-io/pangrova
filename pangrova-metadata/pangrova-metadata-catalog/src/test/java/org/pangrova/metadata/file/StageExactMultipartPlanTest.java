package org.pangrova.metadata.file;

import org.junit.jupiter.api.Test;
import org.pangrova.file.api.importing.StageExactMultipartPublication;

import static org.assertj.core.api.Assertions.assertThat;

class StageExactMultipartPlanTest {
    @Test
    void hundredGiBPlanIsDeterministicAndBoundedWithoutMaterializingPayload() {
        long bytes = 100L * 1024 * 1024 * 1024;
        var plan = StageExactMultipartPublication.Plan.of(bytes);
        assertThat(plan.partCount()).isLessThanOrEqualTo(10_000);
        assertThat(plan.partBytes()).isGreaterThanOrEqualTo(8L * 1024 * 1024);
        var last = plan.part(plan.partCount());
        assertThat(last.offset() + last.length()).isEqualTo(bytes);
        assertThat(plan).isEqualTo(StageExactMultipartPublication.Plan.of(bytes));
    }
}
