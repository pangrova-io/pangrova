package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.options.Options;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The SDK external sort accepts every row it is handed, so a bucket plan that intends to stay inside
 * a declared budget has to measure its own metadata; a guard reading the SDK return value can never
 * fire and would let planning a huge manifest consume unbounded temporary disk.
 */
class PaimonCompactionBucketPlanBudgetTest {

    @TempDir
    Path tempDir;

    @Test
    void metadataBeyondTheDeclaredBudgetRefusesThePlan() throws Exception {
        try (PaimonCompactionBucketPlan plan = plan("64 b")) {
            plan.add(partition("p0"), 0);
            plan.add(partition("p1"), 1);
            assertThatThrownBy(() -> {
                for (int index = 2; index < 4_000; index++) {
                    plan.add(partition("partition-value-" + index), index);
                }
            })
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("64 byte sort budget");
        }
    }

    @Test
    void metadataWithinTheBudgetRoundTripsEveryDistinctGroupInOrder() throws Exception {
        try (PaimonCompactionBucketPlan plan = plan("1 mb")) {
            plan.add(partition("b"), 2);
            plan.add(partition("a"), 1);
            plan.add(partition("a"), 1);
            plan.finish();
            assertThat(groups(plan)).containsExactly("a:1", "b:2");
        }
    }

    private static List<String> groups(PaimonCompactionBucketPlan plan) throws IOException {
        List<String> groups = new ArrayList<>();
        for (PaimonCompactionBucketPlan.Group group = plan.next(); group != null; group = plan.next()) {
            groups.add(group.partition().getString(0).toString() + ":" + group.bucket());
        }
        return groups;
    }

    private static BinaryRow partition(String value) {
        BinaryRow row = new BinaryRow(1);
        BinaryRowWriter writer = new BinaryRowWriter(row);
        writer.writeString(0, BinaryString.fromString(value));
        writer.complete();
        return row;
    }

    private static PaimonCompactionBucketPlan plan(String budget) throws Exception {
        Options options = new Options();
        options.set("write-buffer-spill.max-disk-size", budget);
        return new PaimonCompactionBucketPlan(1, new CoreOptions(options), System.getProperty("java.io.tmpdir"));
    }
}
