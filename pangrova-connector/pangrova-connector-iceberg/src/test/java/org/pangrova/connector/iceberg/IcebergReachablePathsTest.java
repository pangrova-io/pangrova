package org.pangrova.connector.iceberg;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergReachablePathsTest {
    @TempDir Path scratch;

    @Test
    void exactLookupAfterSpillHandlesDuplicatesAndUnsortedListings() throws Exception {
        try (var paths = new IcebergReachablePaths(scratch, 1024)) {
            for (int i = 6000; i >= 0; i--) {
                paths.add("s3://b/猫/" + (i % 4201));
            }
            paths.add("Aa");
            paths.add("BB");
            assertThatThrownBy(() -> paths.contains("Aa")).isInstanceOf(IllegalStateException.class);
            paths.seal();
            for (int i = 0; i < 4201; i++) {
                assertThat(paths.contains("s3://b/猫/" + ((i * 137) % 4201))).isTrue();
            }
            assertThat(paths.contains("Aa")).isTrue();
            assertThat(paths.contains("BB")).isTrue();
            assertThat(paths.contains("s3://b/猫/4201")).isFalse();
            assertThat(paths.contains("s3://b/🐱/1")).isFalse();
        }
        try (var remaining = Files.list(scratch)) {
            assertThat(remaining).isEmpty();
        }
    }

    @Test
    void scratchInsideSweptRootIsRejectedBeforeListing() throws Exception {
        try (var paths = new IcebergReachablePaths(scratch, 1, scratch)) {
            assertThatThrownBy(() -> paths.add("retained")).isInstanceOf(java.io.IOException.class)
                    .hasMessageContaining("outside the swept table");
        }
    }

    @Test
    void incompleteMarkPassNeverReturnsAbsence() throws Exception {
        try (var paths = new IcebergReachablePaths(scratch.resolve("missing"), 1)) {
            assertThatThrownBy(() -> paths.add("retained")).isInstanceOf(java.io.IOException.class);
            assertThatThrownBy(() -> paths.contains("retained")).isInstanceOf(IllegalStateException.class);
        }
    }
}
