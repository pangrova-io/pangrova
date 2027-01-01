package org.pangrova.persistence.generation.api.job;

import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.dependency.GenerationDependencySet.GeneratedVectorPublication;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeGeneratedVectorIdentity;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationJob;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class GenerationPublicationRecoveryTest {
    private static final String SOURCE = "lake.docs.articles";
    private static final String SNAPSHOT = "753";
    private static final NativeSourceIdentity ORIGINAL = new NativeSourceIdentity("selected", "a".repeat(64));
    private static final GenerationDependencySet PHYSICAL =
            GenerationDependencySet.nativeSourceSnapshot(SOURCE, SNAPSHOT, ORIGINAL);
    private static final GenerationDependencySet NAME_ONLY = GenerationDependencySet.sourceSnapshot(SOURCE, SNAPSHOT);

    @Test
    void onlyQualifiedIndexBuildsReachTheOriginalReportReplay() {
        for (var type : List.of(GenerationOutputTypeIds.VECTOR_INDEX, GenerationOutputTypeIds.TEXT_INDEX)) {
            assertThat(supports(type, GenerationExecutionKind.BUILD, PHYSICAL, "build")).isTrue();
            assertThat(supports(type, GenerationExecutionKind.BUILD, NAME_ONLY, "build")).isFalse();
            assertThat(supports(type, GenerationExecutionKind.EXPORT, PHYSICAL, "export")).isFalse();
        }
        var publication = new GeneratedVectorPublication("generated", "1".repeat(64), "2".repeat(64),
                "embedding", "3".repeat(64), "4".repeat(64), "5".repeat(64), "6".repeat(64));
        var composite = GenerationDependencySet.nativeGeneratedVectorSourceSnapshot(SOURCE, SNAPSHOT,
                new NativeGeneratedVectorIdentity(ORIGINAL, publication));
        assertThat(supports(GenerationOutputTypeIds.VECTOR_INDEX, GenerationExecutionKind.BUILD, composite, "ann"))
                .isTrue();
    }

    @Test
    void retainsTabularExportAndRequiresTheExactGeneratedAppendSlotShape() {
        assertThat(supports(GenerationOutputTypeIds.TABULAR_EXPORT, GenerationExecutionKind.EXPORT, NAME_ONLY,
                "export")).isTrue();
        String append = "generated-append-v17:" + "a".repeat(64);
        String type = GenerationOutputTypeIds.GENERATED_COLUMN_VALUES;
        assertThat(supports(type, GenerationExecutionKind.BUILD, PHYSICAL, append)).isTrue();
        assertThat(supports(type, GenerationExecutionKind.BUILD, NAME_ONLY, append)).isFalse();
        for (var invalid : List.of(append + "0", append.substring(0, append.length() - 1),
                append.substring(0, append.length() - 1) + "z", "other-job")) {
            assertThat(supports(type, GenerationExecutionKind.BUILD, PHYSICAL, invalid)).isFalse();
        }
    }

    private static boolean supports(String type, GenerationExecutionKind kind, GenerationDependencySet dependencies,
            String key) {
        var at = Instant.ofEpochSecond(100);
        var job = new GenerationJob("tenant", "job", "artifact", type, "generation", SOURCE, SNAPSHOT, kind,
                dependencies, GenerationEmptyPartitionPolicy.FORBID, "s3://bucket/path", "format", 1, 0,
                "3".repeat(64), "writer", "", key, 2, 2, GenerationJobState.READY_TO_PUBLISH, 4, at, at, at);
        return GenerationPublicationRecovery.supports(job);
    }
}
