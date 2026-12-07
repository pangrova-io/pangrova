package org.pangrova.generation.execution.validation;

import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class GenerationVectorSourceAllocationTest {
    private static final String LEFT = "lake.raw.left";
    private static final String RIGHT = "lake.raw.right";

    @Test
    void ordinaryVectorExportPartitionsReplayTheirOwnImmutableSources() {
        var snapshots = Map.of(LEFT, "41", RIGHT, "42");
        var job = job(GenerationDependencySet.sourceSnapshotsWithOutputSchema(snapshots, "a".repeat(64)));
        var left = split(LEFT, "41", "left-object");
        var right = split(RIGHT, "42", "right-object");
        assertThat(GenerationDispatchProtocolValidator.parseSplits(job, List.of(left), List.of(LEFT)))
                .extracting(DataSplit::getSourceId).containsExactly(LEFT);
        assertThat(GenerationDispatchProtocolValidator.parseSplits(job, List.of(right), List.of(RIGHT)))
                .extracting(DataSplit::getSourceId).containsExactly(RIGHT);
        assertThat(GenerationDispatchProtocolValidator.parseSplits(job, List.of(left, right), List.of(LEFT, RIGHT)))
                .extracting(DataSplit::getSourceSnapshot).containsExactly("41", "42");
    }

    private static GenerationJob job(GenerationDependencySet dependencies) {
        return new GenerationJob("tenant", "job", "training-dataset/test", "TABULAR_EXPORT", "generation",
                LEFT, "41", GenerationExecutionKind.EXPORT, dependencies,
                GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS, "s3://bucket/training", "format", 1, 0,
                "b".repeat(64), "writer", "", "job", 2, 0, GenerationJobState.QUEUED, 0,
                Instant.EPOCH, Instant.EPOCH, Instant.EPOCH);
    }

    private static GenerationSplit split(String source, String snapshot, String object) {
        return GenerationSplit.of(object, DataSplit.newBuilder().setDataObjectId(object).setSplitId(object)
                .setSourceId(source).setSourceSnapshot(snapshot).setConnectorId("iceberg")
                .setOpaqueLocation("s3://bucket/" + object).setLength(64)
                .setFileDetail(FileSplitDetail.newBuilder()).build().toByteArray());
    }
}
