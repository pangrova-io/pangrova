package org.pangrova.generation.codec.format;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GenerationArtifactReportEvidenceTest {
    private static final GenerationExecutionOwner OWNER = new GenerationExecutionOwner("owner", "incarnation", 5);
    private static final GenerationArtifactReportEvidence.Identity IDENTITY =
            new GenerationArtifactReportEvidence.Identity("execution", "source-page", "generation", "lake.raw.source",
                    "snapshot", 8, 7, OWNER);

    @Test
    void exactOrdinaryMetadataRetainsOriginalSourceAndProjection() {
        byte[] bytes = report();
        var verified = GenerationArtifactReportEvidence.verify(bytes, Sha256Digests.sha256Hex(bytes), IDENTITY);
        verified.requirePageCoordinates(3, 9, 1);
        var expected = List.of(output("locator", "ROW_LOCATORS", 1), output("graph", "HNSW_GRAPH", 0));
        verified.requireOutputProjection(expected);
        assertThat(verified.outputs()).containsExactly(expected.get(1), expected.get(0));
        assertThat(verified.outputs()).allSatisfy(output -> assertThat(output.exactRevision()).isEmpty());
    }

    @Test
    void differentOrdinaryPageOrProjectionCannotReplaceOriginalMetadata() {
        byte[] bytes = report();
        var verified = GenerationArtifactReportEvidence.verify(bytes, Sha256Digests.sha256Hex(bytes), IDENTITY);
        assertThatThrownBy(() -> verified.requirePageCoordinates(3, 10, 1))
                .hasMessageContaining("page coordinates");
        assertThatThrownBy(() -> verified.requireOutputProjection(List.of(output("graph", "HNSW_GRAPH", 0))))
                .hasMessageContaining("output projection differs");
    }

    private static byte[] report() {
        var work = ArtifactWorkReport.newBuilder().setJobId("execution").setPageId("source-page")
                .setSourceId("lake.raw.source").setSourceSnapshot("snapshot").setStagingGeneration("generation")
                .setFencingToken(8).addOutputs(wire("graph", "HNSW_GRAPH", 0))
                .addOutputs(wire("locator", "ROW_LOCATORS", 1));
        work.setReportChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(Sha256Digests.sha256().digest(work.build().toByteArray()))));
        return TaskReport.newBuilder().setState(TaskState.TASK_STATE_FINISHED)
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId("execution").setStageId(3)
                        .setPartitionId(9).setAttemptId(1).setFencingToken(8).setControlEpoch(7)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(OWNER.ownerId())
                                .setOwnerIncarnation(OWNER.ownerIncarnation()).setFencingToken(OWNER.fencingToken())))
                .setArtifactWork(work).build().toByteArray();
    }

    private static ArtifactObject wire(String id, String role, int ordinal) {
        return ArtifactObject.newBuilder().setObjectId(id).setOpaqueUri("file:///scratch/" + id)
                .setObjectRole(role).setSourceObjectId("source-file").setOrdinal(ordinal)
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT).setSizeBytes(8).setRowCount(2)
                .setChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
    }

    private static GenerationOutput output(String id, String role, int ordinal) {
        return new GenerationOutput(id, "file:///scratch/" + id, role, "source-file", ordinal,
                GenerationOutputScope.SOURCE_OBJECT, 8, 2, "0".repeat(64), "");
    }
}
