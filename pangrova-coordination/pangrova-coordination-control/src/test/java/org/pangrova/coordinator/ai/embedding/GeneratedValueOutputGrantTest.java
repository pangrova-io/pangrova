package org.pangrova.coordinator.ai.embedding;

import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.planner.generation.GenerationPlan;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy;
import org.pangrova.protocol.v2.OperatorBindingSet;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedValueOutputGrantTest {
    @Test
    void originalFrozenSinkMustFundNonemptyPhysicalOutputAndNotAlterZeroPagePolicy() throws Exception {
        var plan = new GenerationPlan(new byte[] {1}, "generated-sink",
                BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef(),
                BuiltInCapabilityCatalog.generatedValuesArtifactFormat(),
                BuiltInCapabilityCatalog.physicalRowLocatorContract());
        for (String snapshot : List.of("42", GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT)) {
            var identity = new GeneratedValueBuildRequests.Identity("tenant", "source", "artifact",
                    "generation", "job", "file:///tmp/generated", snapshot);
            var dependencies = GenerationDependencySet.sourceSnapshot("source", snapshot);
            var output = GeneratedValueBuildRequests.output(plan, identity, List.of(), dependencies);
            assertThatThrownBy(() -> GeneratedValueBuildRequests.sink(plan, output, 0))
                    .isInstanceOf(IllegalArgumentException.class);
            var sink = GeneratedValueBuildRequests.sink(plan, output, 1024L * 1024 * 1024);
            var frozen = GenerationStageTemplateCodec.freeze(new BoundExecutionPlan(
                    plan.planBytes(), List.of(sink)), List.of());
            var durable = OperatorBindingSet.parseFrom(frozen.bindingBytes()).getBindings(0);
            assertThat(durable.getResources().getObjectStoreWriteBytes()).isEqualTo(1024L * 1024 * 1024);
            assertThat(durable.getOutputArtifact()).isEqualTo(output);
            assertThat(durable.getOutputArtifact().hasStorageAuthority()).isFalse();
            if (snapshot.equals(GenerationDependencySet.EMPTY_SOURCE_SNAPSHOT)) {
                assertThat(output.getEmptyPartitionPolicy())
                        .isEqualTo(ArtifactEmptyPartitionPolicy.ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS);
                assertThat(GeneratedValueBuildRequests.job(plan, identity, 0, Instant.now(), dependencies)
                        .expectedPages()).isZero();
            } else {
                assertThat(output.getEmptyPartitionPolicy())
                        .isEqualTo(ArtifactEmptyPartitionPolicy.ARTIFACT_EMPTY_PARTITION_POLICY_FORBID);
            }
        }
    }
}
