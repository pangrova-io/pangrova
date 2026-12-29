package org.pangrova.coordinator.generation;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.ai.embedding.DurableGeneratedValueBuildService;
import org.pangrova.coordinator.generation.GeneratedBuildTestWorkers.InventoryWorkerSelector;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManagedGeneratedPreflightTest {
    private static final UserIdentity USER = new UserIdentity(
            "alice", Set.of(), Map.of("tenant_id", "tenant-a"), Instant.EPOCH);
    private static final GeneratedColumnSet DEFINITIONS = GeneratedColumnSet.newBuilder().setSchemaVersion(1)
            .addDefinitions(GeneratedColumnDefinition.newBuilder()
                    .setTargetColumn("embedding")
                    .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                    .setLogicalModelName("catalog.embed")
                    .addSourceColumns("text")
                    .setExecutionMode(ExecutionMode.EXECUTION_MODE_ASYNC)
                    .setOutputType(VectorLogicalType.create(768)))
            .build();

    private static ModelSnapshot selected(String version, String signature) {
        return new ModelSnapshot("catalog.embed", "dcd48245-3582-458b-85a8-462cdac9dc32", 4,
                version, signature);
    }

    @Test
    void requiresSelectedModelAndArtifactOnOneWorker() {
        var workers = new InventoryWorkerSelector(GeneratedBuildTestWorkers.worker(true));
        var models = List.of(selected("model-v7", "00".repeat(32)));
        DurableGeneratedValueBuildService.requireManagedExecutable(DEFINITIONS, USER, workers, models);
        assertThat(workers.resolvedUser).isSameAs(USER);
        var partial = new InventoryWorkerSelector(GeneratedBuildTestWorkers.worker(false));
        assertThatThrownBy(() -> DurableGeneratedValueBuildService.requireManagedExecutable(
                DEFINITIONS, USER, partial, models)).hasMessageContaining("jointly advertises");
    }

    @Test
    void rejectsMissingOrReplacedDeployments() {
        var workers = new InventoryWorkerSelector(GeneratedBuildTestWorkers.worker(true));
        assertThatThrownBy(() -> DurableGeneratedValueBuildService.requireManagedExecutable(
                DEFINITIONS, USER, workers, List.of())).hasMessageContaining("Incomplete generated model");
        for (var mismatch : List.of(selected("model-v6", "00".repeat(32)),
                selected("model-v7", "ca".repeat(32)))) {
            assertThatThrownBy(() -> DurableGeneratedValueBuildService.requireManagedExecutable(
                    DEFINITIONS, USER, workers, List.of(mismatch))).hasMessageContaining("Native deployment");
        }
    }
}
