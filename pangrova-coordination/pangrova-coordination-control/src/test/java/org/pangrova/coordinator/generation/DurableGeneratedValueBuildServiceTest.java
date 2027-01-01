package org.pangrova.coordinator.generation;

import org.pangrova.persistence.generation.api.job.GenerationJobStore;




import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.ai.embedding.DurableGeneratedValueBuildService;
import org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator;
import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildSubmissionStore;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import java.util.Map;
import java.util.Set;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors.SnapshotConnector;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors.FixedCatalogRegistry;
import org.pangrova.coordinator.generation.GeneratedBuildTestWorkers.InventoryWorkerSelector;

import static org.pangrova.coordinator.generation.GeneratedBuildTestWorkers.worker;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
class DurableGeneratedValueBuildServiceTest {
    private static final QualifiedTableName TABLE =
            new QualifiedTableName("lake", "sales", "documents");

    private static <T> T unexpected(Class<T> type) {
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> { throw new AssertionError("Rejected write reached " + method); }));
    }

    private GeneratedValueMaterializationCoordinator coordinator() {
        var connector = new SnapshotConnector(
                GeneratedColumnMetadataCodec.encode(definitions()));
        var catalogHandle = new ConnectorCatalogHandle(
                new CatalogDescriptor(
                        "lake", CatalogType.CONNECTOR, "test", CatalogState.ACTIVE,
                        Map.of(), "", Set.of()),
                connector);
        var splitPlanner = new SnapshotGenerationSplitPlanner(new FixedCatalogRegistry(catalogHandle));
        var registry = new FixedCatalogRegistry(catalogHandle);
        var service = new DurableGeneratedValueBuildService(
                unexpected(org.pangrova.persistence.generation.api.job.GenerationJobStore.class),
                unexpected(GeneratedValueBuildSubmissionStore.class), splitPlanner,
                new InventoryWorkerSelector(worker(true)), "file:///warehouse/system", registry,
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory());
        return new GeneratedValueMaterializationCoordinator(registry, service,
                new org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal(),
                intent -> { throw new AssertionError("Rejected write reached model authority"); },
                SynchronousGeneratedWritePolicy.unavailable());
    }

    @Test
    void syncGeneratedWriteRequiresSameAtomicNativeWriteRelation() {
        var coordinator = coordinator();
        coordinator.bindCommitSubscription("lake"::equals);
        GeneratedColumnSet sync = definitions().toBuilder()
                .setDefinitions(0, definitions().getDefinitions(0).toBuilder()
                        .setExecutionMode(ExecutionMode.EXECUTION_MODE_SYNC))
                .build();

        assertThatThrownBy(() -> coordinator.requireWriteAdmission(
                TABLE, sync, null, "UPDATE"))
                .hasMessageContaining("same atomic commit");
    }

    @Test
    void writeAdmissionFailsClosedWhenCatalogCommitDeliveryIsNotWired() {
        var coordinator = coordinator();

        assertThatThrownBy(() -> coordinator.requireWriteAdmission(
                TABLE, definitions(), null, "MERGE"))
                .hasMessageContaining("no durable connector commit listener")
                .hasMessageContaining("lake");
    }

    private static GeneratedColumnSet definitions() {
        return GeneratedColumnSet.newBuilder()
                .setSchemaVersion(1)
                .addDefinitions(GeneratedColumnDefinition.newBuilder()
                        .setTargetColumn("embedding")
                        .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                        .setLogicalModelName("catalog.embed")
                        .addSourceColumns("title")
                        .addSourceColumns("body")
                        .setExecutionMode(ExecutionMode.EXECUTION_MODE_ASYNC)
                        .setOutputType(VectorLogicalType.create(768)))
                .build();
    }

}
