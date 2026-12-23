package org.pangrova.coordinator.indexing.ddl;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.GeneratedColumnSet;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeGeneratedOverlayIndexInputTest {
    @Test
    void generatedStageCarriesOnlyTheVerifiedCatalogWithoutReplacingItsPhysicalSplit() throws Exception {
        var physical = org.pangrova.protocol.v2.DataSplit.newBuilder()
                .setSplitId("original").setDataObjectId("object").setSourceSnapshot("41").build();
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("catalog").build();
        var split = org.pangrova.generation.api.page.GenerationSplit.of("object", physical.toByteArray());
        var retained = GeneratedAnnIndexInputResolver.bindCatalog(List.of(split), catalog).get(0);
        var exact = org.pangrova.protocol.v2.DataSplit.parseFrom(retained.canonicalSplitBytes());
        assertThat(exact.getCatalog()).isEqualTo(catalog);
        assertThat(exact.toBuilder().clearCatalog().build()).isEqualTo(physical);
        assertThatThrownBy(() -> GeneratedAnnIndexInputResolver.bindCatalog(List.of(retained),
                catalog.toBuilder().setCatalogName("other").build())).hasMessageContaining("catalog deployment");
    }

    @Test
    void selectedConnectorPhysicalBuildRejectsAsyncOverlayButAcceptsStoredSyncColumn() {
        for (var mode : List.of(ExecutionMode.EXECUTION_MODE_ASYNC, ExecutionMode.EXECUTION_MODE_SYNC)) {
            var definition = GeneratedColumnDefinition.newBuilder().setTargetColumn("embedding")
                    .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef()).setLogicalModelName("model")
                    .addSourceColumns("title").setExecutionMode(mode).setOutputType(VectorLogicalType.create(768));
            var properties = GeneratedColumnMetadataCodec.encode(GeneratedColumnSet.newBuilder().setSchemaVersion(1)
                    .addDefinitions(definition).build());
            var connector = new GeneratedBuildTestConnectors.SnapshotConnector(properties, "41", () -> {});
            var metadata = connector.getMetadata(null);
            var selected = metadata.bindRead(null,
                    metadata.getTableHandle(null, new SchemaTableName("sales", "documents")));
            var now = Instant.parse("2026-01-01T00:00:00Z");
            var index = new IndexDescriptor("native", "native", "catalog", "sales", "documents", List.of("embedding"),
                    IndexType.VECTOR, Map.of("algorithm", "HNSW"), IndexState.BUILDING,
                    null, 0, "41", null, now, now, "tenant").withSourceSchemaFingerprint(
                            IndexSchemaFingerprint.of(List.of("embedding"),
                                    selected.schemaIdentity().orElseThrow().fields()));
            if (mode == ExecutionMode.EXECUTION_MODE_ASYNC) {
                assertThatThrownBy(() -> NativeIndexBuildSource.resolveColumn(index, "embedding", selected))
                        .hasMessageContaining("physical");
            } else {
                assertThat(NativeIndexBuildSource.resolveColumn(index, "embedding", selected).name())
                        .isEqualTo("embedding");
            }
        }
    }
}
