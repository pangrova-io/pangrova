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
    void generatedAnnRecoveryAndQueryRetainTheOriginalSeparateReaderScope() {
        String source = "catalog.schema.table";
        String snapshot = "41";
        String generation = "1".repeat(64);
        String manifest = "2".repeat(64);
        var expected = new org.pangrova.generation.api.dependency.GenerationDependencySet.GeneratedVectorPublication(
                "generated", generation, manifest, "embedding", "3".repeat(64), "4".repeat(64),
                "5".repeat(64), "6".repeat(64));
        var authority = org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder().setRequireS3Version(true)
                .setRootUri("s3://bucket/original").build();
        var writer = org.pangrova.protocol.v2.ArtifactWriteBinding.newBuilder().setArtifactId(expected.artifactId())
                .setArtifactType("GENERATED_COLUMN_VALUES").setGeneration(generation).setSourceId(source)
                .setSourceSnapshot(snapshot).setStorageAuthority(authority)
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract()).build();
        var sink = org.pangrova.protocol.v2.OperatorBinding.newBuilder().setOutputArtifact(writer).build();
        var template = org.pangrova.protocol.v2.ArtifactBinding.newBuilder().setArtifactId(expected.artifactId())
                .setArtifactType(writer.getArtifactType()).setGeneration(generation).setSourceId(source)
                .setSourceSnapshot(snapshot).setReadEpoch(manifest).setFormat(writer.getFormat()).setRowLocator(writer.getRowLocator())
                .setOriginalGeneratedValuesStorage(authority).build();
        var overlay = org.pangrova.protocol.v2.OperatorBinding.newBuilder().addArtifacts(template)
                .setCapability(BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef()).build();
        assertThat(GeneratedAnnIndexInputResolver.requireOriginalRemoteInput(List.of(sink), List.of(overlay),
                source, snapshot, expected)).contains(template);
        var stripped = overlay.toBuilder().setArtifacts(0, template.toBuilder().clearOriginalGeneratedValuesStorage()).build();
        assertThatThrownBy(() -> GeneratedAnnIndexInputResolver.requireOriginalRemoteInput(List.of(sink), List.of(stripped),
                source, snapshot, expected)).hasMessageContaining("original published generated owner");
        var local = sink.toBuilder().setOutputArtifact(writer.toBuilder().clearStorageAuthority()).build();
        assertThat(GeneratedAnnIndexInputResolver.requireOriginalRemoteInput(List.of(local), List.of(stripped),
                source, snapshot, expected)).isEmpty();
        assertThatThrownBy(() -> GeneratedAnnIndexInputResolver.requireOriginalRemoteInput(List.of(local), List.of(overlay),
                source, snapshot, expected)).hasMessageContaining("original published generated owner");
        var moved = overlay.toBuilder().setArtifacts(0, template.toBuilder().setOriginalGeneratedValuesStorage(
                authority.toBuilder().setRootUri("s3://bucket/other"))).build();
        assertThatThrownBy(() -> GeneratedAnnIndexInputResolver.requireOriginalRemoteInput(List.of(sink), List.of(moved),
                source, snapshot, expected)).hasMessageContaining("original published generated owner");
        var stale = overlay.toBuilder().setArtifacts(0, template.toBuilder().setReadEpoch("7".repeat(64))).build();
        assertThatThrownBy(() -> GeneratedAnnIndexInputResolver.requireOriginalRemoteInput(List.of(sink), List.of(stale),
                source, snapshot, expected)).hasMessageContaining("original published generated owner");
        assertThatThrownBy(() -> GeneratedAnnIndexInputResolver.requireOriginalRemoteInput(List.of(sink),
                List.of(overlay.toBuilder().setCapability(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef()).build()),
                source, snapshot, expected)).hasMessageContaining("background overlay");
        var model = new org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot(
                "model", "original", 3, "sha256:" + expected.modelArtifactSha256(), expected.modelSignatureSha256());
        var measurement = new GeneratedAnnIndexInputResolver.Measurement("tenant", "catalog", "8".repeat(64), source,
                snapshot, expected.targetColumn(), expected.artifactId(), generation, manifest, model,
                java.util.Optional.of(template));
        assertThat(measurement.remoteInput()).contains(template);
        assertThatThrownBy(() -> new GeneratedAnnIndexInputResolver.Measurement("tenant", "catalog", "8".repeat(64),
                source, snapshot, expected.targetColumn(), expected.artifactId(), generation, manifest, model,
                java.util.Optional.of(stale.getArtifacts(0)))).hasMessageContaining("original remote input");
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
