package org.pangrova.coordinator.feature;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.ModelBinding;
import org.pangrova.protocol.v2.NamedValue;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TypedValue;
import org.pangrova.protocol.v2.VersionedRef;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.exception.AuthorizationDeniedException;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetNativeGeneratedValueAuthorityTest {
    private static final String TENANT = "tenant";
    private static final String SOURCE = "lake.training.source";
    private static final String GENERATION = "1".repeat(64);
    private static final String MANIFEST = "2".repeat(64);
    private static final String MODEL_SHA = "3".repeat(64);
    private static final String MODEL_SIGNATURE = "4".repeat(64);
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");

    private static DatasetExternalMediaDerivation.NativeGeneratedValue receipt() {
        return new DatasetExternalMediaDerivation.NativeGeneratedValue("artifact", GENERATION,
                SOURCE, "42", MANIFEST, "embedding", MODEL_SIGNATURE);
    }

    private static DeferredAuthorizationScope scope() {
        var table = new QualifiedTableName("lake", "training", "source");
        return DeferredAuthorizationScope.raw(table, Set.of("content"), table);
    }

    private static GeneratedColumnDefinition column(int dimension) {
        return GeneratedColumnDefinition.newBuilder().setTargetColumn("embedding").setLogicalModelName("model")
                .addSourceColumns("content").setOutputType(VectorLogicalType.create(dimension))
                .setExecutionMode(org.pangrova.protocol.v2.ExecutionMode.EXECUTION_MODE_ASYNC)
                .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef()).build();
    }

    private static GenerationDispatchSpec dispatch() {
        var model = new DeferredAuthorizationScope.ModelSnapshot("model", "incarnation", 1,
                "sha256:" + MODEL_SHA, MODEL_SIGNATURE);
        var binding = OperatorBinding.newBuilder().setPlanNodeId("embed")
                .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                .setModel(ModelBinding.newBuilder().setModel(VersionedRef.newBuilder().setId(model.logicalName())
                        .setVersion(model.deploymentVersion()).setSignatureSha256(
                                ByteString.copyFrom(HexFormat.of().parseHex(model.signature()))))
                        .setBindingContractSha256(ByteString.copyFrom(new byte[32]))
                        .setOutputType(VectorLogicalType.create(3))).build();
        var template = GenerationStageTemplateCodec.freeze(new BoundExecutionPlan(new byte[]{1}, List.of(binding)),
                List.of(model));
        var stage = GenerationStageGraph.StagePlan.of(0, 1, GenerationPageKind.SOURCE_MAP, new byte[]{1},
                template, List.of(SOURCE), List.of("embedding"), true);
        var graph = new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION,
                GenerationGraphPurpose.ARTIFACT_GENERATION, List.of(stage), List.of(), List.of(model));
        return new GenerationDispatchSpec("job", graph, TENANT, "owner", scope(), 1024, 1, 1024, 1000);
    }

    private static GenerationManifest manifest(String source, String snapshot, String digest) {
        return new GenerationManifest(TENANT, "job", "artifact", GenerationOutputTypeIds.GENERATED_COLUMN_VALUES,
                GENERATION, source, snapshot, GenerationExecutionKind.BUILD,
                GenerationDependencySet.nativeSourceSnapshot(source, snapshot,
                        new GenerationDependencySet.NativeSourceIdentity("selected", "5".repeat(64))),
                GenerationEmptyPartitionPolicy.FORBID, "generated-column-values", 2, 0, "6".repeat(64),
                "writer", "s3://fixture/immutable-manifest", digest, 2, 1, 128, NOW);
    }

    private static GeneratedValueSnapshotPin pin(String principal) {
        return new GeneratedValueSnapshotPin(new GeneratedValueSnapshotPin.Reservation(
                TENANT, "artifact", GENERATION, SOURCE, "42",
                new GeneratedValueSnapshotPin.Source("query", "7".repeat(64), "8".repeat(64), "ICEBERG",
                        "uuid", "s3://fixture/table", "schema", "selected", "5".repeat(64)),
                new GenerationSubmissionAuthority(TENANT, principal, scope()), NOW),
                SnapshotPinState.PINNED, "job");
    }

    private static GenerationJobStore store(GenerationManifest manifest) {
        return store(manifest, false, pin("owner"), new AtomicInteger());
    }

    private static GenerationJobStore store(GenerationManifest manifest, boolean revoke,
            GeneratedValueSnapshotPin pin, AtomicInteger observedPin) {
        return (GenerationJobStore) Proxy.newProxyInstance(GenerationJobStore.class.getClassLoader(),
                new Class<?>[]{GenerationJobStore.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "findPublishedGeneration" -> Optional.of(manifest);
                    case "loadAuthorizedDispatchSpec" -> {
                        if (revoke) throw new AuthorizationDeniedException("original model grant revoked");
                        yield dispatch();
                    }
                    case "loadAuthorizedGeneratedValueSnapshotPin" -> {
                        observedPin.incrementAndGet();
                        yield Optional.of(pin);
                    }
                    default -> throw new AssertionError("Unexpected evidence fallback: " + method.getName());
                });
    }

    @Test
    void originalReceiptRequiresExactPublishedOwnerAndCurrentAuthorization() {
        var expected = receipt();
        var actual = manifest(SOURCE, "42", MANIFEST);
        var jobs = store(actual);
        assertThat(DatasetNativeGeneratedValueAuthority.load(jobs, TENANT, expected).manifest()).isEqualTo(actual);
        for (var wrong : List.of(manifest("lake.training.foreign", "42", MANIFEST),
                manifest(SOURCE, "43", MANIFEST), manifest(SOURCE, "42", "9".repeat(64)))) {
            assertThatThrownBy(() -> DatasetNativeGeneratedValueAuthority.load(store(wrong), TENANT, expected))
                    .hasMessageContaining("immutable published manifest");
        }
        var pinReads = new AtomicInteger();
        var revoked = store(actual, true, pin("owner"), pinReads);
        assertThatThrownBy(() -> DatasetNativeGeneratedValueAuthority.load(revoked, TENANT, expected))
                .isInstanceOf(AuthorizationDeniedException.class);
        assertThat(pinReads.get()).isZero();
        var foreign = store(actual, false, pin("foreign"), new AtomicInteger());
        assertThatThrownBy(() -> DatasetNativeGeneratedValueAuthority.load(foreign, TENANT, expected))
                .hasMessageContaining("original authorized pin");
    }

    @Test
    void exactModelArtifactSignatureAndFrozenOutputContractAreRequired() {
        var expected = receipt();
        DatasetNativeGeneratedValueAuthority.requireModel(expected, MODEL_SHA, column(3), dispatch());
        assertThatThrownBy(() -> DatasetNativeGeneratedValueAuthority.requireModel(
                expected, "9".repeat(64), column(3), dispatch())).hasMessageContaining("model artifact");
        var wrongModel = new DatasetExternalMediaDerivation.NativeGeneratedValue("artifact", GENERATION,
                SOURCE, "42", MANIFEST, "embedding", "f".repeat(64));
        assertThatThrownBy(() -> DatasetNativeGeneratedValueAuthority.requireModel(
                wrongModel, MODEL_SHA, column(3), dispatch())).hasMessageContaining("signature");
        assertThatThrownBy(() -> DatasetNativeGeneratedValueAuthority.requireModel(
                expected, MODEL_SHA, column(4), dispatch())).hasMessageContaining("frozen model result");
    }

    private static NamedValue property(String name, String value) {
        return NamedValue.newBuilder().setName(name).setValue(TypedValue.newBuilder().setStringValue(value)).build();
    }

    private static ArtifactBinding artifact() {
        return ArtifactBinding.newBuilder().setArtifactId("artifact").setGeneration(GENERATION)
                .setSourceId(SOURCE).setSourceSnapshot("42").setReadEpoch(MANIFEST)
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .addProperties(property("target_column", "embedding")).addProperties(property("output_type", "VECTOR(3)"))
                .addProperties(property("source_encoding", org.pangrova.planner.constants.GeneratedColumnSourceEncoding.NAME))
                .addProperties(property("execution_mode", "EXECUTION_MODE_ASYNC"))
                .addProperties(property("source_column.0", "content"))
                .addProperties(NamedValue.newBuilder().setName("vector_dimension")
                        .setValue(TypedValue.newBuilder().setInt64Value(3))).build();
    }

    @Test
    void exactTargetDimensionManifestAndLocatorAreNotSubstitutable() {
        var expected = receipt();
        var good = artifact();
        DatasetNativeGeneratedValueAuthority.requireArtifact(expected, column(3), good);
        for (var wrong : List.of(good.toBuilder().setReadEpoch("9".repeat(64)).build(),
                good.toBuilder().setProperties(0, property("target_column", "foreign")).build(),
                good.toBuilder().clearRowLocator().build(),
                good.toBuilder().setProperties(1, property("output_type", "VECTOR(3,DOUBLE)")).build())) {
            assertThatThrownBy(() -> DatasetNativeGeneratedValueAuthority.requireArtifact(expected, column(3), wrong))
                    .hasMessageContaining("VECTOR and row-locator");
        }
        assertThatThrownBy(() -> DatasetNativeGeneratedValueAuthority.requireArtifact(expected, column(4), good))
                .hasMessageContaining("VECTOR and row-locator");
        assertThatThrownBy(() -> DatasetNativeGeneratedValueAuthority.requireArtifact(expected, column(3),
                good.toBuilder().setProperties(4, property("source_column.0", "other_content")).build()))
                .hasMessageContaining("ordered input columns");
    }
}
