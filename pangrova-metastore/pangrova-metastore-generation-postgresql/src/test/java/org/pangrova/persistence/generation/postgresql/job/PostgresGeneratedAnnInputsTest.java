package org.pangrova.persistence.generation.postgresql.job;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.dependency.GenerationDependencySet.GeneratedVectorPublication;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeGeneratedVectorIdentity;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.GenerationStageGraph.StagePlan;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.DefinitionSnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.generation.api.constants.GenerationOutputTypeIds.GENERATED_COLUMN_VALUES;
import static org.pangrova.generation.api.constants.GenerationOutputTypeIds.VECTOR_INDEX;

class PostgresGeneratedAnnInputsTest {
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "schema", "items");
    private static final String SOURCE = TABLE.toString();
    private static final NativeSourceIdentity PHYSICAL = new NativeSourceIdentity("selected", digest("a"));
    private static final GeneratedVectorPublication PUBLISHED = new GeneratedVectorPublication(
            "generated", digest("b"), digest("c"), "embedding", digest("d"), digest("e"), digest("f"), digest("0"));
    private static final NativeGeneratedVectorIdentity EXACT = new NativeGeneratedVectorIdentity(PHYSICAL, PUBLISHED);
    private static final ModelSnapshot MODEL = new ModelSnapshot(
            "embedding-model", "original", 1, "sha256:" + PUBLISHED.modelArtifactSha256(),
            PUBLISHED.modelSignatureSha256());
    private static final String EXECUTION = new GenerationJobKey("tenant", "index-job").executionId();

    @Test
    void claimAuthorizationRequiresTheExactGeneratedManifestAndRawTarget() {
        var job = consumerJob(EXACT);
        var manifest = publication(PHYSICAL);
        var dispatch = consumerDispatch("embedding", MODEL);
        assertThat(PostgresGenerationPublishedInputs.requireGeneratedAnnConsumer(job, dispatch, EXECUTION, manifest))
                .isEqualTo(EXACT);
        assertThatThrownBy(() -> PostgresGenerationPublishedInputs.requireGeneratedAnnConsumer(job,
                consumerDispatch("unrelated", MODEL), EXECUTION, manifest))
                .hasMessageContaining("exact original vector column");
        assertThatThrownBy(() -> PostgresGenerationPublishedInputs.requireGeneratedAnnConsumer(job, dispatch,
                "another-execution", manifest)).hasMessageContaining("original retained publication");
        var wrongSource = publication(new NativeSourceIdentity("selected", digest("9")));
        assertThatThrownBy(() -> PostgresGenerationPublishedInputs.requireGeneratedAnnConsumer(
                job, dispatch, EXECUTION, wrongSource)).hasMessageContaining("original retained publication");
    }

    @Test
    void compositeCannotClaimAnUnboundOrSubstitutedStage() {
        var job = consumerJob(EXACT);
        var pointer = new GenerationStageTemplate.PublicationRead(PUBLISHED.artifactId(), PUBLISHED.generation(),
                SOURCE, "42", PUBLISHED.manifestSha256());
        PostgresGenerationPublishedInputs.requireGeneratedAnnPointer(job, List.of(pointer));
        assertThatThrownBy(() -> PostgresGenerationPublishedInputs.requireGeneratedAnnPointer(job, List.of()))
                .hasMessageContaining("frozen stage publication pointer");
        assertThatThrownBy(() -> PostgresGenerationPublishedInputs.requireGeneratedAnnPointer(job, List.of(
                new GenerationStageTemplate.PublicationRead(PUBLISHED.artifactId(), PUBLISHED.generation(),
                        SOURCE, "42", digest("9"))))).hasMessageContaining("frozen stage publication pointer");
    }

    @Test
    void originalPublisherMustStillNameTheExactModelAndDeclaration() {
        var manifest = publication(PHYSICAL);
        var dispatch = consumerDispatch("embedding", MODEL);
        PostgresGenerationPublishedInputs.requireGeneratedAnnProducer(manifest,
                producerDispatch(PUBLISHED.schemaSha256()), dispatch, PUBLISHED);
        assertThatThrownBy(() -> PostgresGenerationPublishedInputs.requireGeneratedAnnProducer(manifest,
                producerDispatch(digest("8")), dispatch, PUBLISHED)).hasMessageContaining("source declaration");
        var different = new ModelSnapshot(MODEL.logicalName(), "replacement", 1,
                MODEL.deploymentVersion(), MODEL.signature());
        assertThatThrownBy(() -> PostgresGenerationPublishedInputs.requireGeneratedAnnProducer(manifest,
                producerDispatch(PUBLISHED.schemaSha256()), consumerDispatch("embedding", different), PUBLISHED))
                .hasMessageContaining("model differs");
    }

    private static GenerationJob consumerJob(NativeGeneratedVectorIdentity identity) {
        return new GenerationJob("tenant", "index-job", "index", VECTOR_INDEX, "7", SOURCE, "42",
                GenerationExecutionKind.BUILD, GenerationDependencySet.nativeGeneratedVectorSourceSnapshot(
                        SOURCE, "42", identity), GenerationEmptyPartitionPolicy.FORBID, "s3://index/build",
                "format", 2, 0, digest("2"), "writer", "", "idempotency", 1, 0,
                GenerationJobState.QUEUED, 0, NOW, NOW, NOW);
    }

    private static GenerationManifest publication(NativeSourceIdentity source) {
        return new GenerationManifest("tenant", "generated-job", PUBLISHED.artifactId(), GENERATED_COLUMN_VALUES,
                PUBLISHED.generation(), SOURCE, "42", GenerationExecutionKind.BUILD,
                GenerationDependencySet.nativeSourceSnapshot(SOURCE, "42", source),
                GenerationEmptyPartitionPolicy.FORBID, "format", 3, 0, digest("2"), "writer", "s3://generated/manifest",
                PUBLISHED.manifestSha256(), 2, 1, 64, NOW);
    }

    private static GenerationDispatchSpec consumerDispatch(String column, ModelSnapshot model) {
        return new GenerationDispatchSpec("index-job", graph(model), "tenant", "indexer",
                DeferredAuthorizationScope.raw(TABLE, Set.of(column), TABLE), 64, 1, 64, 1000);
    }

    private static GenerationDispatchSpec producerDispatch(String schema) {
        var definition = new DefinitionSnapshot(new WriteDeclarationSnapshot(TABLE,
                schema, PUBLISHED.generatedColumnsSha256(), true), List.of(MODEL));
        var scope = new DeferredAuthorizationScope(List.of(
                new TablePermission(TABLE, Set.of("text"), Privilege.SELECT,
                        AuthorizedReadMode.RAW_READ, PolicySnapshot.empty()),
                new TablePermission(TABLE, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.of(definition));
        return new GenerationDispatchSpec("generated-job", graph(MODEL), "tenant", "producer", scope,
                64, 1, 64, 1000);
    }

    private static GenerationStageGraph graph(ModelSnapshot model) {
        var binding = org.pangrova.protocol.v2.OperatorBinding.newBuilder().setPlanNodeId("model")
                .setCapability(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                .setModel(org.pangrova.protocol.v2.ModelBinding.newBuilder()
                        .setModel(org.pangrova.protocol.v2.VersionedRef.newBuilder().setId(model.logicalName())
                                .setVersion(model.deploymentVersion()).setSignatureSha256(
                                        com.google.protobuf.ByteString.fromHex(model.signature()))));
        byte[] bytes = org.pangrova.protocol.v2.OperatorBindingSet.newBuilder().addBindings(binding)
                .build().toByteArray();
        return new GenerationStageGraph(GenerationStageGraph.FORMAT_VERSION, GenerationGraphPurpose.ARTIFACT_GENERATION,
                List.of(StagePlan.of(0, 1, GenerationPageKind.SOURCE_MAP, new byte[] {1},
                        GenerationStageTemplate.of(bytes, List.of(), List.of()), List.of(), List.of(), true)),
                List.of(), List.of(model));
    }

    private static String digest(String digit) { return digit.repeat(64); }
}
