package org.pangrova.generation.publication.read;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.generation.submission.GenerationStageGraphFactory;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PublishedInput;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactDependency;
import org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedPublishedAuthorityTest {
    private static final String TENANT = "tenant";
    private static final String SOURCE = "catalog.schema.table";
    private static final String ARTIFACT = "generated-values-" + "22".repeat(32);
    private static final String GENERATION = "11".repeat(32);
    private static final String SHA = "33".repeat(32);

    @Test
    void publishedVersionedScopeMustMatchOriginalDurableGraphAndEveryExactMember() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var fixture = fixture(provider);
            var original = fixture.template();
            assertThat(original.hasOriginalGeneratedValuesStorage()).isTrue();
            assertThat(original.hasOriginalIndexStorage()).isFalse();
            var qualified = materialize(original, fixture.evidence());
            PublishedGenerationBindingChecksum.verify(qualified);
            assertThat(qualified.getSplitObjectsCount()).isEqualTo(2);
            assertThat(qualified.getSplitObjectsList()).allSatisfy(object ->
                    assertThat(object.getExactRevision().getVersionId()).isEqualTo("original-version"));
            var stripped = original.toBuilder().clearOriginalGeneratedValuesStorage().build();
            assertThatThrownBy(() -> materialize(stripped, fixture.evidence()))
                    .isInstanceOf(IllegalStateException.class);
            var other = original.toBuilder().setOriginalGeneratedValuesStorage(
                    original.getOriginalGeneratedValuesStorage().toBuilder().setRootUri("s3://foreign/root")).build();
            assertThatThrownBy(() -> materialize(other, fixture.evidence())).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> materialize(original, new PublishedInput(fixture.evidence().manifest(),
                    fixture.evidence().outputs(), Set.of("object-a")))).isInstanceOf(IllegalStateException.class);
            var oldMember = fixture.evidence().outputs().get(0);
            var missing = new GenerationOutput(oldMember.objectId(), oldMember.opaqueUri(), oldMember.objectRole(),
                    oldMember.sourceObjectId(), oldMember.ordinal(), oldMember.scope(), oldMember.sizeBytes(),
                    oldMember.rowCount(), oldMember.checksumSha256(), "");
            var incomplete = new PublishedInput(fixture.evidence().manifest(),
                    List.of(missing, fixture.evidence().outputs().get(1)), Set.of("object-a"),
                    fixture.evidence().originalDispatch());
            assertThatThrownBy(() -> materialize(original, incomplete)).isInstanceOf(IllegalArgumentException.class);
            var oldLocator = fixture.evidence().outputs().get(1);
            var oldRevision = oldLocator.exactRevision().orElseThrow();
            String anotherUri = oldLocator.opaqueUri().replace("44".repeat(32), "55".repeat(32));
            var changed = new ExactObjectRevision(provider, SHA,
                    oldRevision.objectKey().replace("44".repeat(32), "55".repeat(32)),
                    oldRevision.versionId(), oldRevision.sizeBytes());
            var another = new GenerationOutput(oldLocator.objectId(), anotherUri, oldLocator.objectRole(),
                    oldLocator.sourceObjectId(), oldLocator.ordinal(), oldLocator.scope(), oldLocator.sizeBytes(),
                    oldLocator.rowCount(), oldLocator.checksumSha256(), "", oldLocator.s3VersionId(),
                    Optional.of(changed));
            assertThatThrownBy(() -> materialize(original, new PublishedInput(fixture.evidence().manifest(),
                    List.of(oldMember, another), Set.of("object-a"), fixture.evidence().originalDispatch())))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("fenced physical pair");
        }
    }

    private static ArtifactBinding materialize(ArtifactBinding template, PublishedInput evidence) {
        String uri = "s3://bucket/source";
        var split = DataSplit.newBuilder().setConnectorId("test").setSourceId(SOURCE).setSourceSnapshot("42")
                .setDataObjectId("object-a").setOpaqueLocation(uri)
                .setSplitId(org.pangrova.protocol.source.DataSplitProtoCodec.stableSplitId(
                        "test", SOURCE, "42", "object-a", uri, 0, 0)).build();
        var binding = OperatorBinding.newBuilder().setPlanNodeId("generated-overlay").addArtifacts(template).build();
        return PublishedGenerationBindingResolver.materializePrepared(List.of(binding), List.of(split),
                Map.of(PublishedGenerationBindingResolver.publicationRead(template), evidence)).get(0).getArtifacts(0);
    }

    private record Fixture(ArtifactBinding template, PublishedInput evidence) {}

    private static Fixture fixture(StorageType provider) {
        var format = BuiltInCapabilityCatalog.generatedValuesArtifactFormat();
        var deps = GenerationDependencySet.sourceSnapshot(SOURCE, "42");
        var digest = ByteString.copyFrom(HexFormat.of().parseHex(SHA));
        String relative = "generated/v2/tenants/" + Sha256Digests.sha256Hex(TENANT).substring(0, 32)
                + "/artifacts/" + ARTIFACT + "/generation-" + GENERATION;
        String uri = (provider == StorageType.S3 ? "s3://" : "oss://") + "bucket/" + relative;
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri(uri).setExactRevisionScopeSha256(digest)
                .setRequireS3Version(provider == StorageType.S3)
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("artifact-generated")
                        .setConnectorProvider("lance").setCatalogIncarnationId("original").setCatalogRevision(1)
                        .setConfigurationFingerprint(Checksum.newBuilder()
                                .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(digest)));
        if (provider == StorageType.OSS) authority.setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        var output = ArtifactWriteBinding.newBuilder().setArtifactId(ARTIFACT).setArtifactType("GENERATED_COLUMN_VALUES")
                .setSourceId(SOURCE).setSourceSnapshot("42").setGeneration(GENERATION).setStagingUri(uri)
                .setFormat(format).setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setStorageAuthority(authority).setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD)
                .setEmptyPartitionPolicy(ArtifactEmptyPartitionPolicy.ARTIFACT_EMPTY_PARTITION_POLICY_FORBID)
                .addAllDependencies(deps.dependencies().stream().map(dependency -> ArtifactDependency.newBuilder()
                        .setKind(dependency.kind()).setId(dependency.id()).setVersion(dependency.version()).build())
                        .toList()).setDependencySetChecksum(PublishedGenerationBindingValidator.sha256(deps.sha256()))
                .build();
        var manifest = new GenerationManifest(TENANT, "job", ARTIFACT, output.getArtifactType(), GENERATION, SOURCE,
                "42", GenerationExecutionKind.BUILD, deps, GenerationEmptyPartitionPolicy.FORBID,
                format.getFormatId(), format.getMajorVersion(), format.getMinorVersion(),
                HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()), format.getWriterBuildId(),
                "metadata://artifact-generation/" + SHA, SHA, 2, 1, 200, Instant.EPOCH);
        var binding = OperatorBinding.newBuilder().setPlanNodeId("sink")
                .setCapability(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef())
                .setOutputArtifact(output).build();
        var dispatch = GenerationDispatchSpecFactory.create("job", GenerationStageGraphFactory.forArtifactPages(
                new byte[]{1}, OperatorBindingSet.newBuilder().addBindings(binding).build().toByteArray(),
                List.of(), List.of()), TENANT, "principal",
                DeferredAuthorizationScope.raw(new QualifiedTableName("catalog", "schema", "table"), Set.of("text"),
                        new QualifiedTableName("catalog", "schema", "table")),
                new GenerationDispatchSpec.ResourceGrant(1, 1, 1, 1));
        var objects = List.of(object(uri, relative, provider, "GENERATED_VALUES", 0),
                object(uri, relative, provider, "ROW_LOCATORS", 1));
        return new Fixture(PublishedGenerationBindingResolver.bindingTemplate(manifest, output),
                new PublishedInput(manifest, objects, Set.of("object-a"), Optional.of(dispatch)));
    }

    private static GenerationOutput object(String root, String relative, StorageType provider, String role, int ordinal) {
        String suffix = "/attempt-" + "44".repeat(32) + "/" + role + "-" + SHA + ".bin";
        var exact = new ExactObjectRevision(provider, SHA, relative + suffix, "original-version", 100);
        return new GenerationOutput(role, root + suffix, role, "object-a", ordinal, GenerationOutputScope.SOURCE_OBJECT,
                100, 1, SHA, "", provider == StorageType.S3 ? exact.versionId() : "", Optional.of(exact));
    }
}
