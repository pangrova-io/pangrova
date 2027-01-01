package org.pangrova.generation.publication.read;

import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver.NativeIndexWindow;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver.Overlay;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver.GenerationResolutionIntent;
import org.pangrova.generation.publication.enums.GenerationSourceCoverage;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PublishedInput;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PublishedGenerationBindingResolverTest {

    private static final String SHA = "11".repeat(32);
    private static final Instant PUBLISHED_AT = Instant.parse("2026-09-09T00:00:00Z");
    private static final String TENANT = "tenant";

    @Test
    void resolvesAcrossQuerySpecificScanDetailThenLoadsOnlyOneTaskSourceBundle() throws Exception {
        StoreStub store = new StoreStub(outputs("object-a"));
        PublishedGenerationBindingResolver resolver =
                new PublishedGenerationBindingResolver(store);
        DataSplit split = splitWithScanDetail("object-a", "snapshot-1");
        assertThat(split).isNotEqualTo(split("object-a", "snapshot-1"));

        var resolved = resolver.resolveTemplate(intent(), List.of(split)).orElseThrow().binding();
        assertThat(resolved.getSplitObjectsCount()).isZero();
        assertThat(resolved.hasBindingChecksum()).isFalse();

        OperatorBinding taskBinding = resolver.materializeForTasks(
                TENANT,
                List.of(OperatorBinding.newBuilder()
                        .setPlanNodeId("retrieval-1")
                        .setCapability(BuiltInCapabilityCatalog.diskAnnRetrievalPlanRef())
                        .addArtifacts(resolved)
                        .build()),
                List.of(List.of(split))).get(0).get(0);
        var artifact = taskBinding.getArtifacts(0);
        assertThat(artifact.getSplitObjectsList())
                .extracting(object -> object.getObjectRole())
                .containsExactly("DISKANN_GRAPH", "RAW_VECTORS", "ROW_LOCATORS");
        assertThat(store.requestedSources).containsExactly("object-a");
        PublishedGenerationBindingChecksum.verify(artifact);
    }

    @Test
    void signedPublishedIndexReadPreservesOnlyOriginalVersionedStorage() {
        var store = new StoreStub(versionedOutputs(SHA));
        store.originalStorage = indexStorage();
        var artifact = materializeIndex(store);
        assertThat(artifact.getOriginalIndexStorage()).isEqualTo(store.originalStorage);
        assertThat(artifact.getSplitObjectsList()).allMatch(object -> object.hasExactRevision()
                && object.getExactRevision().getVersionId().equals("original-version"));
        PublishedGenerationBindingChecksum.verify(artifact);
        var changed = artifact.toBuilder().clearOriginalIndexStorage().build();
        assertThatThrownBy(() -> PublishedGenerationBindingChecksum.verify(changed))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("checksum mismatch");
    }

    @Test
    void refusesVersionedPublishedMemberWithMissingOrDifferentOwner() {
        var missing = new StoreStub(versionedOutputs(SHA));
        missing.originalStorage = null;
        assertThatThrownBy(() -> materializeIndex(missing)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("lacks its original read authority");
        var wrong = new StoreStub(versionedOutputs("22".repeat(32)));
        wrong.originalStorage = indexStorage();
        assertThatThrownBy(() -> materializeIndex(wrong)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("frozen storage authority");
    }

    @Test
    void legacyIndexTemplateCannotReachObjectMaterialization() {
        var store = new StoreStub(outputs("object-a"));
        store.originalStorage = null;
        var resolver = new PublishedGenerationBindingResolver(store);
        assertThatThrownBy(() -> resolver.resolveTemplate(intent(), List.of(split("object-a", "snapshot-1"))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("rebuild the index");
        assertThat(store.requestedSources).isEmpty();
    }

    @Test
    void exportCannotActAsANativeIndexPublication() {
        var store = new StoreStub(versionedOutputs(SHA));
        store.executionKind = org.pangrova.generation.api.enums.GenerationExecutionKind.EXPORT;
        var resolver = new PublishedGenerationBindingResolver(store);
        assertThatThrownBy(() -> resolver.resolveTemplate(intent(), List.of(split("object-a", "snapshot-1"))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("background BUILD");
        assertThat(store.requestedSources).isEmpty();
    }

    private static org.pangrova.protocol.v2.ArtifactBinding materializeIndex(StoreStub store) {
        var resolver = new PublishedGenerationBindingResolver(store);
        var splits = List.of(split("object-a", "snapshot-1"));
        var template = resolver.resolveTemplate(intent(), splits).orElseThrow().binding();
        var operator = OperatorBinding.newBuilder().setPlanNodeId("retrieval-1")
                .setCapability(BuiltInCapabilityCatalog.diskAnnRetrievalPlanRef()).addArtifacts(template).build();
        return resolver.materializeForTasks(TENANT, List.of(operator), List.of(splits)).get(0).get(0).getArtifacts(0);
    }

    private static ArtifactStorageAuthority indexStorage() {
        var digest = ByteString.copyFrom(java.util.HexFormat.of().parseHex(SHA));
        return ArtifactStorageAuthority.newBuilder().setRequireS3Version(true)
                .setRootUri("s3://artifacts/index-1/7").setExactRevisionScopeSha256(digest)
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("artifact-catalog")
                        .setConnectorProvider("iceberg").setCatalogIncarnationId("artifact-catalog-original")
                        .setCatalogRevision(7).setConfigurationFingerprint(Checksum.newBuilder()
                                .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(digest))).build();
    }

    private static List<GenerationOutput> versionedOutputs(String scope) {
        return outputs("object-a").stream().map(output -> versionedOutput(output, scope)).toList();
    }

    private static GenerationOutput versionedOutput(GenerationOutput output, String scope) {
        String key = "index-1/7/attempt-original/" + output.objectId();
        var revision = new ExactObjectRevision(StorageType.S3, scope, key, "original-version", output.sizeBytes());
        return new GenerationOutput(output.objectId(), "s3://artifacts/" + key, output.objectRole(),
                output.sourceObjectId(), output.ordinal(), output.scope(), output.sizeBytes(), output.rowCount(),
                output.checksumSha256(), output.encryptionKeyRef(), revision.versionId(), Optional.of(revision));
    }

    @Test
    void selectedSourceDependencyMustMatchBeforeRangeOrDispatchHydration() {
        var expected = GenerationDependencySet.nativeSourceSnapshot("catalog.schema.table", "snapshot-1",
                new NativeSourceIdentity("exact-selected-source", "a".repeat(64)));
        var request = new GenerationResolutionIntent(TENANT, "index-1", "VECTOR_INDEX", "7",
                "catalog.schema.table", "snapshot-1", GenerationSourceCoverage.COMPLETE_GENERATION,
                Optional.of(expected));
        var splits = List.of(split("object-a", "snapshot-1"));

        var historical = new StoreStub(outputs("object-a"));
        assertThat(new PublishedGenerationBindingResolver(historical).resolveTemplate(request, splits)).isEmpty();
        assertThat(historical.rangeReads).isZero();
        assertThat(historical.dispatchReads).isZero();

        var anotherSource = new StoreStub(outputs("object-a"), false,
                GenerationDependencySet.nativeSourceSnapshot("catalog.schema.table", "snapshot-1",
                        new NativeSourceIdentity("other", "a".repeat(64))));
        assertThat(new PublishedGenerationBindingResolver(anotherSource).resolveTemplate(request, splits)).isEmpty();
        assertThat(anotherSource.rangeReads).isZero();
        assertThat(anotherSource.dispatchReads).isZero();

        var anotherOwner = new StoreStub(outputs("object-a"), false,
                GenerationDependencySet.nativeSourceSnapshot("catalog.schema.table", "snapshot-1",
                        new NativeSourceIdentity("exact-selected-source", "b".repeat(64))));
        assertThat(new PublishedGenerationBindingResolver(anotherOwner).resolveTemplate(request, splits)).isEmpty();
        assertThat(anotherOwner.rangeReads).isZero();
        assertThat(anotherOwner.dispatchReads).isZero();

        var selected = new StoreStub(outputs("object-a"), false, expected);
        var resolved = new PublishedGenerationBindingResolver(selected).resolveTemplate(request, splits).orElseThrow();
        assertThat(resolved.binding().getDependenciesList()).extracting(value -> value.getKind())
                .containsExactly("SOURCE_OWNER", "SOURCE_SELECTION", "SOURCE_SNAPSHOT");
        assertThat(selected.rangeReads).isEqualTo(1);
        assertThat(selected.dispatchReads).isEqualTo(1);
    }

    @Test
    void unqualifiedGeneratedVectorCompositeCannotEscapeTheOriginalPublicationResolver() {
        String sourceId = "catalog.schema.table";
        var identity = new NativeSourceIdentity("exact-selected-source", "a".repeat(64));
        var publication = new GenerationDependencySet.GeneratedVectorPublication("generated-1", "b".repeat(64),
                "c".repeat(64), "embedding", "d".repeat(64), "e".repeat(64), "f".repeat(64), "0".repeat(64));
        var composite = GenerationDependencySet.nativeGeneratedVectorSourceSnapshot(sourceId, "snapshot-1",
                new GenerationDependencySet.NativeGeneratedVectorIdentity(identity, publication));
        var splits = List.of(split("object-a", "snapshot-1"));
        var store = new StoreStub(outputs("object-a"), false, composite);
        var request = new GenerationResolutionIntent(TENANT, "index-1", "VECTOR_INDEX", "7",
                sourceId, "snapshot-1", GenerationSourceCoverage.COMPLETE_GENERATION, Optional.of(composite));
        assertThat(new PublishedGenerationBindingResolver(store).resolveTemplate(request, splits)).isEmpty();
        assertThat(store.rangeReads).isZero();
        assertThat(store.dispatchReads).isZero();
        var legacy = new GenerationResolutionIntent(TENANT, "index-1", "VECTOR_INDEX", "7", sourceId,
                "snapshot-1", GenerationSourceCoverage.COMPLETE_GENERATION, Optional.empty());
        assertThat(new PublishedGenerationBindingResolver(store).resolveTemplate(legacy, splits)).isEmpty();
        assertThat(store.rangeReads).isZero();
        assertThat(store.dispatchReads).isZero();
        var wrongKind = new StoreStub(outputs("object-a"), true, composite);
        assertThatThrownBy(() -> wrongKind.findPublishedGeneration(TENANT, "index-1", "7", "snapshot-1"))
                .hasMessageContaining("VECTOR_INDEX BUILD");
        var normal = GenerationDependencySet.nativeSourceSnapshot(sourceId, "snapshot-1", identity);
        var standard = new StoreStub(outputs("object-a"), false, normal);
        var ordinary = new GenerationResolutionIntent(TENANT, "index-1", "VECTOR_INDEX", "7",
                sourceId, "snapshot-1", GenerationSourceCoverage.COMPLETE_GENERATION, Optional.of(normal));
        assertThat(new PublishedGenerationBindingResolver(standard).resolveTemplate(ordinary, splits)).isPresent();
        assertThat(standard.rangeReads).isEqualTo(1);
        assertThat(standard.dispatchReads).isEqualTo(1);
    }

    @Test
    void sourceSnapshotMismatchSelectsExactPlan() {
        PublishedGenerationBindingResolver resolver =
                new PublishedGenerationBindingResolver(new StoreStub(outputs("object-a")));
        assertThat(resolver.resolveTemplate(
                intent(), List.of(split("object-a", "snapshot-2"))))
                .isEmpty();
    }

    @Test
    void incompletePublishedBundleFailsClosedAtTaskMaterialization() {
        StoreStub store = new StoreStub(outputs("object-a").subList(0, 2));
        PublishedGenerationBindingResolver resolver =
                new PublishedGenerationBindingResolver(store);
        DataSplit split = split("object-a", "snapshot-1");
        var template = resolver.resolveTemplate(intent(), List.of(split))
                .orElseThrow().binding();

        assertThatThrownBy(() -> resolver.materializeForTasks(
                TENANT,
                List.of(OperatorBinding.newBuilder()
                        .setPlanNodeId("retrieval-1")
                        .setCapability(BuiltInCapabilityCatalog.diskAnnRetrievalPlanRef())
                        .addArtifacts(template)
                        .build()),
                List.of(List.of(split))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("roles are incomplete");
    }

    @Test
    void sharesBm25GenerationStatsWhileKeepingEachTaskSourceBundleLocal() {
        var outputs = new java.util.ArrayList<>(bm25Outputs("object-a"));
        outputs.addAll(bm25Outputs("object-b").subList(1, 3));
        StoreStub store = new StoreStub(outputs, true);
        PublishedGenerationBindingResolver resolver = new PublishedGenerationBindingResolver(store);
        DataSplit first = split("object-a", "snapshot-1");
        DataSplit second = split("object-b", "snapshot-1");

        var resolved = resolver.resolveTemplate(bm25Intent(), List.of(first, second)).orElseThrow().binding();
        var operator = OperatorBinding.newBuilder().setPlanNodeId("retrieval-1")
                .setCapability(BuiltInCapabilityCatalog.bm25RetrievalPlanRef()).addArtifacts(resolved).build();
        var window = resolver.materializeForTasks(TENANT, List.of(operator), List.of(List.of(first), List.of(second)));

        assertThat(window).hasSize(2);
        for (int partition = 0; partition < window.size(); partition++) {
            var artifact = window.get(partition).get(0).getArtifacts(0);
            var objects = artifact.getSplitObjectsList();
            assertThat(objects).extracting(object -> object.getObjectRole())
                    .containsExactly("BM25_CORPUS_STATS", "BM25_POSTINGS", "ROW_LOCATORS");
            assertThat(objects.get(0).getScope())
                    .isEqualTo(org.pangrova.protocol.v2.ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_GENERATION);
            assertThat(objects.subList(1, 3)).extracting(object -> object.getSourceObjectId())
                    .containsOnly(partition == 0 ? "object-a" : "object-b");
            PublishedGenerationBindingChecksum.verify(artifact);
        }
        assertThat(window.get(0).get(0).getArtifacts(0).getSplitObjects(0))
                .isEqualTo(window.get(1).get(0).getArtifacts(0).getSplitObjects(0));
        assertThat(store.requestedSources).containsExactlyInAnyOrder("object-a", "object-b");
    }

    @Test
    void liveTaskWindowRejectsFrozenGeneratedVectorBeforeLoadingPublishedObjects() {
        var fixture = frozenGeneratedVectorIndex();
        assertThatThrownBy(() -> new PublishedGenerationBindingResolver(fixture.store()).materializeForTasks(
                TENANT, List.of(fixture.binding()), List.of(fixture.splits())))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("generated VECTOR input");
        assertThat(fixture.store().requestedSources).isEmpty();
        assertThat(fixture.store().dispatchReads).isZero();
    }

    @Test
    void preparedTaskWindowRejectsFrozenGeneratedVectorEvenWithExactIndexObjects() {
        var fixture = frozenGeneratedVectorIndex();
        var artifact = fixture.binding().getArtifacts(0);
        var manifest = fixture.store()
                .findPublishedGeneration(TENANT, "index-1", "7", "snapshot-1").orElseThrow();
        var prepared = Map.of(PublishedGenerationBindingResolver.publicationRead(artifact),
                new PublishedInput(manifest, versionedOutputs(SHA), Set.of("object-a")));
        assertThatThrownBy(() -> PublishedGenerationBindingResolver.materializePrepared(
                List.of(fixture.binding()), fixture.splits(), prepared))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("generated VECTOR input");
    }

    @Test
    void exactTransactionEvidenceAdmitsOnlyTheSameGeneratedAnnQueryOwnerAtAllThreeEntrypoints() {
        var fixture = frozenGeneratedVectorIndex();
        var store = fixture.store();
        var resolver = new PublishedGenerationBindingResolver(store);
        var now = java.time.Instant.parse("2026-01-01T00:00:00Z");
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                "query-1", "coordinator", "incarnation", 7, now, now.plusSeconds(20));
        var foreign = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                "query-1", "coordinator", "other", 8, now, now.plusSeconds(20));
        var scope = new PublishedGenerationBindingResolver.LiveRead(anchor, "owner");
        var selected = fixture.splits().stream().map(split -> split.toBuilder().setCatalog(
                org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("catalog")).build())
                .toList();
        var manifest = store.findPublishedGeneration(TENANT, "index-1", "7", "snapshot-1").orElseThrow();
        var identity = manifest.dependencySet().nativeGeneratedVectorIdentity(
                manifest.sourceId(), manifest.sourceSnapshot()).orElseThrow();
        resolver.installGeneratedAnnRead((principal, index, indexGraph, sourceGraph, catalog) ->
                assertThat(principal).isEqualTo("owner"));
        store.generatedQuery = anchor;
        assertThat(resolver.resolveGeneratedAnn(intent(), selected, scope, identity.source(), "embedding"))
                .isPresent();
        assertThat(resolver.resolveGeneratedAnn(intent(), selected, scope, identity.source(), "other"))
                .isEmpty();
        var outputs = resolver.materializeForTasks(TENANT, Optional.of(scope),
                List.of(fixture.binding()), List.of(selected));
        assertThat(outputs.get(0).get(0).getArtifacts(0).getSplitObjectsCount()).isEqualTo(3);
        var issued = store.lastGeneratedRead;
        var prepared = Map.of(PublishedGenerationBindingResolver.publicationRead(fixture.binding().getArtifacts(0)),
                new PublishedInput(manifest, issued.outputs(), issued.sourceObjects(), Optional.empty(),
                        List.of(issued)));
        assertThat(PublishedGenerationBindingResolver.materializePrepared(List.of(fixture.binding()),
                selected, prepared, Optional.of(anchor))).isEqualTo(outputs.get(0));
        assertThatThrownBy(() -> PublishedGenerationBindingResolver.materializePrepared(List.of(fixture.binding()),
                selected, prepared, Optional.of(foreign))).hasMessageContaining("fenced query window");
    }

    @ParameterizedTest
    @ValueSource(ints = {257, 513})
    void generatedAnnPlanningAndDispatchUseBoundedOriginalReceiptsForManyExactSources(int count) {
        var fixture = frozenGeneratedVectorIndex(count);
        var store = fixture.store();
        var resolver = new PublishedGenerationBindingResolver(store);
        var now = java.time.Instant.parse("2026-01-01T00:00:00Z");
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                "query-1", "coordinator", "incarnation", 7, now, now.plusSeconds(20));
        var scope = new PublishedGenerationBindingResolver.LiveRead(anchor, "owner");
        resolver.installGeneratedAnnRead((principal, index, indexGraph, sourceGraph, catalog) ->
                assertThat(principal).isEqualTo("owner"));
        store.generatedQuery = anchor;
        var selected = fixture.splits().stream().map(split -> split.toBuilder().setCatalog(
                org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("catalog")).build())
                .toList();
        var manifest = store.findPublishedGeneration(TENANT, "index-1", "7", "snapshot-1").orElseThrow();
        var identity = manifest.dependencySet().nativeGeneratedVectorIdentity(
                manifest.sourceId(), manifest.sourceSnapshot()).orElseThrow();

        assertThat(resolver.resolveGeneratedAnn(intent(), selected, scope, identity.source(), "embedding")).isPresent();
        var expectedWindows = new java.util.ArrayList<>(java.util.Collections.nCopies(count / 256, 256));
        expectedWindows.add(count % 256);
        assertThat(store.generatedReadWindowSizes).containsExactlyElementsOf(expectedWindows);
        assertThat(store.rangeReadWindowSizes).containsExactlyElementsOf(expectedWindows);
        assertThat(store.rangeReadWindows.stream().flatMap(Set::stream).toList())
                .containsExactlyInAnyOrderElementsOf(selected.stream().map(DataSplit::getDataObjectId).toList());
        var tasks = List.of(selected.subList(0, 128), selected.subList(128, count));
        var bindings = resolver.materializeForTasks(TENANT, Optional.of(scope), List.of(fixture.binding()), tasks);
        expectedWindows.addAll(List.copyOf(expectedWindows));
        assertThat(store.generatedReadWindowSizes).containsExactlyElementsOf(expectedWindows);
        assertThat(bindings).hasSize(2);
        assertThat(bindings.get(0).get(0).getArtifacts(0).getSplitObjectsCount()).isEqualTo(128 * 3);
        assertThat(bindings.get(1).get(0).getArtifacts(0).getSplitObjectsCount()).isEqualTo((count - 128) * 3);
        for (int task = 0; task < tasks.size(); task++) {
            var ids = tasks.get(task).stream().map(DataSplit::getDataObjectId)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            assertThat(bindings.get(task).get(0).getArtifacts(0).getSplitObjectsList())
                    .extracting(org.pangrova.protocol.v2.ArtifactObject::getSourceObjectId)
                    .containsOnlyElementsOf(ids);
        }
    }

    @Test
    void missingLaterGeneratedAnnRangeCannotReturnAnIncompleteTemplateOrClaim() {
        var fixture = frozenGeneratedVectorIndex(257);
        var store = fixture.store();
        var resolver = new PublishedGenerationBindingResolver(store);
        var now = java.time.Instant.parse("2026-01-01T00:00:00Z");
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                "query-1", "coordinator", "incarnation", 7, now, now.plusSeconds(20));
        var scope = new PublishedGenerationBindingResolver.LiveRead(anchor, "owner");
        resolver.installGeneratedAnnRead((principal, index, indexGraph, sourceGraph, catalog) ->
                assertThat(principal).isEqualTo("owner"));
        store.generatedQuery = anchor;
        store.rejectRangeWindow = 2;
        var selected = fixture.splits().stream().map(split -> split.toBuilder().setCatalog(
                org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("catalog")).build())
                .toList();
        var manifest = store.findPublishedGeneration(TENANT, "index-1", "7", "snapshot-1").orElseThrow();
        var identity = manifest.dependencySet().nativeGeneratedVectorIdentity(
                manifest.sourceId(), manifest.sourceSnapshot()).orElseThrow();

        assertThat(resolver.resolveGeneratedAnn(intent(), selected, scope, identity.source(), "embedding")).isEmpty();
        assertThat(store.rangeReadWindowSizes).containsExactly(256, 1);
        assertThat(store.generatedReadWindowSizes).isEmpty();
    }

    @Test
    void rejectedLaterGeneratedAnnWindowCannotReturnAPartialDispatch() {
        var fixture = frozenGeneratedVectorIndex(257);
        var store = fixture.store();
        var resolver = new PublishedGenerationBindingResolver(store);
        var now = java.time.Instant.parse("2026-01-01T00:00:00Z");
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                "query-1", "coordinator", "incarnation", 7, now, now.plusSeconds(20));
        var scope = new PublishedGenerationBindingResolver.LiveRead(anchor, "owner");
        resolver.installGeneratedAnnRead((principal, index, indexGraph, sourceGraph, catalog) ->
                assertThat(principal).isEqualTo("owner"));
        store.generatedQuery = anchor;
        store.rejectGeneratedWindow = 2;
        var selected = fixture.splits().stream().map(split -> split.toBuilder().setCatalog(
                org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("catalog")).build())
                .toList();
        assertThatThrownBy(() -> resolver.materializeForTasks(TENANT, Optional.of(scope), List.of(fixture.binding()),
                List.of(selected.subList(0, 128), selected.subList(128, 257))))
                .hasMessageContaining("later current authority denied");
        assertThat(store.generatedReadWindowSizes).containsExactly(256, 1);
    }

    @Test
    void alteredLaterGeneratedAnnReceiptAndPreparedCatalogIdentityAreRejected() {
        var fixture = frozenGeneratedVectorIndex(257);
        var store = fixture.store();
        var resolver = new PublishedGenerationBindingResolver(store);
        var now = java.time.Instant.parse("2026-01-01T00:00:00Z");
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                "query-1", "coordinator", "incarnation", 7, now, now.plusSeconds(20));
        var scope = new PublishedGenerationBindingResolver.LiveRead(anchor, "owner");
        resolver.installGeneratedAnnRead((principal, index, indexGraph, sourceGraph, catalog) ->
                assertThat(principal).isEqualTo("owner"));
        store.generatedQuery = anchor;
        store.alterGeneratedWindow = 2;
        var selected = fixture.splits().stream().map(split -> split.toBuilder().setCatalog(
                org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("catalog")).build())
                .toList();
        assertThatThrownBy(() -> resolver.materializeForTasks(TENANT, Optional.of(scope), List.of(fixture.binding()),
                List.of(selected.subList(0, 128), selected.subList(128, 257))))
                .hasMessageContaining("exact fenced source window");
        assertThat(store.generatedReadWindowSizes).containsExactly(256, 1);

        store.alterGeneratedWindow = 0;
        var one = List.of(selected.get(0));
        resolver.materializeForTasks(TENANT, Optional.of(scope), List.of(fixture.binding()), List.of(one));
        var issued = store.lastGeneratedRead;
        var key = PublishedGenerationBindingResolver.publicationRead(fixture.binding().getArtifacts(0));
        var prepared = Map.of(key, new PublishedInput(issued.manifest(), issued.outputs(), issued.sourceObjects(),
                Optional.empty(), List.of(issued)));
        var changed = List.of(one.get(0).toBuilder().setCatalog(
                org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("different")).build());
        assertThatThrownBy(() -> PublishedGenerationBindingResolver.materializePrepared(List.of(fixture.binding()),
                changed, prepared, Optional.of(anchor))).hasMessageContaining("fenced query window");
    }

    @Test
    void generatedBuildRequiresEveryOriginalSourceButAnIssuedReadMayBindJustOne() {
        var fixture = frozenGeneratedVectorIndex(2);
        var manifest = fixture.store().findPublishedGeneration(TENANT, "index-1", "7", "snapshot-1").orElseThrow();
        var identity = manifest.dependencySet().nativeGeneratedVectorIdentity(
                manifest.sourceId(), manifest.sourceSnapshot()).orElseThrow();
        var roster = fixture.splits().stream().collect(java.util.stream.Collectors.toMap(
                DataSplit::getDataObjectId, split -> GenerationSplit.of(split.getDataObjectId(), split.toByteArray())));
        var held = generatedOverlay(identity, roster);
        var source = held.manifest();
        var full = new GenerationResolutionIntent(TENANT, source.artifactId(), source.artifactType(),
                source.generation(), source.sourceId(), source.sourceSnapshot(),
                GenerationSourceCoverage.COMPLETE_GENERATION, Optional.of(source.dependencySet()));
        var window = new GenerationResolutionIntent(TENANT, source.artifactId(), source.artifactType(),
                source.generation(), source.sourceId(), source.sourceSnapshot(),
                GenerationSourceCoverage.QUERY_SOURCE_SUBSET, Optional.of(source.dependencySet()));
        var first = fixture.splits().get(0);
        assertThat(held.template(full, fixture.splits()).binding())
                .isEqualTo(held.template(window, List.of(first)).binding());
        assertThatThrownBy(() -> held.template(full, List.of(first))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> held.template(full, List.of(first, first))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> held.template(full, List.of(first, split("foreign", "snapshot-1"))))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void foregroundAnnRequiresTheOriginalReaderAndRechecksModelBeforeDispatch() {
        var fixture = frozenGeneratedVectorIndex();
        var store = fixture.store();
        var manifest = store.findPublishedGeneration(TENANT, "index-1", "7", "snapshot-1").orElseThrow();
        var graph = store.findDispatchSpec(TENANT, manifest.jobId()).orElseThrow();
        var identity = manifest.dependencySet().nativeGeneratedVectorIdentity(
                manifest.sourceId(), manifest.sourceSnapshot()).orElseThrow();
        var original = fixture.splits().get(0);
        var roster = Map.of("object-a", GenerationSplit.of("object-a", original.toByteArray()));
        var selected = List.of(original.toBuilder().setCatalog(
                org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("catalog")).build());
        var indexed = Map.of("object-a", GenerationSplit.of("object-a", selected.get(0).toByteArray()));
        var window = new NativeIndexWindow(manifest, graph, indexed, store.outputs);
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                "query-1", "coordinator", "incarnation", 7, PUBLISHED_AT, PUBLISHED_AT.plusSeconds(20));
        var owner = new PublishedGenerationBindingResolver.LiveRead(anchor, "owner");
        var held = generatedOverlay(identity, roster);
        var resolver = PublishedGenerationBindingResolver.foreground((tenant, reader, target) -> {
            assertThat(reader).isEqualTo(owner);
            assertThat(target.manifestSha256()).isEqualTo(identity.publication().manifestSha256());
            return held;
        });
        resolver.installNativeIndexReader((tenant, reader, source, snapshot, artifact, generation) -> {
            assertThat(reader).isEqualTo(owner);
            return Optional.of(window);
        });
        var revoked = new java.util.concurrent.atomic.AtomicBoolean();
        resolver.installGeneratedAnnRead((principal, index, consumer, publisher, deployment) -> {
            assertThat(consumer).isSameAs(graph);
            assertThat(publisher).isSameAs(held.dispatch());
            assertThat(principal).isEqualTo("owner");
            if (revoked.get()) throw new SecurityException("model revoked");
        });
        assertThat(resolver.resolvePhysicalIndex(intent(), selected, Optional.of(owner))).isEmpty();
        assertThat(resolver.resolveGeneratedAnn(intent(), selected, owner, identity.source(), "other")).isEmpty();
        var resolved = resolver.resolveGeneratedAnn(intent(), selected, owner, identity.source(), "embedding")
                .orElseThrow();
        var bindings = List.of(fixture.binding().toBuilder().clearArtifacts().addArtifacts(resolved.binding()).build());
        var result = resolver.materializeForTasks(TENANT, Optional.of(owner), bindings, List.of(selected));
        assertThat(result.get(0).get(0).getArtifacts(0).getSplitObjectsCount()).isEqualTo(3);
        var foreign = selected.get(0).toBuilder().setCatalog(selected.get(0).getCatalog().toBuilder()
                .setCatalogName("replacement")).build();
        assertThatThrownBy(() -> resolver.resolveGeneratedAnn(intent(), List.of(foreign), owner, identity.source(),
                "embedding")).isInstanceOf(IllegalStateException.class);
        revoked.set(true);
        assertThatThrownBy(() -> resolver.materializeForTasks(TENANT, Optional.of(owner), bindings, List.of(selected)))
                .isInstanceOf(SecurityException.class).hasMessage("model revoked");
    }

    private static Overlay generatedOverlay(GenerationDependencySet.NativeGeneratedVectorIdentity identity,
            Map<String, GenerationSplit> splits) {
        var original = identity.publication();
        var table = new QualifiedTableName("catalog", "schema", "table");
        var declaration = new WriteDeclarationSnapshot(table, original.schemaSha256(),
                original.generatedColumnsSha256(), true);
        var model = new DeferredAuthorizationScope.ModelSnapshot("encoder", "instance", 1, "one",
                original.modelSignatureSha256());
        var permissions = List.of(
                new DeferredAuthorizationScope.TablePermission(table, Set.of("text"), Privilege.SELECT,
                        AuthorizedReadMode.RAW_READ, DeferredAuthorizationScope.PolicySnapshot.empty()),
                new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty()));
        var scope = new DeferredAuthorizationScope(permissions,
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of(model))));
        var deps = GenerationDependencySet.nativeSourceSnapshot(table.toString(), "snapshot-1", identity.source());
        var format = BuiltInCapabilityCatalog.generatedValuesArtifactFormat();
        var write = ArtifactWriteBinding.newBuilder().setArtifactId(original.artifactId())
                .setArtifactType("GENERATED_COLUMN_VALUES").setSourceId(table.toString())
                .setSourceSnapshot("snapshot-1").setGeneration(original.generation()).setStagingUri("file:///generated/")
                .setFormat(format).setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setExecutionKindValue(org.pangrova.protocol.v2.ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD_VALUE)
                .setEmptyPartitionPolicyValue(org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                        .ARTIFACT_EMPTY_PARTITION_POLICY_FORBID_VALUE)
                .addAllDependencies(deps.dependencies().stream().map(d -> org.pangrova.protocol.v2.ArtifactDependency
                        .newBuilder().setKind(d.kind()).setId(d.id()).setVersion(d.version()).build()).toList())
                .setDependencySetChecksum(PublishedGenerationBindingValidator.sha256(deps.sha256())).build();
        var manifest = new GenerationManifest(TENANT, "original", original.artifactId(), write.getArtifactType(),
                original.generation(), table.toString(), "snapshot-1", org.pangrova.generation.api.enums.GenerationExecutionKind.BUILD,
                deps, org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy.FORBID,
                format.getFormatId(), format.getMajorVersion(), format.getMinorVersion(),
                java.util.HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()), format.getWriterBuildId(),
                "metadata://artifact-generation/" + original.manifestSha256(), original.manifestSha256(),
                2 * splits.size(), 10L * splits.size(), 200L * splits.size(), PUBLISHED_AT);
        var sink = OperatorBinding.newBuilder().setPlanNodeId("producer")
                .setCapability(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef()).setOutputArtifact(write);
        var dispatch = GenerationDispatchSpecFactory.create(manifest.jobId(),
                org.pangrova.generation.submission.GenerationStageGraphFactory.forArtifactPages(new byte[]{1},
                        OperatorBindingSet.newBuilder().addBindings(sink).build().toByteArray(), List.of(), List.of()),
                TENANT, "principal", scope, new GenerationDispatchSpec.ResourceGrant(1, 1, 1, 1));
        return new Overlay(manifest, dispatch, splits, splits.keySet().stream().sorted()
                .flatMap(id -> java.util.stream.Stream.of(output(id, "GENERATED_VALUES", 0),
                        output(id, "ROW_LOCATORS", 1))).toList());
    }

    private record FrozenGeneratedVectorFixture(StoreStub store, OperatorBinding binding, List<DataSplit> splits) {}

    private static FrozenGeneratedVectorFixture frozenGeneratedVectorIndex() {
        return frozenGeneratedVectorIndex(1);
    }

    private static FrozenGeneratedVectorFixture frozenGeneratedVectorIndex(int count) {
        String source = "catalog.schema.table";
        var physical = new NativeSourceIdentity("exact-selected-source", "a".repeat(64));
        var generated = new GenerationDependencySet.GeneratedVectorPublication("generated-1", "b".repeat(64),
                "c".repeat(64), "embedding", "d".repeat(64), "e".repeat(64), "f".repeat(64), "0".repeat(64));
        var composite = GenerationDependencySet.nativeGeneratedVectorSourceSnapshot(source, "snapshot-1",
                new GenerationDependencySet.NativeGeneratedVectorIdentity(physical, generated));
        var splits = count == 1 ? List.of(split("object-a", "snapshot-1"))
                : java.util.stream.IntStream.range(0, count)
                        .mapToObj(i -> split("object-%04d".formatted(i), "snapshot-1")).toList();
        var indexOutputs = count == 1 ? versionedOutputs(SHA)
                : splits.stream().flatMap(split -> outputs(split.getDataObjectId()).stream())
                        .map(output -> versionedOutput(output, SHA)).toList();
        var ordinary = new StoreStub(indexOutputs, false,
                GenerationDependencySet.nativeSourceSnapshot(source, "snapshot-1", physical));
        var template = new PublishedGenerationBindingResolver(ordinary).resolveTemplate(intent(), splits)
                .orElseThrow().binding();
        // Simulate a complete durable template from before the qualification check was applied.
        var frozen = template.toBuilder().clearDependencies()
                .addAllDependencies(composite.dependencies().stream().map(value ->
                        org.pangrova.protocol.v2.ArtifactDependency.newBuilder().setKind(value.kind())
                                .setId(value.id()).setVersion(value.version()).build()).toList())
                .setDependencySetChecksum(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(java.util.HexFormat.of().parseHex(composite.sha256()))))
                .build();
        return new FrozenGeneratedVectorFixture(new StoreStub(indexOutputs, false, composite),
                OperatorBinding.newBuilder().setPlanNodeId("retrieval-1")
                        .setCapability(BuiltInCapabilityCatalog.diskAnnRetrievalPlanRef()).addArtifacts(frozen).build(),
                splits);
    }

    @Test
    void purePreparedMaterializationUsesOnlyExactReadEvidenceAndIgnoresOtherSourceLegs() {
        StoreStub store = new StoreStub(outputs("object-a"));
        DataSplit requested = split("object-a", "snapshot-1");
        var artifact = new PublishedGenerationBindingResolver(store).resolveTemplate(intent(), List.of(requested))
                .orElseThrow().binding();
        var binding = OperatorBinding.newBuilder().setPlanNodeId("retrieval-1")
                .setCapability(BuiltInCapabilityCatalog.diskAnnRetrievalPlanRef()).addArtifacts(artifact).build();
        var manifest = store.findPublishedGeneration(TENANT, "index-1", "7", "snapshot-1").orElseThrow();
        var evidence = new PublishedInput(manifest, versionedOutputs(SHA), Set.of("object-a"));
        DataSplit otherSource = DataSplit.newBuilder()
                .setSplitId("other-split").setConnectorId("test").setSourceId("catalog.schema.other")
                .setSourceSnapshot("other-snapshot").setDataObjectId("other-object")
                .setOpaqueLocation("s3://bucket/other").build();
        var result = PublishedGenerationBindingResolver.materializePrepared(List.of(binding),
                List.of(requested, otherSource),
                Map.of(PublishedGenerationBindingResolver.publicationRead(artifact), evidence));
        PublishedGenerationBindingChecksum.verify(result.get(0).getArtifacts(0));
        assertThat(result.get(0).getArtifacts(0).getSplitObjectsList())
                .extracting(object -> object.getSourceObjectId()).containsOnly("object-a");
        assertThat(store.requestedSources).isEmpty();
    }

    @Test
    void purePreparedMaterializationRejectsMissingEvidenceCoverageAndWrongSnapshot() {
        StoreStub store = new StoreStub(outputs("object-a"));
        DataSplit requested = split("object-a", "snapshot-1");
        var artifact = new PublishedGenerationBindingResolver(store).resolveTemplate(intent(), List.of(requested))
                .orElseThrow().binding();
        var binding = OperatorBinding.newBuilder().setPlanNodeId("retrieval-1").addArtifacts(artifact).build();
        var manifest = store.findPublishedGeneration(TENANT, "index-1", "7", "snapshot-1").orElseThrow();
        var key = PublishedGenerationBindingResolver.publicationRead(artifact);
        var splits = List.of(requested);
        assertThatThrownBy(() -> PublishedGenerationBindingResolver.materializePrepared(List.of(binding), splits, Map.of()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("differs");
        assertThatThrownBy(() -> PublishedGenerationBindingResolver.materializePrepared(List.of(binding), splits,
                Map.of(key, new PublishedInput(manifest, outputs("object-a"), Set.of("object-b")))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("coverage");
        assertThatThrownBy(() -> PublishedGenerationBindingResolver.materializePrepared(List.of(binding), splits,
                Map.of(key, new PublishedInput(manifest, outputs("object-a"), Set.of("object-a")))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("lacks its exact version");
        assertThatThrownBy(() -> PublishedGenerationBindingResolver.materializePrepared(List.of(binding),
                List.of(split("object-a", "snapshot-2")),
                Map.of(key, new PublishedInput(manifest, outputs("object-a"), Set.of("object-a")))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("source snapshot");
    }

    @Test
    void completeTemplateResolvesExactPublishedIdentityWithoutAnyTaskSplitWindow() {
        var identity = new NativeSourceIdentity("exact-selected-source", "a".repeat(64));
        var dependencies = GenerationDependencySet.nativeSourceSnapshot(
                "catalog.schema.table", "snapshot-1", identity);
        var store = new StoreStub(versionedOutputs(SHA), false, dependencies);
        store.originalStorage = indexStorage();
        var resolver = new PublishedGenerationBindingResolver(store);
        var request = new GenerationResolutionIntent(TENANT, "index-1", "VECTOR_INDEX", "7",
                "catalog.schema.table", "snapshot-1", GenerationSourceCoverage.COMPLETE_GENERATION,
                Optional.of(dependencies));

        var complete = resolver.resolveCompleteTemplate(request).orElseThrow();
        assertThat(complete.sourceObjectCount()).isEqualTo(1);
        assertThat(complete.template().binding().getArtifactId()).isEqualTo("index-1");
        assertThat(complete.template().binding().getArtifactType()).isEqualTo("VECTOR_INDEX");
        assertThat(complete.template().binding().getGeneration()).isEqualTo("7");
        assertThat(complete.template().binding().getSourceSnapshot()).isEqualTo("snapshot-1");
        assertThat(complete.template().binding().getOriginalIndexStorage()).isEqualTo(indexStorage());
        assertThat(store.rangeReads).isZero();

        assertThat(resolver.resolveCompleteTemplate(new GenerationResolutionIntent("other", "index-1",
                "VECTOR_INDEX", "7", "catalog.schema.table", "snapshot-1",
                GenerationSourceCoverage.COMPLETE_GENERATION, Optional.of(dependencies)))).isEmpty();
        assertThat(resolver.resolveCompleteTemplate(new GenerationResolutionIntent(TENANT, "index-2",
                "VECTOR_INDEX", "7", "catalog.schema.table", "snapshot-1",
                GenerationSourceCoverage.COMPLETE_GENERATION, Optional.of(dependencies)))).isEmpty();
        assertThat(resolver.resolveCompleteTemplate(new GenerationResolutionIntent(TENANT, "index-1",
                "VECTOR_INDEX", "7", "catalog.schema.table", "snapshot-1",
                GenerationSourceCoverage.COMPLETE_GENERATION, Optional.of(
                        GenerationDependencySet.nativeSourceSnapshot("catalog.schema.table", "snapshot-1",
                                new NativeSourceIdentity("other-source", "a".repeat(64))))))).isEmpty();
        assertThat(resolver.resolveCompleteTemplate(new GenerationResolutionIntent(TENANT, "index-1",
                "VECTOR_INDEX", "7", "catalog.schema.table", "snapshot-1",
                GenerationSourceCoverage.QUERY_SOURCE_SUBSET, Optional.of(dependencies)))).isEmpty();
        assertThat(PublishedGenerationBindingResolver.foreground((tenant, owner, read) -> {
            throw new AssertionError("Foreground overlay cannot prove a complete export publication");
        }).resolveCompleteTemplate(request)).isEmpty();
    }

    private static GenerationResolutionIntent intent() {
        return new GenerationResolutionIntent(TENANT, "index-1", "VECTOR_INDEX", "7",
                "catalog.schema.table", "snapshot-1", GenerationSourceCoverage.COMPLETE_GENERATION, Optional.empty());
    }

    private static GenerationResolutionIntent bm25Intent() {
        return new GenerationResolutionIntent(TENANT, "index-1", "TEXT_INDEX", "7",
                "catalog.schema.table", "snapshot-1", GenerationSourceCoverage.COMPLETE_GENERATION, Optional.empty());
    }

    private static DataSplit split(String objectId, String snapshot) {
        String location = "s3://bucket/" + objectId;
        return DataSplit.newBuilder()
                .setSplitId(org.pangrova.protocol.source.DataSplitProtoCodec.stableSplitId(
                        "test", "catalog.schema.table", snapshot, objectId, location, 0, 0))
                .setConnectorId("test")
                .setSourceId("catalog.schema.table")
                .setSourceSnapshot(snapshot)
                .setDataObjectId(objectId)
                .setOpaqueLocation(location)
                .build();
    }

    private static DataSplit splitWithScanDetail(String objectId, String snapshot) {
        DataSplit base = split(objectId, snapshot);
        var detail = org.pangrova.protocol.v2.FileSplitDetail.newBuilder()
                .setFileFormat(org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET)
                .setSplitConstraint(org.pangrova.protocol.v2.SplitConstraint.newBuilder()
                        .setPredicate(com.google.protobuf.ByteString.copyFromUtf8("query predicate")))
                .build();
        return org.pangrova.protocol.source.DataSplitProtoCodec.withFileDetail(base, detail);
    }

    private static List<GenerationOutput> outputs(String sourceObjectId) {
        return List.of(
                output(sourceObjectId, "DISKANN_GRAPH", 0),
                output(sourceObjectId, "RAW_VECTORS", 1),
                output(sourceObjectId, "ROW_LOCATORS", 2));
    }

    private static List<GenerationOutput> bm25Outputs(String sourceObjectId) {
        return List.of(
                new GenerationOutput(
                        "stats", "s3://artifacts/index-1/7/stats", "BM25_CORPUS_STATS",
                        "7", 0, GenerationOutputScope.GENERATION,
                        100, 10, SHA, ""),
                output(sourceObjectId, "BM25_POSTINGS", 0),
                output(sourceObjectId, "ROW_LOCATORS", 1));
    }

    private static GenerationOutput output(
            String sourceObjectId, String role, int ordinal) {
        return new GenerationOutput(
                sourceObjectId + "-" + role, "s3://artifacts/" + sourceObjectId
                        + "/" + role, role, sourceObjectId, ordinal,
                GenerationOutputScope.SOURCE_OBJECT, 100, 10, SHA, "");
    }

    private static final class StoreStub implements GenerationJobStore {
        private final List<GenerationOutput> outputs;
        private final boolean bm25;
        private final GenerationDependencySet dependencies;
        private int rangeReads;
        private final List<Integer> rangeReadWindowSizes = new java.util.ArrayList<>();
        private final List<Set<String>> rangeReadWindows = new java.util.ArrayList<>();
        private int rejectRangeWindow;
        private org.pangrova.execution.api.ownership.ExecutionAnchor generatedQuery;
        private GeneratedAnnRead lastGeneratedRead;
        private final List<Integer> generatedReadWindowSizes = new java.util.ArrayList<>();
        private int rejectGeneratedWindow;
        private int alterGeneratedWindow;

        @Override
        public GeneratedAnnRead retainGeneratedAnnRead(GenerationManifest index,
                org.pangrova.execution.api.ownership.ExecutionAnchor owner, String principal,
                Map<String, GeneratedAnnQuerySource> sources, GeneratedAnnModelCheck modelCheck) {
            generatedReadWindowSizes.add(sources.size());
            if (sources.isEmpty() || sources.size() > 256) {
                throw new IllegalArgumentException("Generated ANN read has no bounded exact source window");
            }
            if (!owner.equals(generatedQuery) || !"owner".equals(principal)) {
                throw new IllegalStateException("wrong test query scope");
            }
            if (generatedReadWindowSizes.size() == rejectGeneratedWindow) {
                throw new IllegalStateException("later current authority denied");
            }
            var selected = outputs.stream().filter(output -> output.scope() == GenerationOutputScope.GENERATION
                    || sources.containsKey(output.sourceObjectId())).toList();
            var actual = sources;
            if (generatedReadWindowSizes.size() == alterGeneratedWindow) {
                actual = new java.util.HashMap<>(sources);
                var key = actual.keySet().iterator().next();
                actual.put(key, new GeneratedAnnQuerySource(actual.get(key).splitId(), "f".repeat(64)));
            }
            lastGeneratedRead = new GeneratedAnnRead(index, owner, actual, selected);
            return lastGeneratedRead;
        }

        private int dispatchReads;
        private ArtifactStorageAuthority originalStorage = indexStorage();
        private org.pangrova.generation.api.enums.GenerationExecutionKind executionKind =
                org.pangrova.generation.api.enums.GenerationExecutionKind.BUILD;
        private Set<String> requestedSources = Set.of();

        private StoreStub(List<GenerationOutput> outputs) {
            this(outputs, false);
        }

        private StoreStub(List<GenerationOutput> outputs, boolean bm25) {
            this(outputs, bm25, GenerationDependencySet.sourceSnapshot("catalog.schema.table", "snapshot-1"));
        }

        private StoreStub(List<GenerationOutput> outputs, boolean bm25, GenerationDependencySet dependencies) {
            this.outputs = outputs.stream().map(output -> output.exactRevision().isPresent()
                    ? output : versionedOutput(output, SHA)).toList();
            this.bm25 = bm25;
            this.dependencies = dependencies;
        }

        @Override
        public Optional<GenerationManifest> findPublishedGeneration(
                String tenantId, String artifactId,
                String generation, String sourceSnapshot) {
            if (!tenantId.equals(TENANT) || !artifactId.equals("index-1")
                    || !generation.equals("7")
                    || !sourceSnapshot.equals("snapshot-1")) {
                return Optional.empty();
            }
            return Optional.of(new GenerationManifest(
                    TENANT, "job-1", "index-1",
                    bm25 ? "TEXT_INDEX" : "VECTOR_INDEX", "7",
                    "catalog.schema.table", "snapshot-1",
                    executionKind,
                    dependencies,
                    org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy.FORBID,
                    bm25 ? BuiltInCapabilityIdentifiers.BM25_ARTIFACT_FORMAT_ID
                            : BuiltInCapabilityIdentifiers.DISKANN_ARTIFACT_FORMAT_ID,
                    bm25 ? BuiltInCapabilityIdentifiers.BM25_ARTIFACT_FORMAT_MAJOR
                            : BuiltInCapabilityIdentifiers.DISKANN_ARTIFACT_FORMAT_MAJOR,
                    0,
                    java.util.HexFormat.of().formatHex(
                            (bm25 ? BuiltInCapabilityCatalog.bm25ArtifactFormat()
                                    : BuiltInCapabilityCatalog.diskAnnArtifactFormat())
                                    .getSchemaSha256().toByteArray()),
                    (bm25 ? BuiltInCapabilityCatalog.bm25ArtifactFormat()
                            : BuiltInCapabilityCatalog.diskAnnArtifactFormat()).getWriterBuildId(),
                    "metadata://artifact-generation/" + SHA, SHA,
                    Math.max(3, outputs.size()), 10, 300, PUBLISHED_AT));
        }

        @Override
        public Optional<GenerationDispatchSpec> findDispatchSpec(
                String tenantId, String jobId) {
            if (!TENANT.equals(tenantId)) {
                return Optional.empty();
            }
            dispatchReads++;
            var output = ArtifactWriteBinding.newBuilder()
                    .setArtifactId("index-1")
                    .setArtifactType(bm25 ? "TEXT_INDEX" : "VECTOR_INDEX")
                    .setGeneration("7")
                    .setSourceId("catalog.schema.table")
                    .setSourceSnapshot("snapshot-1")
                    .setStagingUri("s3://artifacts/index-1/7")
                    .setFormat(bm25 ? BuiltInCapabilityCatalog.bm25ArtifactFormat()
                            : BuiltInCapabilityCatalog.diskAnnArtifactFormat())
                    .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                    .setExecutionKind(org.pangrova.protocol.v2.ArtifactExecutionKind
                            .ARTIFACT_EXECUTION_KIND_BUILD)
                    .addAllDependencies(dependencies.dependencies().stream().map(dependency ->
                            org.pangrova.protocol.v2.ArtifactDependency.newBuilder().setKind(dependency.kind())
                                    .setId(dependency.id()).setVersion(dependency.version()).build()).toList())
                    .setDependencySetChecksum(org.pangrova.protocol.v2.Checksum.newBuilder()
                            .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm
                                    .ALGORITHM_SHA256)
                            .setDigest(com.google.protobuf.ByteString.copyFrom(
                                    java.util.HexFormat.of().parseHex(
                                            dependencies.sha256()))))
                    .setEmptyPartitionPolicy(org.pangrova.protocol.v2
                            .ArtifactEmptyPartitionPolicy
                            .ARTIFACT_EMPTY_PARTITION_POLICY_FORBID);
            if (originalStorage != null) output.setStorageAuthority(originalStorage);
            OperatorBinding binding = OperatorBinding.newBuilder()
                    .setPlanNodeId("build-1")
                    .setCapability(bm25
                            ? BuiltInCapabilityCatalog.bm25ArtifactBuildPlanRef()
                            : BuiltInCapabilityCatalog.diskAnnArtifactBuildPlanRef())
                    .setOutputArtifact(output)
                    .build();
            return Optional.of(GenerationDispatchSpecFactory.create(
                    jobId, org.pangrova.generation.submission.GenerationStageGraphFactory.forArtifactPages(
                            new byte[] {1}, OperatorBindingSet.newBuilder().addBindings(binding).build().toByteArray(), List.of(), java.util.List.of()),
                    TENANT, "principal",
                    org.pangrova.security.api.authorization.DeferredAuthorizationScope.raw(
                            new org.pangrova.connector.api.metadata.table.QualifiedTableName("catalog", "schema", "table"),
                            java.util.Set.of("embedding"),
                            new org.pangrova.connector.api.metadata.table.QualifiedTableName("catalog", "schema", "table")),
                    new GenerationDispatchSpec.ResourceGrant(1, 1, 1, 1)));
        }

        @Override
        public List<GenerationOutput> loadPublishedOutputs(
                String tenantId, String jobId, Set<String> sourceObjectIds) {
            requestedSources = Set.copyOf(sourceObjectIds);
            return outputs.stream().filter(output ->
                    output.scope() == GenerationOutputScope.GENERATION
                            || sourceObjectIds.contains(output.sourceObjectId())).toList();
        }

        @Override
        public List<GenerationOutput> loadDependencyOutputs(
                String tenantId, String jobId, List<String> dependencyPageIds) {
            throw unsupported();
        }

        @Override
        public boolean matchesPublishedSplits(
                String tenantId, String jobId,
                java.util.Map<String, String> sourceSplitSha256) {
            return sourceSplitSha256.keySet().equals(Set.of("object-a"));
        }

        @Override
        public java.util.Map<String, org.pangrova.generation.api.page.GenerationSplit>
                loadPublishedSourceSplits(String tenantId, String jobId,
                        java.util.Set<String> sourceObjectIds) {
            rangeReads++;
            rangeReadWindowSizes.add(sourceObjectIds.size());
            rangeReadWindows.add(Set.copyOf(sourceObjectIds));
            if (rangeReads == rejectRangeWindow) return Map.of();
            return outputs.stream()
                    .filter(output -> output.scope() == GenerationOutputScope.SOURCE_OBJECT)
                    .map(GenerationOutput::sourceObjectId).distinct().filter(sourceObjectIds::contains)
                    .collect(java.util.stream.Collectors.toUnmodifiableMap(id -> id,
                            id -> org.pangrova.generation.api.page.GenerationSplit.of(
                                    id, split(id, "snapshot-1").toByteArray())));
        }

        @Override public void createJob(GenerationJob job, GenerationDispatchSpec spec,
                List<GenerationPage> pages) { throw unsupported(); }
        @Override public List<RunnableJob> listRunnableJobs(
                int limit, long availableMemoryBytes, Instant now) { throw unsupported(); }
        @Override public boolean deferUnqualifiedRunnableJob(
                GenerationJob observed, Instant available, String reason, Instant now) { throw unsupported(); }
        @Override public List<GenerationJobKey> listReadyForPublication(
                int limit, Instant now) { throw unsupported(); }
        @Override public void recordDispatch(GenerationLease lease, String workerId, String host, int port,
                byte[] attempt) {
            throw new AssertionError("Unexpected dispatch in publication reader");
        }
        @Override public Optional<GenerationLease> claimNextPage(
                String tenantId, String jobId, org.pangrova.execution.api.ownership.ExecutionAnchor owner,
                long epoch, Duration duration, Instant now) { throw unsupported(); }
        @Override public Optional<Instant> renewPage(GenerationLease lease, Duration duration,
                Instant now) { throw unsupported(); }
        @Override public boolean completePage(
                org.pangrova.generation.api.page.GenerationPageCompletion completion) {
            throw unsupported();
        }
        @Override public boolean retryPage(GenerationLease lease, Instant available,
                String reason, Instant now) { throw unsupported(); }
        @Override public boolean failPage(GenerationLease lease, String reason,
                Instant now) { throw unsupported(); }
        @Override public Optional<GenerationJob> findJob(
                String tenantId, String jobId) { throw unsupported(); }
        @Override public Optional<GenerationJobKey> findExecutionJob(String executionId) { throw unsupported(); }
        @Override public List<GenerationOutput> loadCompleteOutputs(
                String tenantId, String jobId) { throw unsupported(); }
        @Override public Optional<GenerationJob> claimReadyForPublication(
                String tenantId, String jobId,
                org.pangrova.execution.api.ownership.ExecutionAnchor owner, long epoch, Duration duration, Instant now) { throw unsupported(); }
        @Override public boolean deferPublication(
                GenerationJob claim, String owner, long epoch,
                Instant available, String reason, Instant now) { throw unsupported(); }
        @Override public boolean markPublished(
                String tenantId, String jobId, String owner, long epoch,
                long token, Instant now) { throw unsupported(); }
        @Override public boolean cancelPublicationClaim(
                GenerationJob claim, String owner, long epoch, String reason, Instant now) { throw unsupported(); }
        @Override public int cancelArtifactBuilds(
                String tenantId, String artifactId, Instant now) { throw unsupported(); }
        @Override public boolean cancelJob(
                String tenantId, String jobId, String reason, Instant now) { throw unsupported(); }
        @Override public GenerationDispatchSpec loadAuthorizedDispatchSpec(
                String tenantId, String jobId) { throw unsupported(); }
        @Override public void retainSnapshotPinForExecution(
                String tenantId, String jobId, String pinOwner, String executionId, String sourceSnapshot) {
            throw unsupported();
        }
        @Override public org.pangrova.persistence.generation.api.job.SnapshotPinIntent reserveSnapshotPin(
                org.pangrova.persistence.generation.api.job.SnapshotPinReservation reservation) { throw unsupported(); }
        @Override public boolean markSnapshotPinPinned(String tenantId, String pinOwner, Instant now) {
            throw unsupported();
        }
        @Override public boolean beginSnapshotPinRelease(String tenantId, String pinOwner, Instant now) {
            throw unsupported();
        }
        @Override public Optional<org.pangrova.persistence.generation.api.job.SnapshotPinIntent>
                claimSnapshotPinCleanup(String tenantId, String pinOwner, Instant orphanCutoff,
                                        Instant droppedCutoff, Instant now) { throw unsupported(); }
        @Override public boolean markSnapshotPinReleased(String tenantId, String pinOwner, Instant now) {
            throw unsupported();
        }
        @Override public Optional<org.pangrova.persistence.generation.api.job.SnapshotPinIntent> findSnapshotPin(
                String tenantId, String pinOwner) { throw unsupported(); }
        @Override public Optional<org.pangrova.persistence.generation.api.job.SnapshotPinIntent> findSnapshotPinForJob(
                String tenantId, String jobId) { throw unsupported(); }
        @Override public void createSnapshotPinnedJob(GenerationJob job, GenerationDispatchSpec spec,
                List<GenerationPage> pages, String pinOwner) { throw unsupported(); }
        @Override public List<org.pangrova.persistence.generation.api.job.SnapshotPinIntent>
                listSnapshotPinCleanupCandidates(int limit, Instant orphanCutoff, Instant droppedCutoff) {
            throw unsupported();
        }
        @Override public List<org.pangrova.persistence.generation.api.job.SnapshotPinIntent>
                listUnboundSnapshotPinsForRecovery(int limit, Instant retryCutoff) { throw unsupported(); }
        @Override public Optional<org.pangrova.persistence.generation.api.job.SnapshotPinIntent>
                claimSnapshotPinRecovery(String tenantId, String pinOwner, Instant retryCutoff, Instant now) {
            throw unsupported();
        }
        private static UnsupportedOperationException unsupported() {
            return new UnsupportedOperationException("not used by test");
        }
    }
}
