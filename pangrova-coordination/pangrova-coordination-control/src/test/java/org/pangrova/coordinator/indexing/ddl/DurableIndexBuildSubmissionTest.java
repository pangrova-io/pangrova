package org.pangrova.coordinator.indexing.ddl;

import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.junit.jupiter.api.Test;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.planner.generation.VectorGenerationPlanBuilder;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DurableIndexBuildSubmissionTest {

    @Test
    void canonicalMetricSurvivesDurableDispatchAndEmptySnapshotPolicy() throws Exception {
        for (String algorithm : List.of("HNSW", "IVF_PQ", "DISK_ANN")) {
            for (String metric : algorithm.equals("DISK_ANN")
                    ? List.of("L2") : List.of("L2", "COSINE", "INNER_PRODUCT")) {
                for (boolean empty : List.of(true, false)) {
                    Instant now = Instant.parse("2026-01-01T00:00:00Z");
                    var properties = IndexBuildProperties.canonicalize(IndexType.VECTOR,
                            Map.of("algorithm", algorithm, "metric", metric));
                    var descriptor = new IndexDescriptor("index-1", "idx", "catalog", "schema",
                            "items", List.of("embedding"), IndexType.VECTOR, properties,
                            IndexState.BUILDING, null, 7, "snapshot-7", "snapshot-7", now, now, "tenant");
                    var capability = BuiltInCapabilityCatalog.vectorArtifactBuildPlanRef(algorithm);
                    var plan = VectorGenerationPlanBuilder.build(
                            List.of("catalog", "schema", "items"), "embedding", capability,
                            BuiltInCapabilityCatalog.vectorArtifactFormat(algorithm));
                    var splits = empty ? List.<GenerationSplit>of()
                            : List.of(GenerationSplit.of("source-1", DataSplit.newBuilder()
                                    .setSplitId("split-1").setConnectorId("file")
                                    .setSourceId("catalog.schema.items")
                                    .setFileDetail(org.pangrova.protocol.v2.FileSplitDetail.newBuilder()
                                            .setFileFormat(org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_PARQUET))
                                    .setDataObjectId("source-1").setSourceSnapshot("snapshot-7")
                                    .setOpaqueLocation("s3://data/items/source-1.parquet")
                                    .build().toByteArray()));
                    var pages = DurableIndexBuildService.buildPages(
                            "job-1", splits, GenerationOutputTypeIds.VECTOR_INDEX, 5);
                    var definition = new DurableIndexBuildSubmission.Definition(
                                    "tenant", "user", "job-1", descriptor,
                                    new QualifiedTableName("catalog", "schema", "items"), new NativeSourceIdentity("selected-source-fixture", "a".repeat(64)), plan,
                                    GenerationOutputTypeIds.VECTOR_INDEX,
                                    DurableIndexBuildService.vectorProperties(capability, properties, 4, metric),
                                    pages, "7", "s3://artifacts/staging/job-1", "job-1:snapshot-7",
                                    new GenerationDispatchSpec.ResourceGrant(
                                            64L * 1024 * 1024, 1, 64L * 1024 * 1024, 60_000), now);
                    var admitted = new DurableIndexBuildSubmission.VersionedOutput(
                            storageAuthority(definition.stagingUri()), 1024, 2048);
                    var submission = DurableIndexBuildSubmission.create(definition, admitted);
                    assertThat(submission.job().emptyPartitionPolicy()).isEqualTo(empty
                            ? GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS
                            : GenerationEmptyPartitionPolicy.FORBID);
                    assertThat(submission.job().state()).isEqualTo(empty
                            ? GenerationJobState.READY_TO_PUBLISH : GenerationJobState.QUEUED);
                    var output = OperatorBindingSet.parseFrom(submission.dispatch().stageGraph().requireStage(0).bindingSetBytes())
                            .getBindings(0).getOutputArtifact();
                    assertThat(output.getStorageAuthority()).isEqualTo(admitted.authority());
                    if ("HNSW".equals(algorithm) && "L2".equals(metric) && !empty) {
                        requireFrozenIndexOutput(definition, submission, admitted.authority());
                    }
                    assertThat(submission.job().dependencySet()
                            .nativeSourceIdentity("catalog.schema.items", "snapshot-7"))
                            .contains(new NativeSourceIdentity("selected-source-fixture", "a".repeat(64)));
                    assertThat(output.getDependenciesList()).extracting(dep -> dep.getKind())
                            .containsExactly("SOURCE_OWNER", "SOURCE_SELECTION", "SOURCE_SNAPSHOT");
                    assertThat(output.getDependencies(0).getVersion()).isEqualTo("a".repeat(64));
                    assertThat(output.getDependencies(1).getVersion()).isEqualTo("selected-source-fixture");
                    assertThat(output.getFormat().getMajorVersion()).isEqualTo(2);
                    assertThat(output.getPropertiesList()).filteredOn(value -> value.getName().equals("metric"))
                            .singleElement().satisfies(value -> {
                                assertThat(value.getValue().getType().getCanonicalSql()).isEqualTo("VARCHAR");
                                assertThat(value.getValue().getStringValue()).isEqualTo(metric);
                            });
                    assertThat(output.getEmptyPartitionPolicy()).isEqualTo(empty
                            ? org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                                    .ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS
                            : org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                                    .ARTIFACT_EMPTY_PARTITION_POLICY_FORBID);
                }
            }
        }
    }

    private static org.pangrova.protocol.v2.ArtifactStorageAuthority storageAuthority(String stagingUri) {
        var checksum = org.pangrova.protocol.v2.Checksum.newBuilder()
                .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(com.google.protobuf.ByteString.copyFrom(new byte[32]));
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName("catalog").setCatalogIncarnationId("instance-a").setCatalogRevision(7)
                .setConnectorProvider("iceberg").setConfigurationFingerprint(checksum);
        return org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder().setCatalog(catalog)
                .setRootUri(stagingUri).setRequireS3Version(true)
                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(new byte[32])).build();
    }

    private static void requireFrozenIndexOutput(DurableIndexBuildSubmission.Definition definition,
            DurableIndexBuildSubmission draft, org.pangrova.protocol.v2.ArtifactStorageAuthority authority)
            throws Exception {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> DurableIndexBuildSubmission.create(definition, null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("Original versioned Native index output");
        for (var stage : draft.dispatch().stageGraph().stages()) {
            var binding = OperatorBindingSet.parseFrom(stage.bindingSetBytes()).getBindings(0);
            var output = binding.getOutputArtifact();
            assertThat(output.getStorageAuthority()).isEqualTo(authority);
            assertThat(output.getWorkUnitId()).isEmpty();
            assertThat(output.getPublicationFencingToken()).isZero();
            assertThat(binding.getResources().getObjectStoreReadBytes()).isEqualTo(1024);
            assertThat(binding.getResources().getObjectStoreWriteBytes()).isEqualTo(2048);
            org.pangrova.generation.execution.validation.GenerationDispatchProtocolValidator
                    .validateTemplateIdentity(draft.job(), output);
        }
        DurableIndexBuildSubmission.requireStoredOutput(draft.dispatch(),
                new DurableIndexBuildSubmission.VersionedOutput(authority, 1024, 2048));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> DurableIndexBuildSubmission.requireStoredOutput(
                draft.dispatch(), new DurableIndexBuildSubmission.VersionedOutput(authority, 1024, 4096)))
                .isInstanceOf(IllegalStateException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> DurableIndexBuildSubmission.requireStoredOutput(
                draft.dispatch(), new DurableIndexBuildSubmission.VersionedOutput(
                        authority.toBuilder().setRootUri(definition.stagingUri() + "/other").build(), 1024, 2048)))
                .isInstanceOf(IllegalStateException.class);
        System.out.println("PASS replay requires exactly the original frozen scope and limits");
        requireFencedVersionedPage(definition, draft, authority);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> DurableIndexBuildSubmission.create(definition,
                new DurableIndexBuildSubmission.VersionedOutput(
                        authority.toBuilder().setRootUri(definition.stagingUri() + "/other").build(), 1024, 2048)))
                .isInstanceOf(IllegalArgumentException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                new DurableIndexBuildSubmission.VersionedOutput(authority, 0, 2048))
                .isInstanceOf(IllegalArgumentException.class);
        System.out.println("PASS frozen deployed authority/budgets on the original durable graph, bad root and zero budget rejected");
    }

    private static void requireFencedVersionedPage(DurableIndexBuildSubmission.Definition definition,
            DurableIndexBuildSubmission draft, org.pangrova.protocol.v2.ArtifactStorageAuthority storage) {
        var page = definition.pages().get(0);
        var time = definition.now();
        var expires = time.plusSeconds(30);
        var job = draft.job();
        String executionId = new org.pangrova.generation.api.identity.GenerationJobKey(
                job.tenantId(), job.jobId()).executionId();
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(
                executionId, "coord-a", "incarnation-1", 99, time, expires);
        var lease = new org.pangrova.generation.api.page.GenerationLease(job.tenantId(), job.jobId(),
                page.pageId(), page.stageId(), page.partitionId(), page.pageOrdinal(), page.kind(), page.splits(),
                page.dependencyPageIds(), 0, 7, "coord-a", 1, expires, anchor);
        var authority = new org.pangrova.generation.api.execution.CurrentGenerationAuthority() {
            @Override public GenerationDispatchSpec dispatchSpec() { return draft.dispatch(); }
            @Override public org.pangrova.execution.api.ownership.ExecutionAnchor executionAnchor() { return anchor; }
            @Override public java.util.Set<String> currentDirectRoles() { return java.util.Set.of(); }
        };
        var prepared = new org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore
                .PreparedPartition(authority, job, lease, Map.of(), List.of(), List.of());
        var frozen = new org.pangrova.generation.execution.binding.GenerationPartitionBinder.ValidatedStageInputs(
                draft.dispatch().stageGraph().requireStage(page.stageId()), List.of());
        var bound = org.pangrova.generation.execution.binding.GenerationPartitionBinder
                .bind(prepared, frozen, time).operatorBindings().get(0);
        var target = bound.getOutputArtifact();
        assertThat(target.getStorageAuthority()).isEqualTo(storage);
        assertThat(target.getPublicationFencingToken()).isEqualTo(7);
        assertThat(target.getWorkUnitId()).isEqualTo(page.pageId());
        assertThat(bound.getResources().getObjectStoreReadBytes()).isEqualTo(1024);
        assertThat(bound.getResources().getObjectStoreWriteBytes()).isEqualTo(2048);
        assertThat(org.pangrova.protocol.storage.NativeIndexOutputStorageContract.requireOriginalBinding(
                job.tenantId(), target, job.tenantId(), target)).isEqualTo(org.pangrova.common.enums.StorageType.S3);
        System.out.println("PASS production Java partition binder adds the original attempt fence and retains scope/budgets");
    }
}
