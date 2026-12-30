package org.pangrova.server.coordinator.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.feature.FeatureCatalogStore.FeatureViewId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.FeatureViewVersion;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.TaskReport;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;

/** A non-Dataset Feature View never acquires the ordered-chunk or version-custody grant. */
final class MetaFeatureExportContract extends MetaDatasetExportFixture {
    static void run(Path directory) throws Exception {
        var fixture = new MetaFeatureExportContract();
        try {
            fixture.start(directory);
            fixture.verifySingleton();
        } finally {
            fixture.close();
        }
    }

    private void verifySingleton() throws Exception {
        var view = new FeatureViewId("tenant-a", "lake", "ml", "features");
        var table = "lake.raw.source";
        var scope = protectedScope("label", "features");
        var scan =
                io.substrait.proto.ReadRel.newBuilder()
                        .setBaseSchema(trainingSchema())
                        .setNamedTable(
                                io.substrait.proto.ReadRel.NamedTable.newBuilder()
                                        .addAllNames(List.of("lake", "raw", "source")));
        byte[] plan =
                io.substrait.proto.Plan.newBuilder()
                        .addRelations(
                                io.substrait.proto.PlanRel.newBuilder()
                                        .setRoot(
                                                io.substrait.proto.RelRoot.newBuilder()
                                                        .setInput(
                                                                io.substrait.proto.Rel.newBuilder()
                                                                        .setRead(scan))
                                                        .addNames("label")))
                        .build()
                        .toByteArray();
        String spec =
                "{\"entity_keys\":[\"label\"],\"event_time\":\"label\",\"source_table\":\"lake.raw.source\",\"source_query\":\"SELECT"
                    + " label FROM"
                    + " lake.raw.source\",\"transform_version\":\"v1\",\"schema\":{\"label\":\"BIGINT\"},\"freshness_target_ms\":60000,\"lineage\":[\"lake.raw.source\"]}";
        var definition =
                new FeatureViewVersion(
                        view,
                        1,
                        "owner",
                        List.of("label"),
                        "label",
                        table,
                        "SELECT label FROM lake.raw.source",
                        plan,
                        Sha256Digests.sha256Hex(plan),
                        "v1",
                        "{\"label\":\"BIGINT\"}",
                        60_000,
                        "[\"lake.raw.source\"]",
                        spec,
                        Sha256Digests.sha256Hex(spec.getBytes(StandardCharsets.UTF_8)),
                        now);
        var features =
                new MetaFeatureCatalog(meta::runtime, new MetaTrainingDatasets(meta::runtime));
        features.createFeatureView(definition);
        assertThat(features.findFeatureView(view, 1).orElseThrow().sourcePlan()).isEqualTo(plan);
        var format =
                org.pangrova.protocol.capability.BuiltInCapabilityCatalog.tabularExportFormat();
        var job =
                new GenerationJob(
                        view.tenantId(),
                        "legacy-feature-job",
                        "feature-view/legacy",
                        GenerationOutputTypeIds.TABULAR_EXPORT,
                        "feature-generation",
                        table,
                        originalSnapshot(),
                        GenerationExecutionKind.EXPORT,
                        GenerationDependencySet.sourceSnapshot(table, originalSnapshot()),
                        GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS,
                        "s3://warehouse/feature-generation",
                        "pangrova.tabular-export.arrow-stream",
                        1,
                        0,
                        java.util.HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()),
                        "native-build",
                        "",
                        "legacy-feature-job",
                        1,
                        0,
                        GenerationJobState.QUEUED,
                        0,
                        now,
                        now,
                        now);
        var target =
                ArtifactWriteBinding.newBuilder()
                        .setArtifactId(job.artifactId())
                        .setArtifactType(job.artifactType())
                        .setGeneration(job.stagingGeneration())
                        .setSourceId(table)
                        .setSourceSnapshot(job.sourceSnapshot())
                        .setStagingUri(job.stagingUri())
                        .setFormat(format.toBuilder().setWriterBuildId(job.writerBuildId()))
                        .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT)
                        .setEmptyPartitionPolicy(
                                ArtifactEmptyPartitionPolicy
                                        .ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS);
        var bindings =
                OperatorBindingSet.newBuilder()
                        .addBindings(OperatorBinding.newBuilder().setOutputArtifact(target))
                        .build();
        var stage =
                GenerationStageGraph.StagePlan.of(
                        0,
                        1,
                        GenerationPageKind.RELATIONAL_PARTITION,
                        plan,
                        GenerationStageTemplate.of(bindings.toByteArray(), List.of(), List.of()),
                        List.of(table),
                        List.of(),
                        true);
        var dispatch =
                GenerationDispatchSpecFactory.create(
                        job.jobId(),
                        new GenerationStageGraph(
                                GenerationStageGraph.FORMAT_VERSION,
                                GenerationGraphPurpose.RELATIONAL_EXPORT,
                                List.of(stage),
                                List.of(),
                                List.of()),
                        view.tenantId(),
                        "owner",
                        scope,
                        new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
        var request =
                new CatalogExportRequest(
                        view.tenantId(),
                        CatalogExportKind.FEATURE_VIEW,
                        view.catalogName(),
                        view.schemaName(),
                        view.viewName(),
                        1,
                        job.stagingGeneration(),
                        job.artifactId(),
                        job.jobId(),
                        job.dependencySet().sha256(),
                        "owner",
                        now);
        var page =
                new GenerationPage(
                        job.jobId(),
                        "terminal-0",
                        0,
                        0,
                        0,
                        GenerationPageKind.RELATIONAL_PARTITION,
                        List.of(),
                        List.of(),
                        3);
        features.createCatalogExportJob(request, job, dispatch, List.of(page));
        var jobs = new MetaGenerationJobs(meta::runtime);
        var anchors = meta.anchors();
        var anchor =
                anchors.tryAcquire(
                                new GenerationJobKey(job.tenantId(), job.jobId()).executionId(),
                                MetaFileFixture.OWNER,
                                MetaFileFixture.INCARNATION,
                                Duration.ofMinutes(1))
                        .orElseThrow();
        try {
            var lease =
                    jobs.claimNextPage(
                                    job.tenantId(),
                                    job.jobId(),
                                    anchor,
                                    meta.epoch(),
                                    Duration.ofSeconds(30),
                                    Instant.now())
                            .orElseThrow();
            var owner = GenerationExecutionOwner.from(anchor);
            var first =
                    new GenerationOutput(
                            "one",
                            job.stagingUri() + "/one",
                            "TABULAR_DATA",
                            page.pageId(),
                            0,
                            GenerationOutputScope.WORK_UNIT,
                            7,
                            3,
                            SHA,
                            "");
            var second =
                    new GenerationOutput(
                            "two",
                            job.stagingUri() + "/two",
                            "TABULAR_DATA",
                            page.pageId(),
                            1,
                            GenerationOutputScope.WORK_UNIT,
                            9,
                            4,
                            SHA,
                            "");
            var raw = report(job, lease, owner, List.of(first));
            jobs.recordDispatch(
                    lease,
                    WORKER,
                    WORKER + ".worker.example",
                    8090,
                    TaskReport.parseFrom(raw).getAttempt().toByteArray());
            var multi = List.of(first, second);
            assertThatThrownBy(
                            () ->
                                    jobs.completePage(
                                            completion(
                                                    lease,
                                                    report(job, lease, owner, multi),
                                                    multi)))
                    .hasMessageContaining("role contract");
            var foreign =
                    new GenerationOutput(first.objectId(), first.opaqueUri(), first.objectRole(), first.sourceObjectId(),
                            first.ordinal(), first.scope(), first.sizeBytes(), first.rowCount(), first.checksumSha256(),
                            first.encryptionKeyRef(), "foreign-version").withExactRevision(
                            new org.pangrova.common.file.ExactObjectRevision(
                                    org.pangrova.common.enums.StorageType.S3,
                                    SHA,
                                    "feature-generation/one",
                                    "foreign-version",
                                    7));
            assertThatThrownBy(() -> jobs.completePage(completion(lease, raw, List.of(foreign))))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(
                            () ->
                                    jobs.completePage(
                                            completion(
                                                    lease,
                                                    report(job, lease, owner, List.of(foreign)),
                                                    List.of(foreign))))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(jobs.published(job.tenantId(), job.jobId())).isEmpty();
            assertThat(jobs.completePage(completion(lease, raw, List.of(first)))).isTrue();
            var accepted =
                    new MetaGenerationJobs(meta::runtime)
                            .published(job.tenantId(), job.jobId())
                            .orElseThrow();
            assertThat(accepted.reports())
                    .singleElement()
                    .satisfies(r -> assertThat(r.reportBytes()).isEqualTo(raw));
            assertThat(accepted.manifest().rowCount()).isEqualTo(3);
            assertThat(
                            TabularExportManifestCodec.verifyAndOrder(
                                    accepted.manifest(), accepted.outputs()))
                    .containsExactly(first);
        } finally {
            assertThat(anchors.release(anchor)).isTrue();
        }
    }
}
