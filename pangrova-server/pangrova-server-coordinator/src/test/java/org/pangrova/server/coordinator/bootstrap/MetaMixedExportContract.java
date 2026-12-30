package org.pangrova.server.coordinator.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SetRel;

import org.pangrova.ai.control.enums.CatalogExportKind;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.CatalogExportRequest;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.generation.api.enums.GenerationExchangeDistribution;
import org.pangrova.generation.api.enums.GenerationGraphPurpose;
import org.pangrova.generation.api.enums.GenerationPageKind;
import org.pangrova.generation.api.graph.GenerationStageGraph;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.page.GenerationPage;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.testfixtures.iceberg.DatasetIcebergSnapshot;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Retains two real SDK sources. This test checks graph/page ownership, not Native exchange
 * execution.
 */
final class MetaMixedExportContract extends MetaDatasetExportFixture {
    @Override
    boolean includeSecondTable() {
        return true;
    }

    static void run(Path directory) throws Exception {
        var fixture = new MetaMixedExportContract();
        try {
            fixture.start(directory);
            fixture.mixed();
        } finally {
            fixture.close();
        }
    }

    private static Source source(String id, DatasetIcebergSnapshot sdk) {
        return new Source(
                id,
                sdk.snapshot(),
                "ICEBERG",
                sdk.uuid(),
                sdk.location(),
                Sha256Digests.sha256Hex(trainingSchema().toByteArray()));
    }

    private static Rel scan(String name) {
        return Rel.newBuilder()
                .setRead(
                        ReadRel.newBuilder()
                                .setBaseSchema(trainingSchema())
                                .setNamedTable(
                                        ReadRel.NamedTable.newBuilder()
                                                .addAllNames(List.of(name.split("\\.")))))
                .build();
    }

    private static byte[] plan(Rel rel) {
        return Plan.newBuilder()
                .addRelations(
                        PlanRel.newBuilder()
                                .setRoot(RelRoot.newBuilder().setInput(rel).addNames("label")))
                .build()
                .toByteArray();
    }

    private static GenerationSplit split(
            Source src, DatasetIcebergSnapshot.ExactData file, String snapshot) {
        return GenerationSplit.of(
                file.uri(),
                DataSplit.newBuilder()
                        .setSourceId(src.id())
                        .setSourceSnapshot(snapshot)
                        .setConnectorId("iceberg")
                        .setDataObjectId(file.uri())
                        .setSplitId(file.uri())
                        .setOpaqueLocation(file.uri())
                        .setLength(file.length())
                        .setFileDetail(FileSplitDetail.newBuilder())
                        .build()
                        .toByteArray());
    }

    private void mixed() {
        var left = source("lake.raw.source", sourceTable());
        var right = source("lake.raw.tags", tagsTable());
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "dataset"), 1);
        var schema = trainingSchema().toByteArray();
        var definition =
                new Definition(
                        key,
                        left,
                        List.of("label"),
                        Base64.getEncoder().encodeToString(schema),
                        Sha256Digests.sha256Hex(schema),
                        now.plusSeconds(180),
                        mediaDefinition(key, left).pinOwner(),
                        TrainingDatasetReadStrategy.MATERIALIZED,
                        meta.lakeFingerprint());
        var selected = Map.of(left.id(), left.snapshot(), right.id(), right.snapshot());
        var json =
                CanonicalJsonMapper.writeValueAsStringUnchecked(
                        Map.of(
                                "source_snapshots",
                                selected,
                                "source_query",
                                "SELECT label FROM lake.raw.source UNION ALL SELECT label FROM"
                                    + " lake.raw.tags",
                                "schema",
                                Map.of("label", "BIGINT"),
                                "lineage",
                                List.of(left.id(), right.id()),
                                "retention_until_epoch_ms",
                                definition.retentionUntil().toEpochMilli(),
                                "read_strategy",
                                "MATERIALIZED"));
        var base = catalogVersion(key.id(), key.version());
        var plan =
                plan(
                        Rel.newBuilder()
                                .setSet(
                                        SetRel.newBuilder()
                                                .setOp(SetRel.SetOp.SET_OP_UNION_ALL)
                                                .addInputs(scan(left.id()))
                                                .addInputs(scan(right.id())))
                                .build());
        var logical =
                new TrainingDatasetVersion(
                        key.id(),
                        1,
                        "owner",
                        selected,
                        Map.of(),
                        null,
                        plan,
                        Sha256Digests.sha256Hex(plan),
                        base.splitKind(),
                        base.splitSeed(),
                        base.splitSpecJson(),
                        base.schemaJson(),
                        "[\"lake.raw.source\",\"lake.raw.tags\"]",
                        json,
                        Sha256Digests.sha256Hex(
                                json.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                        now);
        var first =
                new DatasetSourceHold(
                        left,
                        meta.lakeFingerprint(),
                        sourceTable().data().sha256(),
                        definition.pinOwner());
        var second =
                new DatasetSourceHold(
                        right,
                        meta.lakeFingerprint(),
                        tagsTable().data().sha256(),
                        secondary(definition, right).owner());
        var original = protectedScope("label", "dataset");
        var permissions = new ArrayList<>(original.permissions());
        var firstRead =
                permissions.stream()
                        .filter(i -> i.table().toString().equals(left.id()))
                        .findFirst()
                        .orElseThrow();
        permissions.add(
                new DeferredAuthorizationScope.TablePermission(
                        new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                                "lake", "raw", "tags"),
                        firstRead.columns(),
                        firstRead.privilege(),
                        firstRead.readMode(),
                        firstRead.observedPolicy()));
        var intent =
                new Intent("owner", new DeferredAuthorizationScope(permissions, Optional.empty()));
        var lifecycle = store();
        lifecycle.createWithSources(logical, definition, List.of(first, second), false, now);
        lifecycle.reservePublication(key, intent, now);
        lifecycle.confirmSourceHold(
                key, intent, first, actual -> assertThat(actual).isEqualTo(first), now);
        var job = job(key.id(), now, 2, selected);
        var frozen = binding(job, true);
        var bindings =
                OperatorBindingSet.newBuilder()
                        .addBindings(
                                OperatorBinding.newBuilder()
                                        .setOutputArtifact(frozen)
                                        .setResources(
                                                OperatorResourceRequirement.newBuilder()
                                                        .setObjectStoreWriteBytes(4096)))
                        .build();
        var input =
                GenerationStageGraph.StagePlan.of(
                        0,
                        1,
                        GenerationPageKind.RELATIONAL_COMPUTE,
                        plan(scan(left.id())),
                        GenerationStageTemplate.of(new byte[0], List.of(), List.of()),
                        List.of(left.id()),
                        List.of(),
                        false);
        var sink =
                GenerationStageGraph.StagePlan.of(
                        1,
                        1,
                        GenerationPageKind.RELATIONAL_PARTITION,
                        plan(scan(right.id())),
                        GenerationStageTemplate.of(bindings.toByteArray(), List.of(), List.of()),
                        List.of(right.id()),
                        List.of(),
                        true);
        var edge =
                new GenerationStageGraph.Exchange(
                        "gather",
                        0,
                        1,
                        GenerationExchangeDistribution.SINGLETON,
                        List.of(),
                        1,
                        "BATCH_SERDE_ARROW_BATCH",
                        true);
        var graph =
                new GenerationStageGraph(
                        GenerationStageGraph.FORMAT_VERSION,
                        GenerationGraphPurpose.RELATIONAL_EXPORT,
                        List.of(input, sink),
                        List.of(edge),
                        List.of());
        java.util.function.Function<GenerationStageGraph, GenerationDispatchSpec> dispatch =
                g ->
                        GenerationDispatchSpecFactory.create(
                                job.jobId(),
                                g,
                                key.id().tenantId(),
                                "owner",
                                intent.authorizationScope(),
                                new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000));
        var spec = dispatch.apply(graph);
        var producer =
                new GenerationPage(
                        job.jobId(),
                        "compute",
                        0,
                        0,
                        0,
                        input.pageKind(),
                        List.of(split(left, sourceTable().data(), left.snapshot())),
                        List.of(),
                        3);
        var terminal =
                new GenerationPage(
                        job.jobId(),
                        "mixed",
                        1,
                        0,
                        1,
                        sink.pageKind(),
                        List.of(split(right, tagsTable().data(), right.snapshot())),
                        List.of(),
                        3);
        var request =
                new CatalogExportRequest(
                        key.id().tenantId(),
                        CatalogExportKind.TRAINING_DATASET,
                        "lake",
                        "ml",
                        "dataset",
                        1,
                        job.stagingGeneration(),
                        job.artifactId(),
                        job.jobId(),
                        job.dependencySet().sha256(),
                        "owner",
                        now);
        var storage =
                Base64.getEncoder().encodeToString(frozen.getStorageAuthority().toByteArray());
        assertThatThrownBy(
                        () ->
                                lifecycle.bindExport(
                                        key,
                                        request,
                                        job,
                                        spec,
                                        List.of(producer, terminal),
                                        storage,
                                        now))
                .hasMessageContaining("every enrolled source pin");
        lifecycle.confirmSourceHold(
                key, intent, second, actual -> assertThat(actual).isEqualTo(second), now);
        var misrouted =
                new GenerationPage(
                        job.jobId(),
                        "mixed",
                        1,
                        0,
                        1,
                        sink.pageKind(),
                        producer.splits(),
                        List.of(),
                        3);
        assertThatThrownBy(
                        () ->
                                lifecycle.bindExport(
                                        key,
                                        request,
                                        job,
                                        spec,
                                        List.of(producer, misrouted),
                                        storage,
                                        now))
                .hasMessageContaining("split identity");
        var stale =
                new GenerationPage(
                        job.jobId(),
                        "mixed",
                        1,
                        0,
                        1,
                        sink.pageKind(),
                        List.of(
                                split(
                                        right,
                                        tagsTable().data(),
                                        Long.toString(Long.parseLong(right.snapshot()) - 1))),
                        List.of(),
                        3);
        assertThatThrownBy(
                        () ->
                                lifecycle.bindExport(
                                        key,
                                        request,
                                        job,
                                        spec,
                                        List.of(producer, stale),
                                        storage,
                                        now))
                .hasMessageContaining("split identity");
        var missing =
                GenerationStageGraph.StagePlan.of(
                        1,
                        1,
                        sink.pageKind(),
                        sink.planBytes(),
                        sink.template(),
                        List.of(),
                        List.of(),
                        true);
        var partial =
                new GenerationStageGraph(
                        graph.formatVersion(),
                        graph.purpose(),
                        List.of(input, missing),
                        List.of(edge),
                        List.of());
        assertThatThrownBy(
                        () ->
                                lifecycle.bindExport(
                                        key,
                                        request,
                                        job,
                                        dispatch.apply(partial),
                                        List.of(producer, terminal),
                                        storage,
                                        now))
                .hasMessageContaining("source vector");
        assertThat(new MetaGenerationJobs(meta::runtime).original(job.tenantId(), job.jobId()))
                .isEmpty();
        lifecycle.bindExport(key, request, job, spec, List.of(producer, terminal), storage, now);
        var persisted =
                new MetaGenerationJobs(meta::runtime)
                        .original(job.tenantId(), job.jobId())
                        .orElseThrow();
        assertThat(persisted.dispatch().stageGraph()).isEqualTo(graph);
        var stored =
                persisted.pages().stream()
                        .filter(p -> p.pageId().equals(terminal.pageId()))
                        .findFirst()
                        .orElseThrow();
        assertThat(stored.splits()).containsExactlyElementsOf(terminal.splits());
        var decoded =
                org.pangrova.generation.codec.execution.GenerationSourceAllocation.of(job)
                        .decode(stored.splits(), sink.sourceKeys(), true);
        assertThat(decoded)
                .singleElement()
                .satisfies(
                        s -> {
                            assertThat(s.getSourceId()).isEqualTo(right.id());
                            assertThat(s.getSourceSnapshot()).isEqualTo(right.snapshot());
                            assertThat(s.getOpaqueLocation()).isEqualTo(tagsTable().data().uri());
                        });
    }
}
