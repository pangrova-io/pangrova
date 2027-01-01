package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.coordinator.indexing.ddl.GeneratedAnnIndexInputResolver;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate.PublicationRead;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.generation.codec.format.GeneratedAnnReportEvidence;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.generation.publication.enums.GenerationSourceCoverage;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metastore.client.GenerationClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PublishedInput;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBinding;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Qualify the publisher, exact source and selected physical page under the original ANN lease. */
record MetaGeneratedAnnDispatch(CatalogRegistry catalogs, Supplier<MetaSourceObjects> objects,
        Supplier<Optional<GeneratedAnnIndexInputResolver.MeasurementAuthority>> measurements) {
    Map<PublicationRead, PublishedInput> prepare(CoordinatorMetaRuntime runtime, GenerationClient.Work work,
            MetaGenerationJobs.Original index, GenerationLease lease, Instant end, MetaCallDeadline wf) {
        var job = index.job();
        if (job.executionKind() != GenerationExecutionKind.BUILD
                || !GenerationOutputTypeIds.VECTOR_INDEX.equals(job.artifactType())
                || !lease.tenantId().equals(job.tenantId()) || !lease.jobId().equals(job.jobId())
                || lease.stageId() != 0 || lease.splits().isEmpty()) throw denied();
        var identity = job.dependencySet().nativeGeneratedVectorIdentity(job.sourceId(), job.sourceSnapshot())
                .orElseThrow(MetaGeneratedAnnDispatch::denied);
        var expected = identity.publication();
        var graph = index.dispatch().stageGraph();
        var stage = graph.requireStage(lease.stageId());
        var pointer = new PublicationRead(expected.artifactId(), expected.generation(), job.sourceId(),
                job.sourceSnapshot(), expected.manifestSha256());
        if (!stage.template().publicationReads().equals(java.util.List.of(pointer))) throw denied();

        var jobs = runtime.generationJobs();
        var anchor = lease.executionAnchor();
        var owner = MetaQueryOwner.from(runtime).requireOwner(anchor, anchor.executionId(), end);
        int rank = MetaGenerationJobs.position(work, lease.pageId());
        long fence = lease.fencingToken();
        try {
            var held = jobs.heldIndexInput(work, owner, rank, fence, end, wf);
            var publication = held.publication();
            var producer = MetaGenerationJobs.restore(publication.original());
            var definition = producer.dispatch().authorizationScope().definitionSnapshot()
                    .orElseThrow(MetaGeneratedAnnDispatch::denied);
            var models = graph.modelSnapshots();
            if (models.size() != 1 || !definition.models().contains(models.get(0))
                    || !producer.dispatch().stageGraph().modelSnapshots().contains(models.get(0))
                    || !models.get(0).signature().equals(expected.modelSignatureSha256())
                    || !definition.declaration().schemaSha256().equals(expected.schemaSha256())
                    || !definition.declaration().generatedColumnsSha256().equals(expected.generatedColumnsSha256())
                    || !job.tenantId().equals(producer.job().tenantId())
                    || !job.sourceId().equals(producer.job().sourceId())
                    || !job.sourceSnapshot().equals(producer.job().sourceSnapshot())
                    || !producer.job().dependencySet().nativeSourceIdentity(job.sourceId(), job.sourceSnapshot())
                            .filter(identity.source()::equals).isPresent()) throw denied();

            var splits = new ArrayList<DataSplit>();
            for (var split : lease.splits()) splits.add(DataSplit.parseFrom(split.canonicalSplitBytes()));
            var deployment = splits.get(0).getCatalog();
            var table = definition.declaration().table();
            if (!table.toString().equals(job.sourceId()) || !table.catalog().equals(deployment.getCatalogName())
                    || splits.stream().anyMatch(s -> !s.hasCatalog() || !s.getCatalog().equals(deployment))) throw denied();
            var current = org.pangrova.coordinator.metadata.RetainedCatalogDeployment.open(
                    catalogs, table.catalog(), job.tenantId());
            var issued = CatalogExecutionBindingFactory.from(current.descriptor());
            if (!issued.equals(deployment)) throw denied();
            var deploymentSha256 = Sha256Digests.sha256Hex(issued.toByteArray());
            var read = MetaGeneratedBuilds.validatePhysical(catalogs, producer, index.dispatch().principal(),
                    held.table(), publication.owner(), Optional.of(deployment.getCatalogIncarnationId()),
                    deployment.getCatalogRevision(), Optional.empty());
            var metadata = read.declaration().requireExactDeclaration();
            var definitions = GeneratedColumnMetadataCodec.decode(metadata.properties());
            if (!definition.declaration().equals(WriteDeclarationSnapshot.capture(
                    table, metadata, definitions.toByteArray(), true))) throw denied();
            var bytes = objects.get().read(publication.manifest(), publication.manifestSha256(),
                    1024 * 1024, wf, wf::requireLive);
            publication.verifyLeaf(bytes, held.table(), Long.parseLong(job.sourceSnapshot()), expected.targetColumn(),
                    expected.generatedColumnsSha256(), Optional.of(definitions));
            var actual = MetaGenerationReceipts.indexInput(jobs, work, owner, rank, fence, publication, end, wf).selected();
            var frozen = new HashMap<String, GenerationSplit>();
            for (var page : producer.pages()) {
                for (var split : page.splits()) if (frozen.put(split.dataObjectId(), split) != null) throw denied();
            }
            // A page is entitled to a subset only after the immutable build covers the complete publisher.
            var remaining = new java.util.HashSet<>(frozen.keySet());
            for (var page : index.pages()) {
                if (page.stageId() != lease.stageId() || page.splits().size() != 1) throw denied();
                for (var planned : page.splits()) {
                    if (!remaining.remove(planned.dataObjectId())) throw denied();
                }
            }
            if (!remaining.isEmpty()) throw denied();
            for (var split : splits) {
                var source = frozen.get(split.getDataObjectId());
                if (source == null) throw denied();
                GeneratedAnnReportEvidence.requireQuerySplit(split.toByteArray(), source.canonicalSplitBytes(),
                        deploymentSha256, Sha256Digests.sha256Hex(split.getCatalog().toByteArray()),
                        org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(split));
            }
            var overlay = new PublishedGenerationBindingResolver.Overlay(
                    actual.manifest(), producer.dispatch(), frozen, actual.outputs());
            var template = overlay.template(new PublishedGenerationBindingResolver.GenerationResolutionIntent(
                    job.tenantId(), pointer.artifactId(), GenerationOutputTypeIds.GENERATED_COLUMN_VALUES,
                    pointer.generation(), job.sourceId(), job.sourceSnapshot(), GenerationSourceCoverage.QUERY_SOURCE_SUBSET,
                    Optional.of(GenerationDependencySet.nativeSourceSnapshot(job.sourceId(), job.sourceSnapshot(),
                            identity.source()))), splits).binding();
            var bindings = GenerationStageTemplateCodec.read(stage, models).operatorBindings();
            var writers = bindings.stream().filter(OperatorBinding::hasOutputArtifact).toList();
            var inputs = bindings.stream().flatMap(b -> b.getArtifactsList().stream()).toList();
            if (writers.size() != 1 || !inputs.equals(java.util.List.of(template))
                    || !pointer.equals(PublishedGenerationBindingResolver.publicationRead(template))) throw denied();
            var remote = GeneratedAnnIndexInputResolver.requireOriginalRemoteInput(producer.dispatch(), index.dispatch(),
                    job.sourceId(), job.sourceSnapshot(), expected);
            var measured = measurements.get().orElseThrow(MetaGeneratedAnnDispatch::denied).require(
                    new GeneratedAnnIndexInputResolver.Measurement(job.tenantId(), table.catalog(),
                            deploymentSha256, job.sourceId(), job.sourceSnapshot(),
                            expected.targetColumn(), pointer.artifactId(), pointer.generation(), pointer.manifestSha256(),
                            models.get(0), remote), writers.get(0).getCapability());
            if (!Sha256Digests.equalSha256(measured, expected.modelArtifactSha256())) throw denied();
            var ids = splits.stream().map(DataSplit::getDataObjectId).collect(Collectors.toUnmodifiableSet());
            var outputs = actual.outputs().stream().filter(o -> o.scope() == GenerationOutputScope.SOURCE_OBJECT
                    && ids.contains(o.sourceObjectId())).toList();
            current.verifyCurrent();
            if (!held.equals(jobs.heldIndexInput(work, owner, rank, fence, end, wf))) throw denied();
            return Map.of(pointer, new PublishedInput(actual.manifest(), outputs, ids, Optional.of(producer.dispatch())));
        } catch (IOException unreadable) {
            throw new UncheckedIOException("Generated ANN original input unavailable", unreadable);
        }
    }

    private static SecurityException denied() {
        return new SecurityException("Generated ANN does not own this publication, model or leased source");
    }
}
