package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.graph.template.GenerationStageTemplate.PublicationRead;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.generation.execution.validation.GenerationDispatchProtocolValidator;
import org.pangrova.generation.publication.enums.GenerationSourceCoverage;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metastore.client.GeneratedDatasetReader;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PublishedInput;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Reopen only the generated inputs owned by this Dataset export and this leased source window. */
final class MetaDatasetExportDispatch {
    private final CatalogRegistry catalogs;
    private final Supplier<MetaSourceObjects> objects;

    MetaDatasetExportDispatch(CatalogRegistry catalogs, Supplier<MetaSourceObjects> objects) {
        this.catalogs = Objects.requireNonNull(catalogs);
        this.objects = Objects.requireNonNull(objects);
    }

    Map<PublicationRead, PublishedInput> prepare(
            CoordinatorMetaRuntime runtime,
            MetaGenerationJobs.Original export,
            GenerationLease lease,
            Instant end,
            MetaCallDeadline wf) {
        var job = export.job();
        var stage = export.dispatch().stageGraph().requireStage(lease.stageId());
        if (job.executionKind() != GenerationExecutionKind.EXPORT
                || !GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType())
                || !job.artifactId().startsWith("training-dataset/")
                || !stage.publicationOutput()
                || !job.tenantId().equals(lease.tenantId())
                || !job.jobId().equals(lease.jobId())) throw denied();
        var datasets = runtime.sourcePublicationAuthority().trainingDatasets();
        var version =
                datasets.findJob(job.tenantId(), job.jobId(), end, wf)
                        .orElseThrow(MetaDatasetExportDispatch::denied);
        var ledger = DatasetLedger.decode(version.row());
        if (version.retired()
                || !version.row().expires().isAfter(Instant.now())
                || !version.row().principal().equals(export.dispatch().principal())
                || ledger.phase != DatasetLedger.Phase.EXPORTING
                || ledger.export == null
                || !ledger.export.jobId().equals(job.jobId())
                || !ledger.export.artifactId().equals(job.artifactId())
                || !ledger.export.generation().equals(job.stagingGeneration())
                || !ledger.pages.contains(lease.pageId())) throw denied();
        Runnable current =
                () -> {
                    if (!version.row().expires().isAfter(Instant.now())
                            || !datasets.findJob(job.tenantId(), job.jobId(), end, wf)
                                    .filter(version::equals)
                                    .isPresent()) throw denied();
                };
        var actor = runtime.sourceActor(end);
        var jobs = runtime.generationJobs();
        var splits =
                GenerationDispatchProtocolValidator.parseSplits(
                        job, lease.splits(), stage.sourceKeys());
        Map<PublicationRead, PublishedInput> result = new HashMap<>();
        try {
            Map<PublicationRead, ArtifactBinding> templates = new HashMap<>();
            for (var operator :
                    OperatorBindingSet.parseFrom(stage.bindingSetBytes()).getBindingsList()) {
                for (var artifact : operator.getArtifactsList()) {
                    if (!GenerationOutputTypeIds.GENERATED_COLUMN_VALUES.equals(
                            artifact.getArtifactType())) throw denied();
                    var pointer = PublishedGenerationBindingResolver.publicationRead(artifact);
                    var prior = templates.putIfAbsent(pointer, artifact);
                    if (prior != null && !prior.equals(artifact)) throw denied();
                }
            }
            if (templates.isEmpty()
                    || !templates.keySet().equals(Set.copyOf(stage.template().publicationReads())))
                throw denied();
            for (var member : version.row().holds()) {
                if (member.iceberg().isEmpty()) continue;
                var ice = member.iceberg().orElseThrow();
                for (var column : ice.targets()) {
                    var selector =
                            new GeneratedDatasetReader.Request(actor, version, member, column);
                    var held = jobs.heldDataset(selector, end, wf);
                    var sealed = held.publication();
                    var producer = MetaGenerationJobs.restore(sealed.original());
                    var source = member.source();
                    var snapshot = Long.toString(ice.snapshot());
                    if (!producer.job().sourceId().equals(source)
                            || !producer.job().sourceSnapshot().equals(snapshot)) throw denied();
                    var read =
                            MetaGeneratedBuilds.validatePhysical(
                                    catalogs,
                                    producer,
                                    version.row().principal(),
                                    ice.table(),
                                    sealed.owner(),
                                    Optional.of(ice.incarnation()),
                                    ice.catalogRevision(),
                                    Optional.of(ice.owner()));
                    var definitions =
                            GeneratedColumnMetadataCodec.decode(
                                    read.declaration().requireExactDeclaration().properties());
                    if (!Sha256Digests.matchesSha256(
                                    definitions.toByteArray(), hex(ice.declaration()))
                            || !Sha256Digests.matchesSha256(
                                    read.sourceIdentity()
                                            .getBytes(java.nio.charset.StandardCharsets.UTF_8),
                                    hex(ice.read()))) throw denied();
                    var bytes =
                            Objects.requireNonNull(
                                            objects.get(),
                                            "Missing immutable generated source route")
                                    .read(
                                            sealed.manifest(),
                                            sealed.manifestSha256(),
                                            1024 * 1024,
                                            wf,
                                            current);
                    held.verifyManifest(bytes, definitions);
                    var original = MetaGenerationReceipts.dataset(jobs, held, end, wf).selected();
                    var byObject = new HashMap<String, GenerationSplit>();
                    for (var page : producer.pages())
                        for (var s : page.splits())
                            if (byObject.put(s.dataObjectId(), s) != null) throw denied();
                    var window =
                            splits.stream()
                                    .filter(
                                            s ->
                                                    source.equals(s.getSourceId())
                                                            && snapshot.equals(
                                                                    s.getSourceSnapshot()))
                                    .toList();
                    if (window.isEmpty()
                            || window.stream()
                                    .anyMatch(
                                            s ->
                                                    !s.hasCatalog()
                                                            || !Sha256Digests.matchesSha256(
                                                                    s.getCatalog().toByteArray(),
                                                                    hex(ice.catalog()))))
                        throw denied();
                    var ids =
                            window.stream()
                                    .map(s -> s.getDataObjectId())
                                    .collect(Collectors.toUnmodifiableSet());
                    var manifest = original.manifest();
                    var dependencies =
                            GenerationDependencySet.nativeSourceSnapshot(
                                    source,
                                    snapshot,
                                    new GenerationDependencySet.NativeSourceIdentity(
                                            read.sourceIdentity(),
                                            read.physicalOwner().orElseThrow().identity()));
                    var overlay =
                            new PublishedGenerationBindingResolver.Overlay(
                                    manifest, producer.dispatch(), byObject, original.outputs());
                    var frozen =
                            overlay.template(
                                            new PublishedGenerationBindingResolver
                                                    .GenerationResolutionIntent(
                                                    job.tenantId(),
                                                    manifest.artifactId(),
                                                    manifest.artifactType(),
                                                    manifest.generation(),
                                                    source,
                                                    snapshot,
                                                    GenerationSourceCoverage.COMPLETE_GENERATION,
                                                    Optional.of(dependencies)),
                                            window)
                                    .binding();
                    var key = PublishedGenerationBindingResolver.publicationRead(frozen);
                    if (!frozen.equals(templates.get(key)) || result.containsKey(key))
                        throw denied();
                    var outputs =
                            original.outputs().stream()
                                    .filter(
                                            o ->
                                                    o.scope() == GenerationOutputScope.GENERATION
                                                            || o.scope()
                                                                            == GenerationOutputScope
                                                                                    .SOURCE_OBJECT
                                                                    && ids.contains(
                                                                            o.sourceObjectId()))
                                    .toList();
                    // Check the same ACL, Dataset version and retained publication again after
                    // provider I/O.
                    if (!jobs.heldDataset(selector, end, wf).equals(held)) throw denied();
                    result.put(
                            key,
                            new PublishedInput(
                                    manifest, outputs, ids, Optional.of(producer.dispatch())));
                }
            }
            if (!result.keySet().equals(templates.keySet())) throw denied();
            current.run();
            return Map.copyOf(result);
        } catch (IOException unreadable) {
            throw new UncheckedIOException(
                    "The original Dataset export inputs could not be read", unreadable);
        }
    }

    private static String hex(com.google.protobuf.ByteString bytes) {
        return HexFormat.of().formatHex(bytes.toByteArray());
    }

    private static IllegalStateException denied() {
        return new IllegalStateException(
                "Dataset export lacks its original leased generated publication");
    }
}
