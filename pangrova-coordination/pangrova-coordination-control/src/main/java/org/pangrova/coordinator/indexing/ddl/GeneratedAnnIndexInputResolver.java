package org.pangrova.coordinator.indexing.ddl;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver;
import org.pangrova.generation.api.dependency.GenerationDependencySet.GeneratedVectorPublication;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeGeneratedVectorIdentity;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver.ResolvedRead;
import java.util.Optional;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;

import java.util.List;
import java.util.Objects;

/** Resolves the original exact generated publication before using the existing ANN constructor. */
public final class GeneratedAnnIndexInputResolver {
    private final GeneratedValueGenerationBindingResolver publications;
    private final GenerationJobStore jobs;
    private final MeasurementAuthority measurements;

    /** The only admissible model evidence is an independently verified deployment measurement. */
    @FunctionalInterface
    public interface MeasurementAuthority {
        String require(Measurement measurement, CapabilityRef annBuildCapability);
    }

    /** Fully resolved source and producer coordinates; none are caller-supplied DDL options. */
    public record Measurement(String tenant, String catalog, String catalogDeploymentSha256, String source,
            String snapshot, String target, String artifact, String generation, String manifestSha256,
            ModelSnapshot model, Optional<ArtifactBinding> remoteInput) {
        public Measurement {
            Objects.requireNonNull(remoteInput);
            remoteInput.ifPresent(binding -> {
                if (!binding.hasOriginalGeneratedValuesStorage() || !artifact.equals(binding.getArtifactId())
                        || !generation.equals(binding.getGeneration()) || !source.equals(binding.getSourceId())
                        || !snapshot.equals(binding.getSourceSnapshot())
                        || !Sha256Digests.equalSha256(manifestSha256, binding.getReadEpoch())) {
                    throw new IllegalArgumentException(
                            "Generated ANN measurement differs from its original remote input");
                }
            });
        }
    }

    public GeneratedAnnIndexInputResolver(GeneratedValueGenerationBindingResolver publications,
            GenerationJobStore jobs, MeasurementAuthority measurements) {
        this.publications = Objects.requireNonNull(publications);
        this.jobs = Objects.requireNonNull(jobs);
        this.measurements = Objects.requireNonNull(measurements);
    }

    /** Exact generated data and publisher selected by the accepted CREATE INDEX operation. */
    public record Held(ResolvedRead publication, GenerationManifest manifest, GenerationDispatchSpec dispatch,
            CatalogExecutionBinding catalog, MeasurementAuthority measurements) {
        public Held {
            Objects.requireNonNull(publication);
            Objects.requireNonNull(measurements);
            Objects.requireNonNull(catalog);
            if (!manifest.jobId().equals(dispatch.jobId()) || !manifest.tenantId().equals(dispatch.tenantId())
                    || !publication.definitionSnapshot().equals(dispatch.authorizationScope().definitionSnapshot())) {
                throw new IllegalArgumentException("Generated ANN publisher changed");
            }
        }
    }

    DurableIndexBuildSubmission.GeneratedIndexInput prepare(String tenant, QualifiedTableName table,
            String snapshot, String target, ConnectorReadSelection selected, NativeSourceIdentity physical,
            String catalogDeployment, List<GenerationSplit> frozenSplits, CapabilityRef annBuild) {
        var source = table.toString();
        var splits = frozenSplits.stream().map(GeneratedAnnIndexInputResolver::decode).toList();
        var publication = publications.prepareDurableTemplate(tenant, source, target, snapshot, splits, selected)
                .orElseThrow(() -> new IllegalStateException("Generated ANN has no original complete publication"));
        publications.requireDurableOutput(tenant, publication, splits);
        var template = publication.artifact();
        var manifest = jobs.findPublishedGeneration(tenant, template.getArtifactId(), template.getGeneration(),
                snapshot).orElseThrow(() ->
                        new IllegalStateException("Generated ANN original publication disappeared"));
        var publisher = jobs.loadAuthorizedDispatchSpec(tenant, manifest.jobId());
        return qualify(tenant, table, snapshot, target, selected, physical, catalogDeployment, annBuild,
                publication, manifest, publisher, measurements);
    }

    static DurableIndexBuildSubmission.GeneratedIndexInput qualify(String tenant, QualifiedTableName table,
            String snapshot, String target, ConnectorReadSelection selected, NativeSourceIdentity physical,
            String catalogDeployment, CapabilityRef annBuild, ResolvedRead publication, GenerationManifest manifest,
            GenerationDispatchSpec publisher, MeasurementAuthority measurements) {
        var source = table.toString();
        var template = publication.artifact();
        var declared = GeneratedColumnMetadataCodec.decode(
                selected.declaration().requireExactDeclaration().properties()).getDefinitionsList().stream()
                .filter(definition -> target.equals(definition.getTargetColumn())
                        && definition.getExecutionMode() == ExecutionMode.EXECUTION_MODE_ASYNC
                        && CapabilityIdentities.matches(definition.getCapability(),
                                BuiltInCapabilityCatalog.aiEmbeddingPlanRef())).toList();
        if (declared.size() != 1) {
            throw new IllegalStateException("Generated ANN requires the exact original ASYNC embedding column");
        }
        var definition = declared.get(0);
        if (!Sha256Digests.equalSha256(template.getReadEpoch(), manifest.manifestSha256())
                || manifest.dependencySet().nativeSourceIdentity(source, snapshot).filter(physical::equals)
                        .isEmpty()) {
            throw new IllegalStateException("Generated ANN original publication changed physical owner");
        }
        var graph = publisher.stageGraph();
        var models = graph.modelSnapshots().stream()
                .filter(model -> model.logicalName().equals(definition.getLogicalModelName())).toList();
        var bindings = GenerationStageTemplateCodec.read(graph.requireStage(0), graph.modelSnapshots())
                .operatorBindings().stream().filter(org.pangrova.protocol.v2.OperatorBinding::hasModel).toList();
        if (models.size() != 1 || bindings.size() != 1
                || !bindings.get(0).getModel().getModel().getId().equals(definition.getLogicalModelName())
                || !bindings.get(0).getModel().getOutputType().equals(definition.getOutputType())) {
            throw new IllegalStateException("Generated ANN publisher lacks its exact original embedding invocation");
        }
        var model = models.get(0);
        var identity = new Measurement(tenant, table.catalog(), catalogDeployment, source, snapshot, target,
                manifest.artifactId(), manifest.generation(), manifest.manifestSha256(), model,
                Optional.of(template).filter(ArtifactBinding::hasOriginalGeneratedValuesStorage));
        var measured = measurements.require(identity, annBuild);
        var declaration = publication.definitionSnapshot().orElseThrow().declaration();
        var input = new GeneratedVectorPublication(manifest.artifactId(), manifest.generation(),
                manifest.manifestSha256(), target, declaration.schemaSha256(), declaration.generatedColumnsSha256(),
                measured, model.signature());
        return new DurableIndexBuildSubmission.GeneratedIndexInput(new NativeGeneratedVectorIdentity(physical, input),
                publication.bind("generated-ann-source").toBuilder()
                        .setCapability(BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef()).build(),
                model);
    }

    void recheck(org.pangrova.generation.api.job.GenerationJob job, NativeGeneratedVectorIdentity identity) {
        var expected = identity.publication();
        var manifest = jobs.findPublishedGeneration(job.tenantId(), expected.artifactId(), expected.generation(),
                job.sourceSnapshot()).filter(value -> Sha256Digests.equalSha256(
                        value.manifestSha256(), expected.manifestSha256())).orElseThrow(() ->
                                new IllegalStateException("Generated ANN source publication is no longer exact"));
        var original = jobs.loadAuthorizedDispatchSpec(job.tenantId(), manifest.jobId());
        var pin = jobs.loadAuthorizedGeneratedValueSnapshotPin(job.tenantId(), manifest.jobId()).orElseThrow(() ->
                new IllegalStateException("Generated ANN source lost its original physical hold"));
        var consumer = jobs.loadAuthorizedDispatchSpec(job.tenantId(), job.jobId());
        var catalog = original.authorizationScope().definitionSnapshot().orElseThrow().declaration().table().catalog();
        var models = consumer.stageGraph().modelSnapshots();
        var bindings = GenerationStageTemplateCodec.read(consumer.stageGraph().requireStage(0), models)
                .operatorBindings().stream().filter(org.pangrova.protocol.v2.OperatorBinding::hasOutputArtifact)
                .toList();
        if (models.size() != 1 || bindings.size() != 1
                || !original.stageGraph().modelSnapshots().contains(models.get(0))
                || !identity.source().equals(pin.reservation().source().proof())) {
            throw new IllegalStateException("Generated ANN no longer has its original pinned model and source");
        }
        var measured = measurements.require(new Measurement(job.tenantId(), catalog,
                pin.reservation().source().catalogDeploymentSha256(), job.sourceId(), job.sourceSnapshot(),
                expected.targetColumn(), expected.artifactId(), expected.generation(), expected.manifestSha256(),
                models.get(0), requireOriginalRemoteInput(original, consumer, job.sourceId(), job.sourceSnapshot(),
                        expected)), bindings.get(0).getCapability());
        if (!Sha256Digests.equalSha256(expected.modelArtifactSha256(), measured)) {
            throw new IllegalStateException("Generated ANN loaded model measurement changed");
        }
    }

    /** Same original generated writer/overlay pointer on build recovery and already-published query admission. */
    public static Optional<ArtifactBinding> requireOriginalRemoteInput(GenerationDispatchSpec original,
            GenerationDispatchSpec consumer, String source, String snapshot, GeneratedVectorPublication expected) {
        var producer = original.stageGraph();
        var build = consumer.stageGraph();
        return requireOriginalRemoteInput(GenerationStageTemplateCodec.read(producer.requireStage(0),
                producer.modelSnapshots()).operatorBindings(), GenerationStageTemplateCodec.read(build.requireStage(0),
                        build.modelSnapshots()).operatorBindings(), source, snapshot, expected);
    }

    static Optional<ArtifactBinding> requireOriginalRemoteInput(List<OperatorBinding> producer,
            List<OperatorBinding> consumer, String source, String snapshot, GeneratedVectorPublication expected) {
        var writers = producer.stream().filter(OperatorBinding::hasOutputArtifact)
                .map(OperatorBinding::getOutputArtifact).toList();
        var reads = consumer.stream().filter(binding -> binding.getArtifactsList().stream().anyMatch(artifact ->
                "GENERATED_COLUMN_VALUES".equals(artifact.getArtifactType()))).toList();
        if (writers.size() != 1 || reads.size() != 1 || reads.get(0).getArtifactsCount() != 1
                || !reads.get(0).getCapability().equals(
                        BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef())) {
            throw new IllegalStateException("Generated ANN lost its exact original writer and background overlay");
        }
        var writer = writers.get(0);
        var input = reads.get(0).getArtifacts(0);
        if (!"GENERATED_COLUMN_VALUES".equals(writer.getArtifactType())
                || !expected.artifactId().equals(writer.getArtifactId())
                || !writer.getFormat().equals(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                || !writer.getRowLocator().equals(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                || !writer.getFormat().equals(input.getFormat())
                || !writer.getRowLocator().equals(input.getRowLocator())
                || !expected.generation().equals(writer.getGeneration()) || !source.equals(writer.getSourceId())
                || !snapshot.equals(writer.getSourceSnapshot()) || !expected.artifactId().equals(input.getArtifactId())
                || !expected.generation().equals(input.getGeneration()) || !source.equals(input.getSourceId())
                || !snapshot.equals(input.getSourceSnapshot())
                || !Sha256Digests.equalSha256(expected.manifestSha256(), input.getReadEpoch())
                || writer.hasStorageAuthority() != input.hasOriginalGeneratedValuesStorage()
                || !writer.getStorageAuthority().equals(input.getOriginalGeneratedValuesStorage())
                || input.hasOriginalIndexStorage() || input.getSplitObjectsCount() != 0 || input.hasBindingChecksum()) {
            throw new IllegalStateException(
                    "Generated ANN overlay differs from its original published generated owner");
        }
        // The original materializer independently verifies this immutable writer graph and every versioned pair.
        return input.hasOriginalGeneratedValuesStorage() ? Optional.of(input) : Optional.empty();
    }

    static List<GenerationSplit> bindCatalog(List<GenerationSplit> splits,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog) {
        return splits.stream().map(split -> {
            var original = decode(split);
            if (original.hasCatalog() && !original.getCatalog().equals(catalog)) {
                throw new IllegalStateException("Generated ANN split differs from its original catalog deployment");
            }
            return GenerationSplit.of(split.dataObjectId(), original.toBuilder().setCatalog(catalog)
                    .build().toByteArray());
        }).toList();
    }

    private static DataSplit decode(GenerationSplit split) {
        try {
            return DataSplit.parseFrom(split.canonicalSplitBytes());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Generated ANN has an invalid selected split", malformed);
        }
    }
}
