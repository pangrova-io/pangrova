package org.pangrova.coordinator.generation.read;

import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;

import org.pangrova.generation.publication.enums.GenerationSourceCoverage;
import org.pangrova.generation.publication.read.PublishedGenerationBindingResolver;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueBuildMetadataStore;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueGenerationReference;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.CoveragePolicy;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionPolicy;
import org.pangrova.protocol.v2.FallbackPolicy;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorResourceRequirement;
import org.pangrova.protocol.v2.RetryClass;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.DefinitionSnapshot;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Resolves an exact generated-value sidecar into the common operator binding contract. */
public final class GeneratedValueGenerationBindingResolver {

    private final GeneratedValueBuildMetadataStore metadataStore;
    private final PublishedGenerationBindingResolver artifactResolver;
    private final org.pangrova.persistence.generation.api.job.GenerationJobStore buildStore;
    private final java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator;

    /** Resolves generated templates through the same immutable artifact metadata and partition reader. */
    public GeneratedValueGenerationBindingResolver(
            GeneratedValueBuildMetadataStore metadataStore,
            org.pangrova.persistence.generation.api.job.GenerationJobStore buildStore) {
        this(metadataStore, buildStore, job -> {
            throw new IllegalStateException("Generated retained source validator is unavailable");
        });
    }

    /** The existing source validator independently reopens the real retained connector hold. */
    public GeneratedValueGenerationBindingResolver(GeneratedValueBuildMetadataStore metadataStore,
            org.pangrova.persistence.generation.api.job.GenerationJobStore buildStore,
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator) {
        this.metadataStore = Objects.requireNonNull(
                metadataStore, "metadataStore must not be null");
        this.buildStore = Objects.requireNonNull(buildStore);
        this.artifactResolver = new PublishedGenerationBindingResolver(buildStore);
        this.sourceValidator = Objects.requireNonNull(sourceValidator);
    }

    /**
     * Projects immutable publication metadata for internal inspection only.
     * The actual query path must use resolveRetainedTemplate to retain its source.
     */
    public Optional<ResolvedRead> resolveTemplate(
            String tenantId,
            String sourceId,
            String targetColumn,
            String sourceSnapshot,
            List<DataSplit> splits) {
        var reference = metadataStore.findGeneration(requireText(tenantId, "tenantId"),
                sourceId, targetColumn, sourceSnapshot).orElse(null);
        return reference == null ? Optional.empty() : resolve(reference, tenantId, sourceId, targetColumn,
                sourceSnapshot, splits, Optional.empty(), null, null, Optional.empty());
    }

    /** Actual query read route: exact selected physical source and its live durable execution reference. */
    public Optional<ResolvedRead> resolveRetainedTemplate(String tenantId, String sourceId, String targetColumn,
            String sourceSnapshot, List<DataSplit> splits,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected, String executionId) {
        if (splits.isEmpty() || !splits.get(0).hasCatalog()) {
            throw new IllegalStateException("Generated retained read has no exact source catalog deployment");
        }
        var actual = selected.declaration().requireExactDeclaration();
        var table = new QualifiedTableName(splits.get(0).getCatalog().getCatalogName(),
                actual.table().schema(), actual.table().table());
        var definitions = GeneratedColumnMetadataCodec.decode(actual.properties());
        var declaration = WriteDeclarationSnapshot.capture(table, actual, definitions.toByteArray(),
                definitions.getDefinitionsCount() != 0);
        return resolveRetainedTemplate(tenantId, sourceId, targetColumn, sourceSnapshot, splits, () -> {
            var physicalOwner = selected.physicalOwner().orElseThrow(() ->
                    new IllegalStateException("Generated read has no selected physical source owner"));
            var catalog = splits.get(0).getCatalog();
            if (splits.stream().anyMatch(split -> !catalog.equals(split.getCatalog()))) {
                throw new IllegalStateException("Generated retained read spans different source deployments");
            }
            return new SourceProof(new NativeSourceIdentity(selected.sourceIdentity(), physicalOwner.identity()),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(catalog.toByteArray()));
        }, executionId, declaration);
    }

    record SourceProof(NativeSourceIdentity identity, String deploymentSha256) {}

    /** A format's extra proof is observed only for an existing immutable generated publication. */
    Optional<ResolvedRead> resolveRetainedTemplate(String tenantId, String sourceId, String targetColumn,
            String sourceSnapshot, List<DataSplit> splits,
            Supplier<SourceProof> sourceEvidence, String executionId, WriteDeclarationSnapshot declaration) {
        var table = declaration.table();
        if (!declaration.hasGeneratedColumns() || !table.toString().equals(sourceId)) {
            throw new IllegalStateException("Generated read differs from its exact selected declaration");
        }
        var requested = new GeneratedValueBuildMetadataStore.Declaration(table.catalog(), table.schema(), table.table(),
                declaration.schemaSha256(), declaration.generatedColumnsSha256());
        var reference = metadataStore.findGenerationForDeclaration(requireText(tenantId, "tenantId"),
                sourceId, targetColumn, sourceSnapshot, requested).orElse(null);
        if (reference == null) return Optional.empty();
        if (splits.isEmpty()) {
            throw new IllegalStateException("Generated retained read has no source splits");
        }
        var proof = sourceEvidence.get();
        var expected = org.pangrova.generation.api.dependency.GenerationDependencySet.nativeSourceSnapshot(
                sourceId, sourceSnapshot, proof.identity());
        return resolve(reference, tenantId, sourceId, targetColumn, sourceSnapshot, splits, Optional.of(expected),
                proof.deploymentSha256(), executionId, Optional.of(declaration));
    }

    private Optional<ResolvedRead> resolve(GeneratedValueGenerationReference reference,
            String tenantId, String sourceId, String targetColumn, String sourceSnapshot, List<DataSplit> splits,
            Optional<org.pangrova.generation.api.dependency.GenerationDependencySet> expected,
            String deploymentSha256, String executionId, Optional<WriteDeclarationSnapshot> declaration) {
        if (!reference.tenantId().equals(tenantId) || !reference.sourceId().equals(sourceId)
                || !reference.sourceSnapshot().equals(sourceSnapshot)
                || !reference.targetColumn().equalsIgnoreCase(targetColumn)) {
            throw new IllegalStateException("Generated publication reference differs from the query scope");
        }
        var resolved = artifactResolver.resolveTemplate(
                        new PublishedGenerationBindingResolver.GenerationResolutionIntent(
                                reference.tenantId(),
                                reference.artifactId(),
                                GenerationOutputTypeIds.GENERATED_COLUMN_VALUES,
                                reference.generation(), reference.sourceId(),
                                reference.sourceSnapshot(),
                                GenerationSourceCoverage.QUERY_SOURCE_SUBSET, expected),
                        splits)
                .orElseThrow(() -> new IllegalStateException(
                        "Published generated values do not exactly cover the query source objects"));
        if (resolved.rowCount() <= 0 || resolved.totalBytes() <= 0) {
            throw new IllegalStateException("Generated publication has invalid source-row resource totals");
        }
        if (declaration.isPresent()
                && resolved.definitionSnapshot().filter(definition ->
                        definition.declaration().equals(declaration.orElseThrow())).isEmpty()) {
            throw new IllegalStateException("Generated query definition differs from the exact published declaration");
        }
        if (expected.isPresent()) {
            var manifest = buildStore.findPublishedGeneration(reference.tenantId(), reference.artifactId(),
                    reference.generation(), reference.sourceSnapshot()).orElseThrow(() ->
                            new IllegalStateException("Generated retained publication disappeared"));
            var job = buildStore.findJob(tenantId, manifest.jobId()).orElseThrow(() ->
                    new IllegalStateException("Generated retained job disappeared"));
            sourceValidator.accept(job);
            var proof = expected.orElseThrow().nativeSourceIdentity(sourceId, sourceSnapshot).orElseThrow();
            buildStore.retainGeneratedValueSnapshotPinForExecution(tenantId, manifest.jobId(), reference.artifactId(),
                    reference.generation(), sourceId, sourceSnapshot, deploymentSha256, proof,
                    requireText(executionId, "executionId"));
        }
        return Optional.of(new ResolvedRead(resolved.binding(), OperatorResourceRequirement.newBuilder()
                .setFillKeys(resolved.rowCount()).setObjectStoreReadBytes(resolved.totalBytes()).build(),
                resolved.definitionSnapshot()));
    }

    /** Immutable publication evidence reusable by scans of the same declaration and source snapshot. */
    public record ResolvedRead(ArtifactBinding artifact, OperatorResourceRequirement resources,
            Optional<DefinitionSnapshot> definitionSnapshot) {
        /** Attaches the shared publication to the exact scan's node ID. */
        public OperatorBinding bind(String planNodeId) {
            return OperatorBinding.newBuilder().setPlanNodeId(requireText(planNodeId, "planNodeId"))
                    .setCapability(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef())
                    .addArtifacts(artifact)
                    .setExecutionPolicy(ExecutionPolicy.newBuilder()
                            .setCoveragePolicy(CoveragePolicy.COVERAGE_POLICY_REQUIRE_COMPLETE)
                            .setFallbackPolicy(FallbackPolicy.FALLBACK_POLICY_FORBID)
                            .setRetryClass(RetryClass.RETRY_CLASS_IDEMPOTENT))
                    .setResources(resources)
                    .build();
        }
    }
}
