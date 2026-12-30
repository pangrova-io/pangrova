package org.pangrova.coordinator.generation.read;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.GenerationOutputWireCodec;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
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
public final class GeneratedValueGenerationBindingResolver implements DurableGeneratedReads {

    private static final int DURABLE_OUTPUT_WINDOW = 128;

    private final GeneratedValueBuildMetadataStore metadataStore;
    private final PublishedGenerationBindingResolver artifactResolver;
    private final org.pangrova.persistence.generation.api.job.GenerationJobStore buildStore;
    private final java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator;
    private final Optional<Enrollment>
            durableReader;
    private final Optional<IcebergOssGeneratedSourceQualification> icebergOssGeneratedSource;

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
        this(metadataStore, buildStore, sourceValidator, Optional.empty());
    }

    /** Remote durable admission consumes only the original independently enrolled reader, if installed. */
    public GeneratedValueGenerationBindingResolver(GeneratedValueBuildMetadataStore metadataStore,
            org.pangrova.persistence.generation.api.job.GenerationJobStore buildStore,
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator,
            Optional<Enrollment>
                    durableReader) {
        this(metadataStore, buildStore, sourceValidator, durableReader, Optional.empty());
    }

    /** Original local generated source is independently installed; remote role remains unchanged. */
    public GeneratedValueGenerationBindingResolver(GeneratedValueBuildMetadataStore metadataStore,
            org.pangrova.persistence.generation.api.job.GenerationJobStore buildStore,
            java.util.function.Consumer<org.pangrova.generation.api.job.GenerationJob> sourceValidator,
            Optional<Enrollment> durableReader,
            Optional<IcebergOssGeneratedSourceQualification> icebergOssGeneratedSource) {
        this.icebergOssGeneratedSource = Objects.requireNonNull(icebergOssGeneratedSource);
        this.durableReader = Objects.requireNonNull(durableReader);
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
                sourceSnapshot, splits, Optional.empty(), null, Optional.empty(),
                new ResolutionLifetime(null, GenerationSourceCoverage.QUERY_SOURCE_SUBSET));
    }

    /** Actual query read route: exact selected physical source and its live durable execution reference. */
    public Optional<ResolvedRead> resolveRetainedTemplate(String tenantId, String sourceId, String targetColumn,
            String sourceSnapshot, List<DataSplit> splits,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected, String executionId) {
        return resolveSelectedTemplate(tenantId, sourceId, targetColumn, sourceSnapshot, splits,
                selected, requireText(executionId, "executionId"), GenerationSourceCoverage.QUERY_SOURCE_SUBSET);
    }

    /**
     * Prepares the exact original whole-generation unsigned template for a future durable consumer.
     * This does not create a live execution reference and never authorizes dispatch or byte reads.
     */
    public Optional<ResolvedRead> prepareDurableTemplate(String tenantId, String sourceId, String targetColumn,
            String sourceSnapshot, List<DataSplit> splits,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected) {
        return resolveSelectedTemplate(tenantId, sourceId, targetColumn, sourceSnapshot, splits,
                selected, null, GenerationSourceCoverage.COMPLETE_GENERATION);
    }

    /** Qualifies original local or separately enrolled exact versioned v3 input, without issuing a read lease. */
    public void requireDurableOutput(String tenantId, ResolvedRead read, List<DataSplit> splits) {
        requireDurableOutput(tenantId, read, splits, (source, bytes) -> {});
    }

    /** Reports only verified original pair sizes to an optional existing task-allocation accumulator. */
    public void requireDurableOutput(String tenantId, ResolvedRead read, List<DataSplit> splits,
            java.util.function.BiConsumer<String, Long> observedBytes) {
        Objects.requireNonNull(observedBytes);
        var artifact = read.artifact();
        var manifest = buildStore.findPublishedGeneration(tenantId, artifact.getArtifactId(),
                artifact.getGeneration(), artifact.getSourceSnapshot()).orElseThrow(() ->
                        new IllegalStateException("Generated export publication is absent"));
        var job = buildStore.findJob(tenantId, manifest.jobId()).orElseThrow();
        requireOriginalOutput(tenantId,read,splits,observedBytes,manifest,job,
                sourceIds->List.copyOf(buildStore.loadPublishedOutputs(tenantId, manifest.jobId(), sourceIds)),durableReader,icebergOssGeneratedSource);
    }

    /** Same original provider, role, row and size qualification for independently retained Dataset receipts. */
    public static void requireOriginalOutput(String tenantId,ResolvedRead read,List<DataSplit> splits,
            java.util.function.BiConsumer<String,Long> observedBytes,GenerationManifest manifest,GenerationJob job,
            java.util.function.Function<java.util.Set<String>,List<GenerationOutput>> outputsFor,
            Optional<Enrollment> durableReader,Optional<IcebergOssGeneratedSourceQualification> icebergOssGeneratedSource) {
        var artifact=read.artifact();
        if(!job.tenantId().equals(tenantId) || !manifest.tenantId().equals(tenantId) || !job.jobId().equals(manifest.jobId())
                || !manifest.artifactId().equals(artifact.getArtifactId()) || !manifest.generation().equals(artifact.getGeneration())
                || !manifest.sourceSnapshot().equals(artifact.getSourceSnapshot()))throw new IllegalStateException("Foreign retained generated receipt");
        if (!org.pangrova.common.crypto.Sha256Digests.equalSha256(manifest.manifestSha256(), artifact.getReadEpoch())
                || !manifest.sourceId().equals(artifact.getSourceId())
                || !artifact.getFormat().equals(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())) {
            throw new IllegalStateException("Generated export requires the original qualified v3 publication");
        }
        var byObject = splits.stream().map(DataSplit::getDataObjectId).distinct().toList();
        if (byObject.size() != splits.size() || byObject.isEmpty() || splits.stream().anyMatch(split ->
                !artifact.getSourceId().equals(split.getSourceId())
                        || !artifact.getSourceSnapshot().equals(split.getSourceSnapshot()))) {
            throw new IllegalStateException("Generated export requires one complete source cohort");
        }
        if (splits.stream().anyMatch(
                org.pangrova.protocol.source.ExactSourceReadContract::isManagedOssParquetRead)) {
            var qualified = icebergOssGeneratedSource.orElseThrow(() -> new IllegalStateException(
                    "Generated OSS export requires the original independently enrolled local source"));
            if (artifact.hasOriginalGeneratedValuesStorage() || splits.stream().anyMatch(split ->
                    !split.hasIcebergExactTableRoot() || !org.pangrova.protocol.source.ExactSourceReadContract
                            .isManagedOssParquetRead(split))
                    || !job.stagingUri().equals(qualified.stagingRoot(
                            tenantId, artifact.getArtifactId(), artifact.getGeneration()))) {
                throw new IllegalStateException("Generated OSS export differs from its original local artifact root");
            }
        }
        var remote = artifact.hasOriginalGeneratedValuesStorage()
                ? Optional.of(durableReader.orElseThrow(() -> new IllegalStateException(
                        "Durable generated input requires an independently enrolled remote reader")))
                : Optional.<Enrollment>empty();
        if (remote.isPresent()) {
            requireVersionedDurableOutput(tenantId, read, splits, manifest, job, byObject,
                    remote.orElseThrow(), observedBytes,outputsFor);
            return;
        }
        var root = exactLocalPath(job.stagingUri());
        long bytes = 0;
        long rows = 0;
        for (int offset = 0; offset < byObject.size(); offset += DURABLE_OUTPUT_WINDOW) {
            var requested = java.util.Set.copyOf(byObject.subList(offset,
                    Math.min(offset + DURABLE_OUTPUT_WINDOW, byObject.size())));
            var outputs = outputsFor.apply(requested);
            var roles = new java.util.HashMap<String, java.util.Set<String>>();
            for (var output : outputs) {
                var path = exactLocalPath(output.opaqueUri());
                if (!path.startsWith(root) || path.equals(root) || output.exactRevision().isPresent()
                        || !output.s3VersionId().isEmpty() || !requested.contains(output.sourceObjectId())
                        || output.scope() != org.pangrova.generation.api.enums.GenerationOutputScope.SOURCE_OBJECT
                        || !roles.computeIfAbsent(output.sourceObjectId(), ignored -> new java.util.HashSet<>())
                                .add(output.objectRole())) {
                    throw new IllegalStateException("Generated export is outside the original local v3 artifact");
                }
            }
            if (!roles.keySet().equals(requested) || roles.values().stream().anyMatch(value ->
                    !value.equals(java.util.Set.of("GENERATED_VALUES", "ROW_LOCATORS")))) {
                throw new IllegalStateException("Generated export lacks the exact local generated output roles");
            }
            var pairs = outputs.stream().collect(java.util.stream.Collectors.groupingBy(
                    GenerationOutput::sourceObjectId));
            for (var pair : pairs.entrySet()) {
                var values = pair.getValue();
                if (values.get(0).rowCount() != values.get(1).rowCount()) {
                    throw new IllegalStateException("Generated local output roles cover different original rows");
                }
                long pairBytes = Math.addExact(values.get(0).sizeBytes(), values.get(1).sizeBytes());
                bytes = Math.addExact(bytes, pairBytes);
                rows = Math.addExact(rows, values.get(0).rowCount());
                observedBytes.accept(pair.getKey(), pairBytes);
            }
        }
        requireTotalExtent(read, manifest, bytes, rows);
    }

    private static void requireVersionedDurableOutput(String tenantId, ResolvedRead read, List<DataSplit> splits,
            GenerationManifest manifest,
            GenerationJob job, List<String> byObject,
            Enrollment reader, java.util.function.BiConsumer<String, Long> observedBytes,
            java.util.function.Function<java.util.Set<String>,List<GenerationOutput>> outputsFor) {
        var artifact = read.artifact();
        reader.requireDurableTemplate(tenantId, artifact);
        var authority = artifact.getOriginalGeneratedValuesStorage();
        if (!job.stagingUri().equals(authority.getRootUri()) || splits.stream().anyMatch(split ->
                !split.hasCatalog()
                        || split.getCatalog().getCatalogName().equals(authority.getCatalog().getCatalogName()))) {
            throw new IllegalStateException("Durable generated input must keep its original separate remote owner");
        }
        long bytes = 0;
        long rows = 0;
        for (int offset = 0; offset < byObject.size(); offset += DURABLE_OUTPUT_WINDOW) {
            var requested = java.util.Set.copyOf(byObject.subList(offset,
                    Math.min(offset + DURABLE_OUTPUT_WINDOW, byObject.size())));
            var outputs = outputsFor.apply(requested);
            var pairs = outputs.stream().collect(java.util.stream.Collectors.groupingBy(
                    GenerationOutput::sourceObjectId));
            if (!pairs.keySet().equals(requested)) {
                throw new IllegalStateException("Durable generated remote input lacks a complete original cohort");
            }
            for (var pair : pairs.entrySet()) {
                var members = pair.getValue().stream().map(GenerationOutputWireCodec::encode)
                        .toList();
                GeneratedValueOutputStorageContract.requirePublishedPair(authority, members);
                long pairBytes = 0;
                for (var object : members) pairBytes = Math.addExact(pairBytes, object.getSizeBytes());
                if (pairBytes > reader.maximumBytes()) {
                    throw new IllegalStateException(
                            "Durable generated remote source exceeds its qualified reader budget");
                }
                bytes = Math.addExact(bytes, pairBytes);
                rows = Math.addExact(rows, members.get(0).getRowCount());
                observedBytes.accept(pair.getKey(), pairBytes);
            }
        }
        requireTotalExtent(read, manifest, bytes, rows);
    }

    private static void requireTotalExtent(ResolvedRead read, GenerationManifest manifest, long bytes, long rows) {
        if (bytes != manifest.totalBytes() || rows != manifest.rowCount()
                || bytes != read.resources().getObjectStoreReadBytes() || rows != read.resources().getFillKeys()) {
            throw new IllegalStateException("Durable generated original resource coverage changed");
        }
    }

    /** The local generated OSS producer and typed terminal must share the same signed registered Worker. */
    public boolean supportsOriginalIcebergOssWorker(WorkerInfo worker) {
        return worker != null && worker.workerExecutionIdentity() != null && icebergOssGeneratedSource
                .filter(role -> role.matches(worker.workerId(), worker.capabilityInventory().toByteArray()))
                .isPresent();
    }

    /** Preflight only; task claim still proves the original pin and exact materialized read receipt. */
    public boolean supportsDurableWorker(String tenantId, List<OperatorBinding> bindings, WorkerInfo worker) {
        long bytes = 0;
        for (var binding : bindings) {
            if (binding.getArtifactsList().stream().anyMatch(ArtifactBinding::hasOriginalGeneratedValuesStorage)) {
                bytes = Math.addExact(bytes, binding.getResources().getObjectStoreReadBytes());
            }
        }
        return supportsDurableWorker(tenantId, bindings, worker, bytes);
    }

    /** Exact maximum of the verified existing task allocation, not the whole generation or a dispatch grant. */
    public boolean supportsDurableWorker(String tenantId, List<OperatorBinding> bindings, WorkerInfo worker,
            long maximumRemoteTaskBytes) {
        return supportsDurableWorker(durableReader,tenantId,bindings,worker,maximumRemoteTaskBytes);
    }

    public static boolean supportsDurableWorker(Optional<Enrollment> durableReader,String tenantId,List<OperatorBinding> bindings,
            WorkerInfo worker,long maximumRemoteTaskBytes) {
        boolean remote = false;
        for (var binding : bindings) {
            for (var artifact : binding.getArtifactsList()) {
                if (!artifact.hasOriginalGeneratedValuesStorage()) continue;
                remote = true;
                if (binding.getResources().getObjectStoreReadBytes() <= 0 || durableReader.isEmpty()
                        || !durableReader.orElseThrow().supportsDurableTemplate(tenantId, artifact, worker)) {
                    return false;
                }
            }
        }
        return remote ? maximumRemoteTaskBytes > 0
                && maximumRemoteTaskBytes <= durableReader.orElseThrow().maximumBytes()
                : maximumRemoteTaskBytes == 0;
    }

    private static java.nio.file.Path exactLocalPath(String value) {
        try {
            var uri = java.net.URI.create(value);
            var path = uri.getScheme() == null ? java.nio.file.Path.of(value)
                    : "file".equals(uri.getScheme()) && uri.getAuthority() == null
                            ? java.nio.file.Path.of(uri) : null;
            if (path == null || !path.isAbsolute() || !path.normalize().equals(path)) {
                throw new IllegalArgumentException("not an exact absolute local path");
            }
            return path;
        } catch (IllegalArgumentException invalid) {
            throw new IllegalStateException(
                    "Generated export requires qualified local Native artifact storage", invalid);
        }
    }

    private Optional<ResolvedRead> resolveSelectedTemplate(String tenantId, String sourceId, String targetColumn,
            String sourceSnapshot, List<DataSplit> splits,
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selected,
            String executionId, GenerationSourceCoverage coverage) {
        if (splits.isEmpty() || !splits.get(0).hasCatalog()) {
            throw new IllegalStateException("Generated retained read has no exact source catalog deployment");
        }
        var actual = selected.declaration().requireExactDeclaration();
        var table = new QualifiedTableName(splits.get(0).getCatalog().getCatalogName(),
                actual.table().schema(), actual.table().table());
        var definitions = GeneratedColumnMetadataCodec.decode(actual.properties());
        var declaration = WriteDeclarationSnapshot.capture(table, actual, definitions.toByteArray(),
                definitions.getDefinitionsCount() != 0);
        return resolveSelectedTemplate(tenantId, sourceId, targetColumn, sourceSnapshot, splits, () -> {
            var physicalOwner = selected.physicalOwner().orElseThrow(() ->
                    new IllegalStateException("Generated read has no selected physical source owner"));
            var catalog = splits.get(0).getCatalog();
            if (splits.stream().anyMatch(split -> !catalog.equals(split.getCatalog()))) {
                throw new IllegalStateException("Generated retained read spans different source deployments");
            }
            return new SourceProof(new NativeSourceIdentity(selected.sourceIdentity(), physicalOwner.identity()),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(catalog.toByteArray()));
        }, executionId, declaration, coverage);
    }

    public record SourceProof(NativeSourceIdentity identity, String deploymentSha256) {}

    /** A format's extra proof is observed only for an existing immutable generated publication. */
    Optional<ResolvedRead> resolveRetainedTemplate(String tenantId, String sourceId, String targetColumn,
            String sourceSnapshot, List<DataSplit> splits,
            Supplier<SourceProof> sourceEvidence, String executionId, WriteDeclarationSnapshot declaration) {
        return resolveSelectedTemplate(tenantId, sourceId, targetColumn, sourceSnapshot, splits, sourceEvidence,
                requireText(executionId, "executionId"), declaration, GenerationSourceCoverage.QUERY_SOURCE_SUBSET);
    }

    private Optional<ResolvedRead> resolveSelectedTemplate(String tenantId, String sourceId, String targetColumn,
            String sourceSnapshot, List<DataSplit> splits,
            Supplier<SourceProof> sourceEvidence, String executionId, WriteDeclarationSnapshot declaration,
            GenerationSourceCoverage coverage) {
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
                proof.deploymentSha256(), Optional.of(declaration), new ResolutionLifetime(executionId, coverage));
    }

    private Optional<ResolvedRead> resolve(GeneratedValueGenerationReference reference,
            String tenantId, String sourceId, String targetColumn, String sourceSnapshot, List<DataSplit> splits,
            Optional<org.pangrova.generation.api.dependency.GenerationDependencySet> expected,
            String deploymentSha256, Optional<WriteDeclarationSnapshot> declaration, ResolutionLifetime lifetime) {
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
                                lifetime.coverage(), expected),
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
            if (lifetime.executionId() != null) {
                buildStore.retainGeneratedValueSnapshotPinForExecution(tenantId, manifest.jobId(),
                        reference.artifactId(), reference.generation(), sourceId, sourceSnapshot,
                        deploymentSha256, proof, lifetime.executionId());
            } else {
                requireDurableSelectedSource(job, proof, deploymentSha256);
            }
        }
        return Optional.of(new ResolvedRead(resolved.binding(), OperatorResourceRequirement.newBuilder()
                .setFillKeys(resolved.rowCount()).setObjectStoreReadBytes(resolved.totalBytes()).build(),
                resolved.definitionSnapshot()));
    }

    private record ResolutionLifetime(String executionId, GenerationSourceCoverage coverage) {}

    private void requireDurableSelectedSource(org.pangrova.generation.api.job.GenerationJob job,
            NativeSourceIdentity proof, String deploymentSha256) {
        var held = buildStore.loadAuthorizedGeneratedValueSnapshotPin(job.tenantId(), job.jobId()).orElseThrow(() ->
                new IllegalStateException("Durable generated plan lacks its original source hold"));
        var owner = held.reservation();
        if (held.state() != org.pangrova.persistence.generation.api.enums.SnapshotPinState.PINNED
                || !job.jobId().equals(held.jobId()) || !job.tenantId().equals(owner.tenantId())
                || !job.artifactId().equals(owner.artifactId()) || !job.stagingGeneration().equals(owner.generation())
                || !job.sourceId().equals(owner.sourceId()) || !job.sourceSnapshot().equals(owner.sourceSnapshot())
                || !proof.equals(owner.source().proof())
                || !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                        deploymentSha256, owner.source().catalogDeploymentSha256())) {
            throw new IllegalStateException("Durable generated plan differs from its original fixed source hold");
        }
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
