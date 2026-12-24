package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.GeneratedValueOutputStorageContract;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.List;

/** Independent bounded local generated SOURCE_MAP, never ordinary OSS write or another read role. */
public record IcebergOssGeneratedSourceQualification(String workerId, String inventorySha256, String localRoot) {
    private static final String PREFIX = "ICEBERG:OSS:LOCAL:GENERATED_SOURCE_V1:";
    public static final long MAX_READ_BYTES = 1024L * 1024 * 1024;

    public IcebergOssGeneratedSourceQualification {
        if (workerId == null || !workerId.matches("[a-z][a-z0-9-]{0,127}")
                || !Sha256Digests.isSha256Hex(inventorySha256) || localRoot == null
                || !localRoot.startsWith("/") || localRoot.startsWith("//") || localRoot.equals("/")
                || !java.nio.file.Path.of(localRoot).normalize().toString().equals(localRoot)) throw mismatch();
    }

    public static boolean validCohort(String cohort) {
        return cohort != null && cohort.startsWith(PREFIX)
                && cohort.substring(PREFIX.length()).matches("[a-z][a-z0-9-]{0,127}");
    }

    public static IcebergOssGeneratedSourceQualification fromCohort(String cohort, String inventory, String localRoot) {
        if (!validCohort(cohort)) throw mismatch();
        return new IcebergOssGeneratedSourceQualification(cohort.substring(PREFIX.length()), inventory, localRoot);
    }

    public boolean matches(String candidate, byte[] inventory) {
        return workerId.equals(candidate) && Sha256Digests.matchesSha256(inventory, inventorySha256);
    }

    public void requireInventory(String candidate, String inventory) {
        if (!workerId.equals(candidate) || !Sha256Digests.equalSha256(inventorySha256, inventory)) throw mismatch();
    }

    /** Domain-separate immutable generation jobs whose output root and source-map budget semantics changed. */
    public String generationIdentity(String original, long logicalReadAllowance) {
        if (!Sha256Digests.isSha256Hex(original)) throw mismatch();
        requireLogicalReadAllowance(logicalReadAllowance);
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "iceberg-oss-local-generated-source-v2");
        Sha256Digests.updateUtf8Frame(digest, original);
        Sha256Digests.updateUtf8Frame(digest, workerId);
        Sha256Digests.updateUtf8Frame(digest, localRoot);
        Sha256Digests.updateUtf8Frame(digest, Long.toString(logicalReadAllowance));
        return java.util.HexFormat.of().formatHex(digest.digest());
    }

    /** Explicit existing logical task grant, bounded separately from one exact object closure. */
    public static void requireLogicalReadAllowance(long bytes) {
        if (bytes <= 0 || bytes > MAX_READ_BYTES) throw mismatch();
    }

    /** The exact whole-object membership is a lower bound; repeated/cache-hit reads still charge logical bytes. */
    public static long admittedReadAllowance(long exactObjectBytes, long configuredAllowance) {
        requireLogicalReadAllowance(configuredAllowance);
        if (exactObjectBytes <= 0 || exactObjectBytes > configuredAllowance) throw mismatch();
        return configuredAllowance;
    }

    /** Exact generation output namespace below the separately configured local artifact deployment. */
    public String stagingRoot(String tenant, String artifactId, String generation) {
        if (tenant == null || tenant.isBlank() || !artifactId.matches("generated-values-[0-9a-f]{64}")
                || !Sha256Digests.isSha256Hex(generation)) throw mismatch();
        String tenantScope = Sha256Digests.sha256Hex(tenant).substring(0, 32);
        return localRoot + "/v2/tenants/" + tenantScope + "/artifacts/" + artifactId + "/generation-" + generation;
    }

    /** Worker and Coordinator independently enforce the same exact original per-job write namespace. */
    public void requireLocalOutput(TaskRequest task) {
        requireTask(task);
        var output = task.getOperatorBindingsList().stream().filter(OperatorBinding::hasOutputArtifact)
                .findFirst().orElseThrow().getOutputArtifact();
        if (!stagingRoot(task.getSecurity().getTenantId(), output.getArtifactId(), output.getGeneration())
                .equals(output.getStagingUri())) {
            throw mismatch();
        }
    }

    /** Reuses the original local immutable publication and its exact v3 source-object pair. */
    public void requireLocalInputs(TaskRequest task) {
        CanonicalTaskRequests.requireTypedManagedOssExport(task);
        var expected = task.getSplitsList().stream().map(DataSplit::getDataObjectId)
                .collect(java.util.stream.Collectors.toSet());
        for (var binding : task.getOperatorBindingsList()) {
            if (!binding.getCapability().equals(BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef())) {
                continue;
            }
            var artifact = binding.getArtifacts(0);
            org.pangrova.protocol.generation.PublishedGenerationBindingChecksum.verify(artifact);
            if (artifact.getSplitObjectsCount() == 0 || artifact.hasOriginalGeneratedValuesStorage()) throw mismatch();
            var root = java.nio.file.Path.of(stagingRoot(task.getSecurity().getTenantId(),
                    artifact.getArtifactId(), artifact.getGeneration()));
            var actual = new java.util.HashMap<String, java.util.Set<String>>();
            for (var object : artifact.getSplitObjectsList()) {
                var path = java.nio.file.Path.of(object.getOpaqueUri());
                if (!path.isAbsolute() || !path.normalize().equals(path)
                        || !path.toString().equals(object.getOpaqueUri())
                        || !path.startsWith(root) || path.equals(root)
                        || object.hasExactRevision() || !object.getS3VersionId().isEmpty()
                        || object.getSizeBytes() <= 0 || object.getRowCount() <= 0
                        || object.getChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                        || object.getChecksum().getDigest().size() != 32
                        || !expected.contains(object.getSourceObjectId())
                        || !actual.computeIfAbsent(object.getSourceObjectId(), ignored -> new java.util.HashSet<>())
                                .add(object.getObjectRole())) {
                    throw mismatch();
                }
            }
            if (!actual.keySet().equals(expected) || actual.values().stream().anyMatch(roles ->
                    !roles.equals(java.util.Set.of("GENERATED_VALUES", "ROW_LOCATORS")))) {
                throw mismatch();
            }
        }
    }

    /** Admit only one exact whole original Iceberg Parquet object. */
    public static long originalBytes(DataSplit split) {
        if (!ExactSourceReadContract.isManagedOssParquetRead(split) || !split.hasIcebergExactTableRoot()
                || split.hasExternalIcebergRead() || split.getFileDetail().getIndexEvalHintsCount() != 0
                || !split.getFileDetail().getIceberg().getDeleteFilesList().isEmpty()) throw mismatch();
        ExactSourceReadContract.requireManagedOssReadCohort(List.of(split));
        long size = ExactSourceReadContract.require(split).sizeBytes();
        if (size <= 0 || size > MAX_READ_BYTES) throw mismatch();
        return size;
    }

    /** Structure only; independent signed installation and existing admission seal still required. */
    public static void requireTask(TaskRequest request) {
        if (request.getTaskKind() != TaskKind.TASK_KIND_BACKGROUND_BUILD || request.getSplitsCount() != 1
                || request.getOperatorBindingsCount() != 2 || request.getExchangeInputsCount() != 0
                || request.getExecutionOptions().hasWrite() || request.getExecutionOptions().hasShuffle()
                || request.getExecutionOptions().getDirectResultOutput() || request.hasWorkerLocalCopyInput()
                || request.hasCopySourceStagingCommandSha256() || request.hasWorkerLocalRetainedFile()
                || !request.getSourceManifestSha256().isEmpty() || request.hasCdcIngest()
                || request.hasCompactionStage() || request.getSecurity().getTenantId().isBlank()
                || request.getSecurity().getPrincipal().isBlank()
                || request.getResourceGrant().getNativeMemoryBytes() <= 0) throw mismatch();
        var models = request.getOperatorBindingsList().stream().filter(OperatorBinding::hasModel).toList();
        var outputs = request.getOperatorBindingsList().stream().filter(OperatorBinding::hasOutputArtifact).toList();
        if (models.size() != 1 || outputs.size() != 1 || models.get(0).equals(outputs.get(0))) throw mismatch();
        var model = models.get(0);
        var sink = outputs.get(0);
        var artifact = sink.getOutputArtifact();
        var split = request.getSplits(0);
        if (!model.getCapability().equals(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                || model.getArtifactsCount() != 0 || sink.getArtifactsCount() != 0
                || !sink.getCapability().equals(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef())
                || !artifact.getArtifactType().equals("GENERATED_COLUMN_VALUES")
                || !artifact.getFormat().equals(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                || !artifact.getRowLocator().equals(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                || artifact.getWorkKind() != ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP
                || artifact.getExecutionKind() != ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD
                || artifact.hasStorageAuthority()
                || !localPath(artifact.getStagingUri())
                || GeneratedValueOutputStorageContract.requiresVersionedStorageLocation(artifact.getStagingUri())
                || !artifact.getSourceId().equals(split.getSourceId())
                || !artifact.getSourceSnapshot().equals(split.getSourceSnapshot())
                || artifact.getPublicationFencingToken() != request.getAttempt().getFencingToken()
                || sink.getResources().getObjectStoreWriteBytes() <= 0) throw mismatch();
        long reads = request.getResourceGrant().getObjectStoreReadBytes();
        for (var operator : request.getOperatorBindingsList()) {
            reads = Math.subtractExact(reads, operator.getResources().getObjectStoreReadBytes());
        }
        if (reads < originalBytes(split) || reads > MAX_READ_BYTES) throw mismatch();
    }

    private static boolean localPath(String uri) {
        return (uri.startsWith("/") && !uri.startsWith("//")) || uri.startsWith("file:///");
    }

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException("Expected independently qualified original Iceberg OSS generated source");
    }
}
