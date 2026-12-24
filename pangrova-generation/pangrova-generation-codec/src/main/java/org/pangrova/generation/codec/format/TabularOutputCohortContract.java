package org.pangrova.generation.codec.format;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.dependency.GenerationDependency;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.graph.GenerationStageGraph.StagePlan;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.TabularOutputCohort;

import java.net.URI;
import java.util.HexFormat;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Explicit versioned terminal-page contract; an artifact name alone never enables chunked publication. */
public final class TabularOutputCohortContract {
    public static final int MAX_CHUNKS_PER_PAGE = ArtifactStorageAuthorityContract.MAX_TABULAR_COHORT_OBJECTS;
    // A generation manifest is presently a bounded metadata vector, not a paged range index.
    public static final int MAX_MANIFEST_OBJECTS = 65_536;
    public static final long MAX_CHUNK_BYTES = ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES;
    public static final long MAX_PAGE_WRITE_BYTES = MAX_CHUNK_BYTES * MAX_CHUNKS_PER_PAGE;
    public static final int MAX_PAGE_REPORT_BYTES = ArtifactStorageAuthorityContract.MAX_TABULAR_COHORT_REPORT_BYTES;

    private final ArtifactStorageAuthority authority;
    private final ArtifactWriteBinding target;
    private final long maxWriteBytes;

    private TabularOutputCohortContract(ArtifactWriteBinding target, long maxWriteBytes) {
        this.authority = target.getStorageAuthority();
        this.target = target;
        this.maxWriteBytes = maxWriteBytes;
    }

    /** Existing training namespace only routes inspection; ordered output requires explicit frozen opt-in. */
    public static boolean isTrainingArtifact(String artifactId) {
        return artifactId != null && artifactId.matches("training-dataset/[0-9a-f]{64}");
    }

    /** Resolves the exact terminal-stage binding persisted with the generation job. */
    public static Optional<TabularOutputCohortContract> fromFrozenStage(StagePlan stage,
            String artifactId, String generation, String sourceId, String snapshot) {
        if (!isTrainingArtifact(artifactId) || !stage.publicationOutput()) {
            return Optional.empty();
        }
        OperatorBinding output;
        try {
            var outputs = OperatorBindingSet.parseFrom(stage.bindingSetBytes()).getBindingsList().stream()
                    .filter(OperatorBinding::hasOutputArtifact).toList();
            if (outputs.size() != 1) {
                throw invalid("Training Dataset terminal stage lacks its exact frozen output binding");
            }
            output = outputs.get(0);
        } catch (InvalidProtocolBufferException invalid) {
            throw invalid("Training Dataset frozen output binding is invalid");
        }
        org.pangrova.protocol.type.TabularVectorSchemaContract.requireSinkRole(output);
        ArtifactWriteBinding target = output.getOutputArtifact();
        if (!target.getArtifactId().equals(artifactId) || !target.getGeneration().equals(generation)
                || !target.getSourceId().equals(sourceId) || !target.getSourceSnapshot().equals(snapshot)) {
            throw invalid("Training Dataset frozen output binding differs from its exact generation identity");
        }
        var contract = fromBinding(target);
        if (contract.isEmpty()) {
            return contract;
        }
        long writeBytes = output.getResources().getObjectStoreWriteBytes();
        if (!output.hasResources() || writeBytes <= 0 || writeBytes > MAX_PAGE_WRITE_BYTES) {
            throw invalid("Ordered tabular terminal stage lacks its bounded persisted write allowance");
        }
        return Optional.of(new TabularOutputCohortContract(target, writeBytes));
    }

    /** Validates canonical opt-in; legacy singleton output remains admitted unchanged. */
    public static Optional<TabularOutputCohortContract> fromBinding(ArtifactWriteBinding target) {
        if (target.getTabularOutputCohort() == TabularOutputCohort.TABULAR_OUTPUT_COHORT_UNSPECIFIED) {
            if (target.hasVerifiedMultipart() || target.getTabularOutputLogicalTypesCount() != 0) {
                throw invalid("Multipart or typed vectors require ordered tabular output");
            }
            return Optional.empty();
        }
        if (target.getTabularOutputCohort() != TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1
                || !isTrainingArtifact(target.getArtifactId())
                || !GenerationOutputTypeIds.TABULAR_EXPORT.equals(target.getArtifactType())
                || !BuiltInCapabilityIdentifiers.TABULAR_EXPORT_FORMAT_ID.equals(target.getFormat().getFormatId())
                || target.getExecutionKind() != ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_EXPORT
                || target.getEmptyPartitionPolicy() != org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                        .ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS
                || !target.hasStorageAuthority() || !target.hasTabularOutputSchema() || target.hasRowLocator()
                || !target.getEncryptionKeyRef().isEmpty()) {
            throw invalid("Unsupported or incomplete ordered tabular output cohort");
        }
        requireSchemaDependency(target);
        ArtifactStorageAuthority storage = target.getStorageAuthority();
        ArtifactStorageAuthorityContract.validateQualifiedVersionedCandidate(storage);
        if (!storage.getRootUri().equals(target.getStagingUri())) {
            throw invalid("Ordered tabular cohort storage root differs from its immutable generation");
        }
        if (target.hasVerifiedMultipart()) {
            ArtifactStorageAuthorityContract.requireVerifiedMultipart(target);
        }
        absoluteStorageUri(storage.getRootUri());
        return Optional.of(new TabularOutputCohortContract(target, MAX_PAGE_WRITE_BYTES));
    }

    private static void requireSchemaDependency(ArtifactWriteBinding target) {
        String schemaSha256 = Sha256Digests.sha256Hex(target.getTabularOutputSchema().toByteArray());
        var actualDependencies = target.getDependenciesList().stream().map(dependency ->
                new GenerationDependency(
                        dependency.getKind(), dependency.getId(), dependency.getVersion())).toList();
        var dependencies = GenerationDependencySet.of(actualDependencies);
        var inputs = dependencies.tabularInputs().orElseThrow(
                () -> invalid("Ordered tabular output schema lacks its canonical dependency commitment"));
        var logical = org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(
                target.getTabularOutputSchema(), target.getTabularOutputLogicalTypesList());
        if (!java.security.MessageDigest.isEqual(logical.toByteArray(),
                HexFormat.of().parseHex(inputs.logicalTypesSha256().orElse("")))) {
            throw invalid("Ordered tabular output lacks its exact VECTOR logical schema dependency");
        }
        if (!Sha256Digests.equalSha256(schemaSha256, inputs.outputSchemaSha256())
                || !target.getSourceSnapshot().equals(inputs.snapshots().get(target.getSourceId()))
                || !dependencies.dependencies().equals(actualDependencies)
                || target.getDependencySetChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || !Sha256Digests.equalSha256(dependencies.sha256(), HexFormat.of().formatHex(
                        target.getDependencySetChecksum().getDigest().toByteArray()))) {
            throw invalid("Ordered tabular output schema lacks its canonical dependency commitment");
        }
    }

    /** Binds the opted-in stage to the exact persisted artifact metadata, not a new storage policy. */
    public void requireJob(GenerationJob job) {
        var format = target.getFormat();
        if (!job.artifactType().equals(target.getArtifactType()) || !job.stagingUri().equals(authority.getRootUri())
                || job.executionKind() != GenerationExecutionKind.EXPORT
                || job.emptyPartitionPolicy() != GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS
                || !job.formatId().equals(format.getFormatId()) || job.formatMajor() != format.getMajorVersion()
                || job.formatMinor() != format.getMinorVersion()
                || !job.schemaSha256().equals(HexFormat.of().formatHex(format.getSchemaSha256().toByteArray()))
                || !job.writerBuildId().equals(format.getWriterBuildId())
                || !job.encryptionKeyRef().equals(target.getEncryptionKeyRef())
                || target.getDependencySetChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || !job.dependencySet().sha256().equals(HexFormat.of().formatHex(
                        target.getDependencySetChecksum().getDigest().toByteArray()))) {
            throw invalid("Ordered tabular output binding differs from its durable artifact job");
        }
    }

    /** Exact frozen write allowance and durable per-attempt spill allowance bound the full staged cohort. */
    public void requireWriteBudget(List<GenerationOutput> outputs, long maxSpillBytes) {
        long total = outputs.stream().mapToLong(GenerationOutput::sizeBytes).reduce(0L, Math::addExact);
        if (total > maxWriteBytes || total > maxSpillBytes) {
            throw invalid("Ordered tabular terminal cohort exceeds its persisted aggregate write/spill budget");
        }
    }

    /** Use the frozen NamedStruct for ordered output names, not an execution stage alias or an object path. */
    public void requireWireSchemaSource(TabularWireSchema receipt, boolean representative) {
        receipt.requireSource(representative, representative
                ? org.pangrova.protocol.substrait.SubstraitRelationLayout.topLevelNames(target.getTabularOutputSchema())
                : List.of());
        if (representative) receipt.requireLogicalTypes(target.getTabularOutputLogicalTypesList());
    }

    /** The exact one-part boundary stays on the original single-object path. */
    public boolean requiresMultipart(long chunkBytes) {
        return target.hasVerifiedMultipart()
                && chunkBytes > org.pangrova.generation.api.execution.GenerationMultipart.PART_BYTES;
    }

    /** Bounded private multipart metadata must retain the original ordered write allowance. */
    public void requireMultipartDraft(long chunkBytes, long reservedBytes, long maxSpillBytes) {
        if (!requiresMultipart(chunkBytes)
                || ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority).isEmpty()
                || chunkBytes <= 0 || chunkBytes > MAX_CHUNK_BYTES || reservedBytes < chunkBytes
                || reservedBytes > maxWriteBytes || reservedBytes > maxSpillBytes) {
            throw invalid("Multipart draft exceeds its frozen versioned chunk or aggregate allowance");
        }
    }

    /** Projects only the expected typed identity of an already issued multipart target. */
    public ExactObjectRevision multipartRevision(String uri, String originalVersion, long sizeBytes) {
        var provider = ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority).orElseThrow();
        if (authority.getExactRevisionScopeSha256().size() != 32 || !ownsObject(uri)) {
            throw invalid("Multipart readback differs from its frozen versioned storage scope");
        }
        return new ExactObjectRevision(provider,
                HexFormat.of().formatHex(authority.getExactRevisionScopeSha256().toByteArray()),
                absoluteStorageUri(uri).getRawPath().substring(1), originalVersion, sizeBytes);
    }

    /** One successful work page commits exactly one complete ordinal-dense cohort, never a partial report. */
    public void requireOutputs(String workUnitId, List<GenerationOutput> outputs) {
        if (outputs.isEmpty() || outputs.size() > MAX_CHUNKS_PER_PAGE) {
            throw invalid("Ordered tabular output cohort exceeds its count bound or is empty");
        }
        var ids = new HashSet<String>();
        var uris = new HashSet<String>();
        for (int ordinal = 0; ordinal < outputs.size(); ordinal++) {
            var output = outputs.get(ordinal);
            requireChunk(output, workUnitId, ordinal, outputs.size());
            if (output.exactRevision().isPresent() || ArtifactStorageAuthorityContract.isOssCandidate(authority)) {
                requirePersistedRevision(authority, output);
            }
            if (!ids.add(output.objectId()) || !uris.add(output.opaqueUri())
                    || !ownsObject(output.opaqueUri())
                    || !target.getEncryptionKeyRef().equals(output.encryptionKeyRef())
                    || authority.getRequireS3Version() != !output.s3VersionId().isEmpty()) {
                throw invalid("Ordered tabular output differs from exact storage receipt or identity");
            }
        }
    }

    /** Project a report object under the already verified, frozen ordered binding. */
    public GenerationOutput projectReportOutput(org.pangrova.protocol.v2.ArtifactObject object) {
        return GenerationArtifactReportEvidence.output(object,
                ArtifactStorageAuthorityContract.requireQualifiedTypedRevision(authority, object));
    }

    /** Canonical chunk shape shared by publication and manifest readers. */
    public static void requireChunk(GenerationOutput output, String workUnitId, int ordinal, int count) {
        if (!output.objectRole().equals("TABULAR_DATA") || output.scope() != GenerationOutputScope.WORK_UNIT
                || !output.sourceObjectId().equals(workUnitId) || output.ordinal() != ordinal
                || ordinal < 0 || ordinal >= MAX_CHUNKS_PER_PAGE || output.sizeBytes() > MAX_CHUNK_BYTES
                || (output.rowCount() == 0 && count != 1)) {
            throw invalid("Invalid ordered tabular work-unit chunk shape");
        }
    }

    /** Full persisted TaskReport evidence, including outer attempt and resource metadata, is bounded. */
    public static void requireReportBytes(int size) {
        if (size <= 0 || size > MAX_PAGE_REPORT_BYTES) {
            throw invalid("Ordered tabular artifact report exceeds its durable metadata budget");
        }
    }

    /**
     * Both page acceptance and publication check the exact original report, not a reconstructed
     * output list. A missing/truncated/substituted chunk cannot be made into a new manifest.
     */
    public GenerationArtifactReportEvidence.VerifiedReport requireReportEvidence(byte[] bytes, String reportSha256,
            GenerationArtifactReportEvidence.Identity expected, List<GenerationOutput> outputs) {
        var verified = verifiedReport(bytes, reportSha256, expected);
        var admitted = verified.outputs().stream()
                .map(this::persistedReceipt).toList();
        if (!admitted.equals(outputs)) {
            throw invalid("Ordered tabular artifact cohort differs from its original durable report and scope");
        }
        return verified;
    }

    /** Admission derives a receipt once from original write evidence and the frozen deployment. */
    public List<GenerationOutput> admitReportEvidence(byte[] bytes, String reportSha256,
            GenerationArtifactReportEvidence.Identity expected, List<GenerationOutput> outputs) {
        var reported = verifiedReport(bytes, reportSha256, expected).outputs();
        if (!reported.equals(outputs)) {
            throw invalid("Ordered tabular artifact cohort differs from its original durable report");
        }
        return reported.stream().map(this::persistedReceipt).toList();
    }

    /** Verifies a restored output against the exact storage authority originally persisted for the export. */
    public static void requireStoredRevision(byte[] storedAuthority, GenerationOutput output) {
        try {
            requirePersistedRevision(ArtifactStorageAuthority.parseFrom(storedAuthority), output);
        } catch (com.google.protobuf.InvalidProtocolBufferException invalidAuthority) {
            throw new IllegalArgumentException("Invalid persisted tabular storage authority", invalidAuthority);
        }
    }

    /** Verify the exact receipt against its frozen provider and generation scope. */
    public static void requirePersistedRevision(ArtifactStorageAuthority authority, GenerationOutput output) {
        var provider = ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority);
        if (authority.getExactRevisionScopeSha256().isEmpty()) {
            if (output.exactRevision().isPresent()) {
                throw invalid("Historical storage authority cannot adopt a new revision proof");
            }
            return;
        }
        if (output.exactRevision().isEmpty()
                || !provider.filter(output.exactRevision().orElseThrow().provider()::equals).isPresent()
                || !output.exactRevision().orElseThrow().scopeSha256().equals(
                        HexFormat.of().formatHex(authority.getExactRevisionScopeSha256().toByteArray()))) {
            throw invalid("Persisted artifact revision differs from its immutable authority");
        }
    }

    private GenerationOutput persistedReceipt(GenerationOutput output) {
        if (output.exactRevision().isPresent()) {
            requirePersistedRevision(authority, output);
            if (!ownsObject(output.opaqueUri())) throw invalid("Exact artifact receipt escapes its frozen root");
            return output;
        }
        if (authority.getExactRevisionScopeSha256().isEmpty()) {
            return output;
        }
        if (!authority.getRequireS3Version() || output.s3VersionId().isEmpty() || !ownsObject(output.opaqueUri())) {
            throw invalid("Exact artifact receipt lacks its qualified storage write");
        }
        String key = absoluteStorageUri(output.opaqueUri()).getRawPath().substring(1);
        return output.withExactRevision(new ExactObjectRevision(StorageType.S3,
                HexFormat.of().formatHex(authority.getExactRevisionScopeSha256().toByteArray()), key,
                output.s3VersionId(), output.sizeBytes()));
    }

    private GenerationArtifactReportEvidence.VerifiedReport verifiedReport(byte[] bytes, String reportSha256,
            GenerationArtifactReportEvidence.Identity expected) {
        requireReportBytes(bytes.length);
        var verified = GenerationArtifactReportEvidence.verifyOrderedReportWithAuthority(
                bytes, reportSha256, expected, authority);
        requireReportSchema(verified.tabularOutputSchemaSha256());
        requireReportLogicalTypes(verified.tabularOutputLogicalTypesSha256());
        // A full schema receipt must match the original declaration before the
        // durable winning page is accepted. Publication still independently checks
        // the representative page coordinates and common schema digest coverage.
        verified.wireSchema().filter(TabularWireSchema::hasIpc)
                .ifPresent(schema -> requireWireSchemaSource(schema, true));
        var reported = verified.outputs();
        requireOutputs(expected.pageId(), reported);
        long totalBytes = reported.stream().mapToLong(GenerationOutput::sizeBytes).reduce(0L, Math::addExact);
        if (verified.spillBytes() < totalBytes || verified.objectStoreWriteBytes() < totalBytes) {
            throw invalid("Ordered tabular durable receipt exceeds its reported transfer/spill evidence");
        }
        return verified;
    }

    /** The Native receipt attests the exact projected schema, not just an Arrow format signature. */
    public void requireReportSchema(org.pangrova.protocol.v2.ArtifactWorkReport work) {
        requireReportSchema(HexFormat.of().formatHex(work.getTabularOutputSchemaSha256().toByteArray()));
        requireReportLogicalTypes(HexFormat.of().formatHex(work.getTabularOutputLogicalTypesSha256().toByteArray()));
    }

    private void requireReportSchema(String actualSha256) {
        if (!Sha256Digests.equalSha256(actualSha256,
                Sha256Digests.sha256Hex(target.getTabularOutputSchema().toByteArray()))) {
            throw invalid("Ordered tabular report physical schema differs from its frozen output");
        }
    }

    private void requireReportLogicalTypes(String reported) {
        var logical = org.pangrova.protocol.type.TabularVectorSchemaContract.commitment(
                target.getTabularOutputSchema(), target.getTabularOutputLogicalTypesList());
        if (!java.security.MessageDigest.isEqual(logical.toByteArray(), HexFormat.of().parseHex(reported))) {
            throw invalid("Ordered tabular report lacks its exact validated VECTOR logical schema");
        }
    }

    private boolean ownsObject(String uri) {
        URI root = absoluteStorageUri(authority.getRootUri());
        URI child = absoluteStorageUri(uri);
        String prefix = root.getPath().replaceAll("/+$", "") + "/";
        return root.getScheme().equals(child.getScheme()) && Objects.equals(root.getAuthority(), child.getAuthority())
                && child.getPath().startsWith(prefix) && child.getPath().length() > prefix.length();
    }

    private static URI absoluteStorageUri(String raw) {
        if (raw.isBlank() || raw.indexOf('%') >= 0 || raw.indexOf('\\') >= 0) {
            throw invalid("Ordered tabular output storage URI is ambiguous");
        }
        URI uri = URI.create(raw.startsWith("/") ? "file:" + raw : raw);
        if (!normalizedAbsolutePath(uri) || !supportedBackend(uri)) {
            throw invalid("Ordered tabular output storage URI is unsupported or ambiguous");
        }
        return uri;
    }

    private static boolean normalizedAbsolutePath(URI uri) {
        return uri.getPath() != null && uri.getPath().startsWith("/")
                && uri.normalize().equals(uri) && !uri.getRawPath().contains("//")
                && uri.getUserInfo() == null && uri.getQuery() == null && uri.getFragment() == null;
    }

    private static boolean supportedBackend(URI uri) {
        if ("s3".equals(uri.getScheme()) || "oss".equals(uri.getScheme())) {
            return uri.getHost() != null && uri.getPort() == -1;
        }
        return "file".equals(uri.getScheme()) && uri.getAuthority() == null;
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }
}
