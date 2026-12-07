package org.pangrova.generation.execution.validation;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.Plan;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.RowLocatorContractValidator;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Validates durable artifact metadata against the canonical v2 protocol contract. */
@org.pangrova.common.api.annotation.Internal
public final class GenerationDispatchProtocolValidator {

    private GenerationDispatchProtocolValidator() {}

    /** Validates the actual immutable output identity against its durable job. */
    public static void validateTemplateIdentity(
            GenerationJob job, ArtifactWriteBinding output) {
        if (!templateIdentityMatches(job, output)) {
            throw new IllegalArgumentException(
                    "artifact binding template differs from durable job identity");
        }
        if (output.hasRowLocator()) {
            RowLocatorContractValidator.validate(output.getRowLocator());
        }
    }

    private static boolean templateIdentityMatches(
            GenerationJob job, ArtifactWriteBinding output) {
        return coreIdentityMatches(job, output)
                && output.getEncryptionKeyRef().equals(job.encryptionKeyRef())
                && formatMatches(job, output)
                && (output.hasRowLocator() != job.artifactType().equals(
                        org.pangrova.generation.api.constants.GenerationOutputTypeIds.TABULAR_EXPORT))
                && outputStateIsUnbound(output)
                && output.getExecutionKind() == protocolExecutionKind(job)
                && output.getEmptyPartitionPolicy() == protocolEmptyPolicy(job)
                && dependenciesMatch(job, output);
    }

    private static boolean coreIdentityMatches(
            GenerationJob job, ArtifactWriteBinding output) {
        return output.getArtifactId().equals(job.artifactId())
                && output.getArtifactType().equals(job.artifactType())
                && output.getGeneration().equals(job.stagingGeneration())
                && output.getSourceId().equals(job.sourceId())
                && output.getSourceSnapshot().equals(job.sourceSnapshot())
                && output.getStagingUri().equals(job.stagingUri());
    }

    private static boolean outputStateIsUnbound(ArtifactWriteBinding output) {
        return output.getExpectedSourceObjectIdsCount() == 0
                && output.getPublicationFencingToken() == 0
                && output.getIdempotencyKey().isEmpty()
                && output.getWorkUnitId().isEmpty()
                && output.getWorkKind() == ArtifactWorkKind.ARTIFACT_WORK_KIND_UNSPECIFIED
                && output.getOutputScopeId().isEmpty();
    }

    private static boolean formatMatches(
            GenerationJob job, ArtifactWriteBinding output) {
        return output.hasFormat()
                && output.getFormat().getFormatId().equals(job.formatId())
                && output.getFormat().getMajorVersion() == job.formatMajor()
                && output.getFormat().getMinorVersion() == job.formatMinor()
                && HexFormat.of().formatHex(
                        output.getFormat().getSchemaSha256().toByteArray())
                        .equalsIgnoreCase(job.schemaSha256())
                && output.getFormat().getWriterBuildId().equals(job.writerBuildId());
    }

    private static boolean dependenciesMatch(
            GenerationJob job, ArtifactWriteBinding output) {
        if (output.getDependenciesCount() != job.dependencySet().dependencies().size()
                || !output.hasDependencySetChecksum()
                || !output.getDependencySetChecksum().equals(
                        checksumFromHex(job.dependencySet().sha256()))) {
            return false;
        }
        for (int index = 0; index < output.getDependenciesCount(); index++) {
            var actual = output.getDependencies(index);
            var expected = job.dependencySet().dependencies().get(index);
            if (!actual.getKind().equals(expected.kind())
                    || !actual.getId().equals(expected.id())
                    || !actual.getVersion().equals(expected.version())) {
                return false;
            }
        }
        return true;
    }

    private static Checksum checksumFromHex(String hexadecimal) {
        return Checksum.newBuilder()
                .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(hexadecimal)))
                .build();
    }

    private static org.pangrova.protocol.v2.ArtifactExecutionKind protocolExecutionKind(
            GenerationJob job) {
        return switch (job.executionKind()) {
            case BUILD -> org.pangrova.protocol.v2.ArtifactExecutionKind
                    .ARTIFACT_EXECUTION_KIND_BUILD;
            case EXPORT -> org.pangrova.protocol.v2.ArtifactExecutionKind
                    .ARTIFACT_EXECUTION_KIND_EXPORT;
        };
    }

    private static org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy protocolEmptyPolicy(
            GenerationJob job) {
        return switch (job.emptyPartitionPolicy()) {
            case FORBID -> org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                    .ARTIFACT_EMPTY_PARTITION_POLICY_FORBID;
            case ALLOW_ZERO_ROWS -> org.pangrova.protocol.v2.ArtifactEmptyPartitionPolicy
                    .ARTIFACT_EMPTY_PARTITION_POLICY_ALLOW_ZERO_ROWS;
        };
    }

    /** Validates only the canonical executable stage bytes, never SQL reconstructed during replay. */
    public static void validatePlan(byte[] planBytes) {
        try {
            Plan plan = org.pangrova.protocol.substrait.SubstraitPlanCodec.parse(planBytes);
            if (!plan.getUnknownFields().asMap().isEmpty()
                    || plan.getRelationsCount() != 1) {
                throw new IllegalArgumentException(
                        "artifact plan is not a single canonical root");
            }
            SubstraitProtocolVersion.validate(plan);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("artifact Substrait plan is malformed", e);
        }
    }

    /** Requires every exact persisted source allocation to match the executable storage contract. */
    public static List<DataSplit> parseSplits(
            GenerationJob job, List<GenerationSplit> stored, List<String> stageSourceKeys) {
        var sources = committedSources(job);
        Set<String> stageSources = Set.copyOf(stageSourceKeys);
        if (sources.size() > 1 && !sources.keySet().containsAll(stageSources)) {
            throw new IllegalArgumentException("Ordered tabular stage differs from its committed source vector");
        }
        var result = new ArrayList<DataSplit>(stored.size());
        var splitIds = new HashSet<String>();
        for (GenerationSplit durable : stored) {
            try {
                DataSplit split = DataSplit.parseFrom(durable.canonicalSplitBytes());
                validateSplitIdentity(sources, stageSources, durable, split);
                DataSplitProtoCodec.fileDetail(split);
                if (!splitIds.add(split.getSplitId())) {
                    throw new IllegalArgumentException("Duplicate durable canonical split identity");
                }
                result.add(split);
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalArgumentException(
                        "durable canonical split is malformed", e);
            }
        }
        return List.copyOf(result);
    }

    private static Map<String, String> committedSources(GenerationJob job) {
        if (job.artifactType().equals(org.pangrova.generation.api.constants.GenerationOutputTypeIds.TABULAR_EXPORT)
                && job.executionKind() == org.pangrova.generation.api.enums.GenerationExecutionKind.EXPORT) {
            var inputs = job.dependencySet().tabularInputs();
            if (inputs.isPresent()) return inputs.orElseThrow().snapshots();
        }
        return Map.of(job.sourceId(), job.sourceSnapshot());
    }

    private static void validateSplitIdentity(Map<String, String> sources, Set<String> stageSources,
            GenerationSplit durable, DataSplit split) {
        if (!split.getUnknownFields().asMap().isEmpty()
                || split.getSplitId().isBlank()
                || split.getConnectorId().isBlank()
                || !split.getSourceSnapshot().equals(sources.get(split.getSourceId()))
                || (sources.size() > 1 && !stageSources.contains(split.getSourceId()))
                || split.getOpaqueLocation().isBlank()
                || !split.getDataObjectId().equals(durable.dataObjectId())) {
            throw new IllegalArgumentException(
                    "durable canonical split identity is incomplete or mismatched");
        }
    }

}
