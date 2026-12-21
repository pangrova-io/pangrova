package org.pangrova.generation.codec.format;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.enums.GenerationOutputScope;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.storage.NativeIndexOutputStorageContract;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.security.MessageDigest;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;

/** Replays original canonical page evidence, independently of an artifact format or storage provider. */
public final class GenerationArtifactReportEvidence {
    public static final int MAX_REPORT_BYTES = TaskStatusReport.MAX_CANONICAL_BYTES;

    private GenerationArtifactReportEvidence() {}

    /** Exact durable execution, selected source and attempt owner. */
    public record Identity(String executionId, String pageId, String generation, String sourceId,
                           String sourceSnapshot, long fence, long ownerEpoch, GenerationExecutionOwner owner) {}

    /** Verified metadata, not a storage receipt or an authorization to reclaim objects. */
    public record VerifiedReport(int stageId, int partitionId, int attemptId, String tabularOutputSchemaSha256,
                                 java.util.Optional<TabularWireSchema> wireSchema, long spillBytes,
                                 long objectStoreWriteBytes, List<GenerationOutput> outputs) {
        public VerifiedReport {
            outputs = List.copyOf(outputs);
        }

        /** Matches the actual persisted page allocation and winning attempt. */
        public void requirePageCoordinates(int expectedStage, int expectedPartition, int expectedAttempt) {
            if (stageId != expectedStage || partitionId != expectedPartition || attemptId != expectedAttempt) {
                throw invalid("Artifact report differs from its exact durable page coordinates");
            }
        }

        /** Non-tabular roles have fixed ordinals. Compare the projection in that canonical order. */
        public void requireOutputProjection(List<GenerationOutput> persisted) {
            var order = Comparator.comparingInt(GenerationOutput::ordinal);
            if (!outputs.stream().sorted(order).toList().equals(persisted.stream().sorted(order).toList())) {
                throw invalid("Artifact output projection differs from its original durable report");
            }
        }
    }

    /** Checks original bytes, report digest and immutable execution/source identity. */
    public static VerifiedReport verify(byte[] bytes, String reportSha256, Identity expected) {
        return verify(bytes, reportSha256, expected, GenerationArtifactReportEvidence::output);
    }

    /**
     * Replay versioned index receipts using the immutable original stage output and the
     * original report owner, never the current object version or a replacement attempt.
     */
    public static VerifiedReport verifyNativeIndexReport(byte[] bytes, String reportSha256,
            Identity expected, ArtifactWriteBinding frozenOutput) {
        if (!frozenOutput.getGeneration().equals(expected.generation())
                || !frozenOutput.getSourceId().equals(expected.sourceId())
                || !frozenOutput.getSourceSnapshot().equals(expected.sourceSnapshot())) {
            throw invalid("Native index original output differs from its durable source");
        }
        VerifiedReport report = verify(bytes, reportSha256, expected, object -> output(object,
                java.util.Optional.of(NativeIndexOutputStorageContract.requireReceiptForPage(
                        frozenOutput, expected.pageId(), expected.fence(), object))));
        if (report.outputs().isEmpty()) {
            throw invalid("Native index report has no original immutable output");
        }
        return report;
    }

    public static boolean requiresVersionedIndexOutput(String artifactType) {
        return org.pangrova.generation.api.constants.GenerationOutputTypeIds.TEXT_INDEX.equals(artifactType)
                || org.pangrova.generation.api.constants.GenerationOutputTypeIds.VECTOR_INDEX.equals(artifactType);
    }

    /** Persisted page acceptance and final publication use the same authority and projection. */
    public static VerifiedReport verifyStoredIndexOutput(byte[] bytes, String reportSha256, Identity expected,
            String artifactId, String artifactType, byte[] originalStageBindings) {
        if (!requiresVersionedIndexOutput(artifactType)) {
            throw invalid("Stored output is not an exact Native index build");
        }
        try {
            var targets = org.pangrova.protocol.v2.OperatorBindingSet.parseFrom(originalStageBindings)
                    .getBindingsList().stream().filter(org.pangrova.protocol.v2.OperatorBinding::hasOutputArtifact)
                    .map(org.pangrova.protocol.v2.OperatorBinding::getOutputArtifact).toList();
            if (targets.size() != 1) {
                throw invalid("Stored Native index stage requires one original output");
            }
            var output = targets.get(0);
            if (!artifactId.equals(output.getArtifactId()) || !artifactType.equals(output.getArtifactType())) {
                throw invalid("Stored Native index stage differs from its original job");
            }
            return verifyNativeIndexReport(bytes, reportSha256, expected, output);
        } catch (InvalidProtocolBufferException badBinding) {
            throw invalid("Stored Native index stage binding is malformed");
        }
    }

    /** Replay an ordered report under its frozen storage authority without exposing a wire type to persistence. */
    @org.pangrova.common.api.annotation.Internal
    public static VerifiedReport verifyOrderedReport(byte[] bytes, String reportSha256, Identity expected,
            byte[] storedAuthority) {
        try {
            return verifyOrderedReportWithAuthority(bytes, reportSha256, expected,
                    ArtifactStorageAuthority.parseFrom(storedAuthority));
        } catch (InvalidProtocolBufferException invalidAuthority) {
            throw new IllegalArgumentException("Invalid frozen artifact storage authority", invalidAuthority);
        }
    }

    /** Shared codec-owned projection for the originally admitted ordered output. */
    static VerifiedReport verifyOrderedReportWithAuthority(byte[] bytes, String reportSha256, Identity expected,
            ArtifactStorageAuthority authority) {
        return ArtifactStorageAuthorityContract.isOssCandidate(authority)
                ? verify(bytes, reportSha256, expected, object -> output(object,
                        ArtifactStorageAuthorityContract.requireQualifiedTypedRevision(authority, object)))
                : verify(bytes, reportSha256, expected);
    }

    private static VerifiedReport verify(byte[] bytes, String reportSha256, Identity expected,
            java.util.function.Function<ArtifactObject, GenerationOutput> projection) {
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_REPORT_BYTES) {
            throw invalid("Artifact report exceeds its durable metadata budget");
        }
        if (!Sha256Digests.matchesSha256(bytes, reportSha256)) {
            throw invalid("Artifact durable report checksum differs");
        }
        TaskReport report;
        try {
            report = TaskReport.parseFrom(bytes);
        } catch (InvalidProtocolBufferException invalid) {
            throw invalid("Artifact durable report is not canonical TaskReport evidence");
        }
        requireExactReportIdentity(report, expected);
        var work = report.getArtifactWork();
        requireWorkChecksum(work);
        var attempt = report.getAttempt();
        return new VerifiedReport(attempt.getStageId(), attempt.getPartitionId(), attempt.getAttemptId(),
                HexFormat.of().formatHex(work.getTabularOutputSchemaSha256().toByteArray()),
                TabularWireSchema.from(work), work.getUsage().getSpillBytes(),
                work.getUsage().getObjectStoreWriteBytes(),
                work.getOutputsList().stream().map(projection).toList());
    }

    /** Shared canonical work digest used both at receipt validation and durable replay. */
    public static void requireWorkChecksum(ArtifactWorkReport work) {
        if (work.getReportChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || work.getReportChecksum().getDigest().size() != 32) {
            throw invalid("artifact report checksum is not SHA-256");
        }
        if (!MessageDigest.isEqual(work.getReportChecksum().getDigest().toByteArray(),
                Sha256Digests.sha256().digest(work.toBuilder().clearReportChecksum().build().toByteArray()))) {
            throw invalid("artifact report checksum mismatch");
        }
    }

    /** Restore exactly the original report projection, including any typed provider receipt it carries. */
    public static GenerationOutput output(ArtifactObject object) {
        return output(object, ArtifactStorageAuthorityContract.decodeTypedRevision(object));
    }

    static GenerationOutput output(ArtifactObject object,
            java.util.Optional<org.pangrova.common.file.ExactObjectRevision> exactRevision) {
        if (object.getChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || object.getChecksum().getDigest().size() != 32) {
            throw invalid("Artifact object checksum must be SHA-256");
        }
        GenerationOutputScope scope = switch (object.getScope()) {
            case ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT -> GenerationOutputScope.SOURCE_OBJECT;
            case ARTIFACT_OBJECT_SCOPE_WORK_UNIT -> GenerationOutputScope.WORK_UNIT;
            case ARTIFACT_OBJECT_SCOPE_GENERATION -> GenerationOutputScope.GENERATION;
            default -> throw invalid("Artifact object scope must be explicit");
        };
        return new GenerationOutput(object.getObjectId(), object.getOpaqueUri(), object.getObjectRole(),
                object.getSourceObjectId(), object.getOrdinal(), scope, object.getSizeBytes(), object.getRowCount(),
                HexFormat.of().formatHex(object.getChecksum().getDigest().toByteArray()),
                object.getEncryptionKeyRef(), object.getS3VersionId(),
                exactRevision);
    }

    private static void requireExactReportIdentity(TaskReport report, Identity expected) {
        if (!report.hasAttempt() || !report.getAttempt().hasExecutionOwner() || !report.hasArtifactWork()
                || report.getState() != TaskState.TASK_STATE_FINISHED || report.getArtifactWork().hasError()) {
            throw invalid("Artifact page requires a finished exact owner report");
        }
        var attempt = report.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (!attempt.getQueryOrJobId().equals(expected.executionId())
                || attempt.getFencingToken() != expected.fence() || attempt.getControlEpoch() != expected.ownerEpoch()
                || !owner.getOwnerId().equals(expected.owner().ownerId())
                || !owner.getOwnerIncarnation().equals(expected.owner().ownerIncarnation())
                || owner.getFencingToken() != expected.owner().fencingToken()) {
            throw invalid("Artifact page report differs from its durable attempt owner");
        }
        requireExactWorkIdentity(report.getArtifactWork(), expected);
    }

    private static void requireExactWorkIdentity(ArtifactWorkReport work, Identity expected) {
        if (!work.getJobId().equals(expected.executionId()) || !work.getPageId().equals(expected.pageId())
                || work.getFencingToken() != expected.fence()
                || !work.getStagingGeneration().equals(expected.generation())
                || !work.getSourceId().equals(expected.sourceId())
                || !work.getSourceSnapshot().equals(expected.sourceSnapshot())) {
            throw invalid("Artifact page report differs from its exact pinned source or generation");
        }
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }
}
