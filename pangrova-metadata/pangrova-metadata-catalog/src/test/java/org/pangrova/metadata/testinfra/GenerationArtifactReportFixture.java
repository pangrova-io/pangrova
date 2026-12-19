package org.pangrova.metadata.testinfra;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPageCompletion;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactWorkReport;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.ResourceUsage;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;

/** Ordinary canonical metadata fixtures; these reports never attest actual Native or object-store IO. */
public final class GenerationArtifactReportFixture {
    private GenerationArtifactReportFixture() {}

    public static GenerationPageCompletion completion(GenerationJob job, GenerationLease lease,
            List<GenerationOutput> outputs, Instant now) {
        return completion(job, lease, outputs, now, false);
    }

    static GenerationPageCompletion indexCompletion(GenerationJob job, GenerationLease lease,
            List<GenerationOutput> outputs, Instant now) {
        return completion(job, lease, outputs, now, true);
    }

    private static GenerationPageCompletion completion(GenerationJob job, GenerationLease lease,
            List<GenerationOutput> outputs, Instant now, boolean versionedIndex) {
        var owner = GenerationExecutionOwner.from(lease.executionAnchor());
        byte[] bytes = report(job, lease, outputs, versionedIndex);
        return new GenerationPageCompletion(job.tenantId(), job.jobId(), lease.pageId(), lease.fencingToken(),
                lease.ownerEpoch(), bytes, Sha256Digests.sha256Hex(bytes), outputs, now, owner);
    }

    public static byte[] report(GenerationJob job, GenerationLease lease, List<GenerationOutput> outputs) {
        return report(job, lease, outputs, false);
    }

    private static byte[] report(GenerationJob job, GenerationLease lease, List<GenerationOutput> outputs,
            boolean versionedIndex) {
        var owner = GenerationExecutionOwner.from(lease.executionAnchor());
        String execution = new GenerationJobKey(job.tenantId(), job.jobId()).executionId();
        var work = ArtifactWorkReport.newBuilder().setJobId(execution).setPageId(lease.pageId())
                .setFencingToken(lease.fencingToken()).setSourceId(job.sourceId())
                .setSourceSnapshot(job.sourceSnapshot()).setStagingGeneration(job.stagingGeneration());
        outputs.forEach(output -> {
            var object = ArtifactObject.newBuilder().setObjectId(output.objectId())
                    .setOpaqueUri(output.opaqueUri()).setObjectRole(output.objectRole())
                    .setSourceObjectId(output.sourceObjectId()).setOrdinal(output.ordinal()).setScope(scope(output))
                    .setSizeBytes(output.sizeBytes()).setRowCount(output.rowCount())
                    .setChecksum(checksum(HexFormat.of().parseHex(output.checksumSha256())))
                    .setEncryptionKeyRef(output.encryptionKeyRef());
            if (versionedIndex) {
                var receipt = output.exactRevision().orElseThrow();
                object.setExactRevision(org.pangrova.protocol.storage.ObjectRevisionCodec.encode(receipt))
                        .setS3VersionId(output.s3VersionId());
            } else if (output.exactRevision().isPresent() || !output.s3VersionId().isEmpty()) {
                throw new IllegalArgumentException("Metadata fixture cannot attest an original provider receipt");
            }
            work.addOutputs(object);
        });
        long total = outputs.stream().mapToLong(GenerationOutput::sizeBytes).reduce(0L, Math::addExact);
        work.setUsage(ResourceUsage.newBuilder().setSpillBytes(total).setObjectStoreWriteBytes(total));
        work.setReportChecksum(checksum(Sha256Digests.sha256().digest(work.build().toByteArray())));
        return TaskReport.newBuilder().setState(TaskState.TASK_STATE_FINISHED)
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(execution).setStageId(lease.stageId())
                        .setPartitionId(lease.partitionId()).setAttemptId(lease.attemptId())
                        .setFencingToken(lease.fencingToken()).setControlEpoch(lease.ownerEpoch())
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken())))
                .setArtifactWork(work).build().toByteArray();
    }

    private static ArtifactObjectScope scope(GenerationOutput output) {
        return switch (output.scope()) {
            case SOURCE_OBJECT -> ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT;
            case WORK_UNIT -> ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT;
            case GENERATION -> ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_GENERATION;
        };
    }

    private static Checksum checksum(byte[] digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest)).build();
    }
}
