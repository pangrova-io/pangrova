package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.IcebergWriteTaskContract.Head;
import org.pangrova.protocol.catalog.MaterializationTaskContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.QualifiedMaterializationRead;

import java.util.HexFormat;

/** Published with the selected sink, then matched to the exact submitted task before lending the source. */
final class MaterializationReadMarker {
    private MaterializationReadMarker() {}

    static QualifiedMaterializationRead create(SubmitTaskRequest submission, Head head) {
        var digest = ByteString.copyFrom(HexFormat.of().parseHex(head.metadataSha256()));
        if (digest.equals(ByteString.copyFrom(new byte[32]))) {
            throw new IllegalArgumentException("Missing materialization output metadata digest");
        }
        return selected(submission).setTargetMetadataSha256(digest).build();
    }

    static void require(SubmitTaskRequest submission, QualifiedMaterializationRead bound) {
        if (!selected(submission).setTargetMetadataSha256(bound.getTargetMetadataSha256()).build().equals(bound)
                || bound.getTargetMetadataSha256().size() != 32) {
            throw new SecurityException("Materialization input differs from its bound output");
        }
    }

    private static QualifiedMaterializationRead.Builder selected(SubmitTaskRequest submission) {
        var request = submission.taskRequest();
        var seal = MaterializationTaskContract.require(request, submission.taskApproval());
        var output = request.getExecutionOptions().getWrite().getOutputBinding();
        var marker=QualifiedMaterializationRead.newBuilder()
                .setTaskSha256(seal.getCanonicalRequestChecksum().getDigest())
                .setApprovalSha256(ProtocolChecksums.sha256(submission.taskApproval()).getDigest())
                .setOutputBindingSha256(ProtocolChecksums.sha256(output.toByteString()).getDigest());
        if (submission.taskApproval().startsWith(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER)) {
            var selected=org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.selected(request,submission.taskApproval());
            marker.setEmptySourceDeclarationSha256(selected.emptyProof());
        } else if(submission.taskApproval().startsWith(org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.MARKER)){
            marker.setIntervalInputRosterSha256(org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.rosterDigest(request));
        } else if (request.getSplitsCount() == 0) {
            marker.setSourceSnapshotId(MaterializationTaskContract.dependencySnapshot(request, submission.taskApproval()))
                    .setNativeInputRosterSha256(MaterializationTaskContract.emptyDependencyRoster(request, submission.taskApproval()));
        } else {
            var source=request.getSplits(0);
            marker.setSourceSnapshotId(source.getFileDetail().getIceberg().getSnapshotId())
                    .setSourceScopeSha256(source.getExactSourceRevision().getScopeSha256());
            if(MaterializationTaskContract.isNativeApproval(submission.taskApproval())){
                marker.setNativeInputRosterSha256(MaterializationTaskContract.nativeRosterDigest(request));
            }
        }
        return marker;
    }
}
