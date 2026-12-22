package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.RetainedBlobReadContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.RetainedBlobResultProof;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.v2.RetainedBlobReadDetail;
import org.pangrova.protocol.v2.TaskRequest;

import java.security.MessageDigest;

/** Read-only retained Blob admission proof on the existing mTLS task transport. */
public final class RetainedBlobResultProofWire {
    private RetainedBlobResultProofWire() {}

    /** Binds the frozen physical selection to the actual task, with no provider credentials or payload bytes. */
    public static TaskFileCustodyRequest request(TaskRequest original, RetainedBlobReadDetail detail) {
        var manifest = detail.getDatasetManifestSha256();
        var source = detail.getSelection().getAcceptedSnapshot();
        if (!RetainedBlobReadContract.requireSelectedTask(original, manifest, source.getCatalog()).equals(detail)) {
            throw new IllegalArgumentException("Expected the original retained Blob result task");
        }
        return require(TaskFileCustodyRequest.newBuilder().setRole(TaskFileCustodyRequest.Role.RETAINED_BLOB_RESULT)
                .setTaskId(original.getAttempt().getTaskId()).setOriginalSealSha256(taskSealSha256(original))
                .setProveRetainedBlobResult(facts(detail)).build());
    }

    /** Digest of the original network task seal, before attaching any Worker-local binding. */
    public static ByteString taskSealSha256(TaskRequest original) {
        return ProtocolChecksums.sha256(CanonicalTaskAdmissionSeals.create(original).toByteArray()).getDigest();
    }

    /** Canonical facts carried by this read-only exchange; only the held owner can independently confirm them. */
    public static RetainedBlobResultProof facts(RetainedBlobReadDetail detail) {
        var original = detail.getSelection().getAcceptedSnapshot();
        return RetainedBlobResultProof.newBuilder()
                .setDetailSha256(ProtocolChecksums.sha256(detail.toByteArray()).getDigest())
                .setDatasetManifestSha256(detail.getDatasetManifestSha256())
                .setSourceManifestSha256(original.getManifestSha256().getDigest())
                .setExactRevisionScopeSha256(original.getExactRevisionScopeSha256()).build();
    }

    /** No file or event operation can share a proof request. */
    public static TaskFileCustodyRequest require(TaskFileCustodyRequest request) {
        if (request.getRole() != TaskFileCustodyRequest.Role.RETAINED_BLOB_RESULT
                || !request.hasProveRetainedBlobResult() || !request.getUnknownFields().asMap().isEmpty()
                || request.getTaskId().isBlank() || request.getTaskId().length() > 1024
                || request.getOriginalSealSha256().size() != 32 || request.getDataOrdinal() != 0
                || request.getFileBytes() != 0 || !request.getFileSha256().isEmpty()
                || request.hasRealtimeEventFragment() || !request.getEventReservationId().isEmpty()
                || !validFacts(request.getProveRetainedBlobResult())) {
            throw new IllegalArgumentException("Expected one exact read-only retained Blob proof");
        }
        return request;
    }

    /** Called by the existing owner, using independently retained task and source facts. */
    public static TaskFileCustodyReply reply(TaskFileCustodyRequest request, RetainedBlobResultProof verified) {
        require(request);
        if (!same(verified, request.getProveRetainedBlobResult())) {
            throw new IllegalArgumentException("Held Blob result differs from the original proof request");
        }
        return TaskFileCustodyReply.newBuilder()
                .setRequestSha256(ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                .setRetainedBlobResult(verified).build();
    }

    /** Verify correlation with this invocation; an ordinary file or event reply cannot confirm a retained read. */
    public static RetainedBlobResultProof requireReply(TaskFileCustodyRequest request, TaskFileCustodyReply reply) {
        require(request);
        if (!reply.hasRetainedBlobResult() || !reply.getUnknownFields().asMap().isEmpty()
                || !sameDigest(reply.getRequestSha256(), ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                || !same(reply.getRetainedBlobResult(), request.getProveRetainedBlobResult())) {
            throw new IllegalArgumentException("Retained Blob read proof differs from its sealed request");
        }
        return reply.getRetainedBlobResult();
    }

    private static boolean validFacts(RetainedBlobResultProof proof) {
        return proof != null && proof.getUnknownFields().asMap().isEmpty()
                && proof.getDetailSha256().size() == 32 && proof.getDatasetManifestSha256().size() == 32
                && proof.getSourceManifestSha256().size() == 32 && proof.getExactRevisionScopeSha256().size() == 32;
    }

    private static boolean same(RetainedBlobResultProof actual, RetainedBlobResultProof expected) {
        return validFacts(actual) && sameDigest(actual.getDetailSha256(), expected.getDetailSha256())
                && sameDigest(actual.getDatasetManifestSha256(), expected.getDatasetManifestSha256())
                && sameDigest(actual.getSourceManifestSha256(), expected.getSourceManifestSha256())
                && sameDigest(actual.getExactRevisionScopeSha256(), expected.getExactRevisionScopeSha256());
    }

    private static boolean sameDigest(ByteString actual, ByteString expected) {
        return actual.size() == 32 && expected.size() == 32
                && MessageDigest.isEqual(actual.toByteArray(), expected.toByteArray());
    }
}
