package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.RealtimeHistoryReadProof;
import org.pangrova.protocol.http.RealtimeHistoryReadProofRequest;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.LanceRealtimeHistoryReadSelection;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.security.MessageDigest;

/** Bounded original read-owner attestation. No file write permission or storage grant. */
public final class RealtimeHistoryTaskProofWire {
    private RealtimeHistoryTaskProofWire() {}

    public static ByteString selectionSha256(LanceRealtimeHistoryReadSelection selection) {
        return ProtocolChecksums.sha256(selection.toByteArray()).getDigest();
    }

    /** Builds the original bounded history attestation request from its admitted task and selection. */
    public static TaskFileCustodyRequest request(TaskRequest original, LanceRealtimeHistoryReadSelection selection) {
        CanonicalTaskRequests.validateForAdmission(original);
        if (original.getTaskKind() != TaskKind.TASK_KIND_READ || original.getSplitsCount() != 1
                || !original.getSplits(0).hasFileDetail()
                || !original.getSplits(0).getFileDetail().hasLanceRealtimeHistory()
                || !original.getSplits(0).getFileDetail().getLanceRealtimeHistory().equals(selection)) {
            throw new IllegalArgumentException("Expected the original immutable event history task");
        }
        return require(TaskFileCustodyRequest.newBuilder().setRole(TaskFileCustodyRequest.Role.HISTORY_READ)
                .setTaskId(original.getAttempt().getTaskId())
                .setOriginalSealSha256(ProtocolChecksums.sha256(
                        CanonicalTaskAdmissionSeals.create(original).toByteArray()).getDigest())
                .setProveHistoryRead(RealtimeHistoryReadProofRequest.newBuilder()
                        .setSelectionSha256(selectionSha256(selection))
                        .setSourceManifestSha256(original.getSourceManifestSha256())).build());
    }

    /** Requires the canonical read-only history attestation shape. */
    public static TaskFileCustodyRequest require(TaskFileCustodyRequest request) {
        if (request.getRole() != TaskFileCustodyRequest.Role.HISTORY_READ || !request.hasProveHistoryRead()
                || !request.getUnknownFields().asMap().isEmpty()
                || !request.getProveHistoryRead().getUnknownFields().asMap().isEmpty()
                || request.getTaskId().isBlank() || request.getOriginalSealSha256().size() != 32
                || request.getFileBytes() != 0 || !request.getFileSha256().isEmpty()
                || request.getDataOrdinal() != 0 || request.hasRealtimeEventFragment()
                || !request.getEventReservationId().isEmpty()
                || request.getProveHistoryRead().getSelectionSha256().size() != 32
                || request.getProveHistoryRead().getSourceManifestSha256().size() != 32) {
            throw new IllegalArgumentException("Expected an original read-only Dataset attestation");
        }
        return request;
    }

    /** Only the original owner supplies the independently verified selection and manifest digests. */
    public static TaskFileCustodyReply reply(TaskFileCustodyRequest request, ByteString selection,
            ByteString manifest) {
        require(request);
        if (!same(selection, request.getProveHistoryRead().getSelectionSha256())
                || !same(manifest, request.getProveHistoryRead().getSourceManifestSha256())) {
            throw new IllegalArgumentException("Actual retained history source differs from its original request");
        }
        return TaskFileCustodyReply.newBuilder().setRequestSha256(
                ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                .setHistoryRead(RealtimeHistoryReadProof.newBuilder()
                        .setSelectionSha256(selection).setSourceManifestSha256(manifest)).build();
    }

    /** Checks the original reply identity and returns its immutable source manifest digest. */
    public static ByteString requireReply(TaskFileCustodyRequest request, TaskFileCustodyReply response) {
        require(request);
        if (!response.hasHistoryRead() || !response.getUnknownFields().asMap().isEmpty()
                || !response.getHistoryRead().getUnknownFields().asMap().isEmpty()
                || !same(response.getRequestSha256(), ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                || !same(response.getHistoryRead().getSelectionSha256(),
                        request.getProveHistoryRead().getSelectionSha256())
                || !same(response.getHistoryRead().getSourceManifestSha256(),
                        request.getProveHistoryRead().getSourceManifestSha256())) {
            throw new IllegalArgumentException("Retained history proof differs from its original request");
        }
        return response.getHistoryRead().getSourceManifestSha256();
    }

    private static boolean same(ByteString a, ByteString b) {
        return a.size() == 32 && b.size() == 32 && MessageDigest.isEqual(a.toByteArray(), b.toByteArray());
    }
}
