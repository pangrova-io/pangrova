package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.generation.GeneratedInputWitnessArtifacts;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.GeneratedInputWitnessProof;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.http.TaskFileCustodyRequest;
import org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail;
import org.pangrova.protocol.v2.TaskRequest;

/** Original read-only generated witness confirmation on the established private mTLS task channel. */
public final class GeneratedInputWitnessProofWire {
    private GeneratedInputWitnessProofWire() {}

    /** Derive only the original task and digest facts; no credential, URI or payload is returned. */
    public static TaskFileCustodyRequest request(TaskRequest original, GeneratedInputWitnessReadDetail detail) {
        if (!GeneratedInputWitnessReadContract.directLeaf(original.getSubstraitPlan())
                .filter(detail::equals).isPresent()) {
            throw new IllegalArgumentException("Missing original generated witness read task");
        }
        return require(TaskFileCustodyRequest.newBuilder()
                .setRole(TaskFileCustodyRequest.Role.GENERATED_INPUT_WITNESS_READ)
                .setTaskId(original.getAttempt().getTaskId())
                .setOriginalSealSha256(RetainedBlobResultProofWire.taskSealSha256(original))
                .setProveGeneratedInputWitness(facts(detail)).build());
    }

    /** The owner independently verifies these facts from its entered retained task. */
    public static GeneratedInputWitnessProof facts(GeneratedInputWitnessReadDetail detail) {
        GeneratedInputWitnessReadContract.requireDetail(detail);
        var artifact = detail.getArtifact();
        return GeneratedInputWitnessProof.newBuilder()
                .setDetailSha256(ProtocolChecksums.sha256(detail.toByteArray()).getDigest())
                .setArtifactBindingSha256(artifact.getBindingChecksum().getDigest())
                .setGenerationManifestSha256(artifact.getManifestChecksum().getDigest())
                .setRowCount(detail.getRowCount()).setObjectReadBytes(detail.getObjectReadBytes()).build();
    }

    /** A read-only proof cannot request a PUT, a file slot, a provider acknowledgement or an event. */
    public static TaskFileCustodyRequest require(TaskFileCustodyRequest request) {
        if (request.getRole() != TaskFileCustodyRequest.Role.GENERATED_INPUT_WITNESS_READ
                || !request.hasProveGeneratedInputWitness() || !request.getUnknownFields().asMap().isEmpty()
                || request.getTaskId().isBlank() || request.getTaskId().length() > 1024
                || request.getOriginalSealSha256().size() != 32 || request.getDataOrdinal() != 0
                || request.getFileBytes() != 0 || !request.getFileSha256().isEmpty()
                || request.hasRealtimeEventFragment() || !request.getEventReservationId().isEmpty()
                || !valid(request.getProveGeneratedInputWitness())) {
            throw new IllegalArgumentException("Expected one exact original generated witness read-only proof");
        }
        return request;
    }

    /** Correlate the verified owner response with this exact task and original artifact. */
    public static TaskFileCustodyReply reply(TaskFileCustodyRequest request, GeneratedInputWitnessProof verified) {
        require(request);
        if (!request.getProveGeneratedInputWitness().equals(verified)) {
            throw new IllegalArgumentException("Held generated witness proof differs from the original request");
        }
        return TaskFileCustodyReply.newBuilder().setRequestSha256(ProtocolChecksums.sha256(request.toByteArray())
                .getDigest()).setGeneratedInputWitness(verified).build();
    }

    /** Reject any foreign invocation or non-read proof response. */
    public static GeneratedInputWitnessProof requireReply(TaskFileCustodyRequest request, TaskFileCustodyReply reply) {
        require(request);
        if (!reply.hasGeneratedInputWitness() || !reply.getUnknownFields().asMap().isEmpty()
                || !ProtocolChecksums.sha256(request.toByteArray()).getDigest().equals(reply.getRequestSha256())
                || !request.getProveGeneratedInputWitness().equals(reply.getGeneratedInputWitness())) {
            throw new IllegalArgumentException("Generated witness proof differs from its sealed request");
        }
        return reply.getGeneratedInputWitness();
    }

    private static boolean valid(GeneratedInputWitnessProof proof) {
        return proof.getUnknownFields().asMap().isEmpty()
                && digest(proof.getDetailSha256()) && digest(proof.getArtifactBindingSha256())
                && digest(proof.getGenerationManifestSha256()) && proof.getRowCount() > 0
                && proof.getRowCount() <= GeneratedInputWitnessArtifacts.MAX_ROWS
                && proof.getObjectReadBytes() > 0
                && proof.getObjectReadBytes() <= GeneratedInputWitnessArtifacts.MAX_READ_BYTES;
    }

    private static boolean digest(ByteString digest) {
        return digest.size() == 32;
    }
}
