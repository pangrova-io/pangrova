package org.pangrova.worker.task.report;

import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.protocol.http.OrdinaryPublicationCandidateSubmission;
import org.pangrova.protocol.http.OrdinaryPublicationProofRequest;
import org.pangrova.protocol.http.OriginalOrdinaryPublicationProof;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.worker.dataset.OrdinaryPublicationControl;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

/** Separate original-publication messages carried by the installed task reporter's private mTLS client. */
final class OrdinaryPublicationClient implements OrdinaryPublicationControl.Transport {
    private static final int MAX_RECEIPT = 64 * 1024;
    private final HttpClient client;
    private final BooleanSupplier active;
    private final BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost;

    OrdinaryPublicationClient(HttpClient client, BooleanSupplier active,
            BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost) {
        this.client = client;
        this.active = active;
        this.privatePost = privatePost;
    }

    @Override
    public OrdinaryPublicationControl.Confirmed reopen(PrepareDistributedWriteRequest request) {
        var wire = exchange("/v1/task/ordinary-publication/proof",
                OrdinaryPublicationProofRequest.newBuilder().setOriginal(request).build(),
                OrdinaryPublicationWire.MAX_REQUEST_BYTES,
                OrdinaryPublicationWire.MAX_PROOF_BYTES, request.getDeadlineEpochMs(),
                OriginalOrdinaryPublicationProof.parser());
        var confirmed = OrdinaryPublicationWire.decodeProof(request, wire);
        return new OrdinaryPublicationControl.Confirmed(confirmed.issuance(), confirmed.publication(), wire);
    }

    @Override
    public PrepareDistributedWriteResult complete(PrepareDistributedWriteRequest request,
            OrdinaryInitialCandidate candidate) {
        return exchange("/v1/task/ordinary-publication/complete", OrdinaryPublicationCandidateSubmission.newBuilder()
                        .setOriginal(request).setCandidate(candidate).build(),
                OrdinaryPublicationWire.MAX_SUBMISSION_BYTES, MAX_RECEIPT,
                request.getDeadlineEpochMs(), PrepareDistributedWriteResult.parser());
    }

    private <T> T exchange(String path, MessageLite message, int maxRequest, int maxReply, long deadline,
            Parser<T> parser) {
        try {
            return parser.parseFrom(OriginalTaskControlExchange.exchange(client, active, privatePost,
                    path, message.toByteArray(), maxRequest, maxReply, deadline));
        } catch (IOException malformed) {
            throw new IllegalStateException("Original publication reply is not canonical", malformed);
        }
    }
}
