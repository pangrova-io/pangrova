package org.pangrova.worker.task.report;

import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.protocol.http.OrdinaryPublicationCandidateSubmission;
import org.pangrova.protocol.http.OrdinaryPublicationProofRequest;
import org.pangrova.protocol.http.OriginalOrdinaryPublicationProof;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.rest.task.TaskStatusWire;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.worker.dataset.OrdinaryPublicationControl;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
        long remaining = deadline - System.currentTimeMillis();
        if (!active.getAsBoolean() || client.followRedirects() != HttpClient.Redirect.NEVER
                || remaining <= 0 || message.getSerializedSize() > maxRequest) {
            throw new IllegalStateException("Original bounded publication transport is unavailable");
        }
        var request = privatePost.apply(path, HttpRequest.BodyPublishers.ofByteArray(message.toByteArray()))
                .timeout(Duration.ofMillis(remaining)).build();
        var bytes = ByteString.newOutput();
        var pending = client.sendAsync(request, info -> {
            if (info.statusCode() != java.net.HttpURLConnection.HTTP_OK || info.headers().firstValue("Content-Type")
                    .filter(TaskStatusWire.MEDIA_TYPE::equalsIgnoreCase).isEmpty()) {
                throw new IllegalStateException("No original publication acknowledgement");
            }
            return HttpResponse.BodySubscribers.ofByteArrayConsumer(next -> next.ifPresent(chunk -> {
                if (chunk.length > maxReply - bytes.size()) {
                    throw new IllegalStateException("Oversized publication reply");
                }
                bytes.write(chunk, 0, chunk.length);
            }));
        });
        try {
            pending.get(remaining, TimeUnit.MILLISECONDS);
            if (bytes.size() == 0) throw new IllegalStateException("Empty publication reply");
            return parser.parseFrom(bytes.toByteString());
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Publication exchange did not confirm its original outcome", interrupted);
        } catch (IOException | ExecutionException | TimeoutException failure) {
            pending.cancel(true);
            throw new IllegalStateException("Original publication outcome unknown", failure);
        }
    }
}
