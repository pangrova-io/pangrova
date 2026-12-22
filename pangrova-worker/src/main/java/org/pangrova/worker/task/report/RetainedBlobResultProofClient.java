package org.pangrova.worker.task.report;

import org.pangrova.protocol.http.RetainedBlobResultProof;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.rest.task.RetainedBlobResultProofWire;
import org.pangrova.protocol.rest.task.TaskFileCustodyWire;
import org.pangrova.protocol.v2.RetainedBlobReadDetail;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.catalog.NativeRetainedBlobResultQualification.HeldReadOwner;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

/** Reuses the existing enrolled mTLS transport for independent held Dataset confirmation. */
final class RetainedBlobResultProofClient implements HeldReadOwner {
    private final HttpClient client;
    private final BooleanSupplier active;
    private final BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost;

    RetainedBlobResultProofClient(HttpClient client, BooleanSupplier active,
            BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost) {
        this.client = Objects.requireNonNull(client);
        this.active = Objects.requireNonNull(active);
        this.privatePost = Objects.requireNonNull(privatePost);
    }

    @Override
    public RetainedBlobResultProof requireHeldRead(TaskRequest original, RetainedBlobReadDetail detail) {
        var request = RetainedBlobResultProofWire.request(original, detail);
        try {
            var body = OriginalTaskControlExchange.exchange(client, active, privatePost, "/v1/task/file-custody",
                    request.toByteArray(), TaskFileCustodyWire.MAX_BODY_BYTES, TaskFileCustodyWire.MAX_BODY_BYTES,
                    original.getDeadlineEpochMs());
            var reply = TaskFileCustodyReply.parseFrom(body);
            if (!active.getAsBoolean() || !Arrays.equals(body, reply.toByteArray())) {
                throw new IllegalArgumentException("Noncanonical retained Blob proof response");
            }
            return RetainedBlobResultProofWire.requireReply(request, reply);
        } catch (IOException failure) {
            throw new IllegalStateException("Original retained Blob read is unconfirmed", failure);
        }
    }
}
