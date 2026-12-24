package org.pangrova.worker.task.report;

import org.pangrova.protocol.http.GeneratedInputWitnessProof;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.rest.task.GeneratedInputWitnessProofWire;
import org.pangrova.protocol.rest.task.TaskFileCustodyWire;
import org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.catalog.NativeGeneratedInputWitnessQualification.HeldReadOwner;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

/** Reuses the existing enrolled mTLS transport for independent held generated publication confirmation. */
final class GeneratedInputWitnessProofClient implements HeldReadOwner {
    private final HttpClient client;
    private final BooleanSupplier active;
    private final BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost;

    GeneratedInputWitnessProofClient(HttpClient client, BooleanSupplier active,
            BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost) {
        this.client = Objects.requireNonNull(client);
        this.active = Objects.requireNonNull(active);
        this.privatePost = Objects.requireNonNull(privatePost);
    }

    @Override
    public GeneratedInputWitnessProof requireHeldRead(TaskRequest original, GeneratedInputWitnessReadDetail detail) {
        var request = GeneratedInputWitnessProofWire.request(original, detail);
        try {
            var body = OriginalTaskControlExchange.exchange(client, active, privatePost, "/v1/task/file-custody",
                    request.toByteArray(), TaskFileCustodyWire.MAX_BODY_BYTES, TaskFileCustodyWire.MAX_BODY_BYTES,
                    original.getDeadlineEpochMs());
            var reply = TaskFileCustodyReply.parseFrom(body);
            if (!active.getAsBoolean() || !Arrays.equals(body, reply.toByteArray())) {
                throw new IllegalArgumentException("Noncanonical generated witness proof response");
            }
            return GeneratedInputWitnessProofWire.requireReply(request, reply);
        } catch (IOException failure) {
            throw new IllegalStateException("Original generated witness read is unconfirmed", failure);
        }
    }
}
