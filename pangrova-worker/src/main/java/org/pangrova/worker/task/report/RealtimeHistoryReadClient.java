package org.pangrova.worker.task.report;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.http.TaskFileCustodyReply;
import org.pangrova.protocol.rest.task.RealtimeHistoryTaskProofWire;
import org.pangrova.protocol.rest.task.TaskFileCustodyWire;
import org.pangrova.protocol.v2.LanceRealtimeHistoryReadSelection;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.catalog.NativeRealtimeHistoryReadTaskQualification;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

/** Borrows the enrolled original task reporter's existing mTLS transport. */
final class RealtimeHistoryReadClient implements NativeRealtimeHistoryReadTaskQualification.OriginalReadOwner {
    private final HttpClient client;
    private final BooleanSupplier active;
    private final BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost;

    RealtimeHistoryReadClient(HttpClient client, BooleanSupplier active,
            BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost) {
        this.client = Objects.requireNonNull(client);
        this.active = Objects.requireNonNull(active);
        this.privatePost = Objects.requireNonNull(privatePost);
    }

    @Override
    public ByteString requireOriginalRead(TaskRequest original, LanceRealtimeHistoryReadSelection selection) {
        var request = RealtimeHistoryTaskProofWire.request(original, selection);
        try {
            byte[] bytes = OriginalTaskControlExchange.exchange(client, active, privatePost,
                    "/v1/task/file-custody", request.toByteArray(), TaskFileCustodyWire.MAX_BODY_BYTES,
                    TaskFileCustodyWire.MAX_BODY_BYTES, original.getDeadlineEpochMs());
            var reply = TaskFileCustodyReply.parseFrom(bytes);
            if (!active.getAsBoolean() || !Arrays.equals(bytes, reply.toByteArray())) {
                throw new IllegalArgumentException("Noncanonical original retained history proof");
            }
            return RealtimeHistoryTaskProofWire.requireReply(request, reply);
        } catch (IOException failure) {
            throw new IllegalStateException("Original retained history read is unconfirmed", failure);
        }
    }
}
