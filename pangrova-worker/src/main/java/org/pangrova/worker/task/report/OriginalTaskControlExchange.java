package org.pangrova.worker.task.report;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.rest.task.TaskStatusWire;

import java.net.HttpURLConnection;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

/** Bounded synchronous exchange on the already installed original task channel. */
final class OriginalTaskControlExchange {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(OriginalTaskControlExchange.class);

    private OriginalTaskControlExchange() {}

    /** No reply bytes arrived. Only a read of the original journal can establish a committed receipt. */
    static final class MissingReply extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        MissingReply(Throwable cause) {
            super("Original task outcome unknown", cause);
        }
    }

    static byte[] exchange(HttpClient client, BooleanSupplier active,
            BiFunction<String, HttpRequest.BodyPublisher, HttpRequest.Builder> privatePost,
            String path, byte[] body, int maxRequest, int maxReply, long deadline) {
        long remaining = deadline - System.currentTimeMillis();
        if (!active.getAsBoolean() || client.followRedirects() != HttpClient.Redirect.NEVER
                || remaining <= 0 || body.length > maxRequest) {
            throw new IllegalStateException("Original bounded task transport is unavailable");
        }
        var request = privatePost.apply(path, HttpRequest.BodyPublishers.ofByteArray(body))
                .timeout(Duration.ofMillis(remaining)).build();
        var bytes = ByteString.newOutput();
        var pending = client.sendAsync(request, info -> {
            if (info.statusCode() != HttpURLConnection.HTTP_OK || info.headers().firstValue("Content-Type")
                    .filter(TaskStatusWire.MEDIA_TYPE::equalsIgnoreCase).isEmpty()) {
                LOG.warn("event=original_task_ack_rejected status={}", info.statusCode());
                throw new IllegalStateException("No original task acknowledgement");
            }
            return HttpResponse.BodySubscribers.ofByteArrayConsumer(next -> next.ifPresent(chunk -> {
                if (chunk.length > maxReply - bytes.size()) {
                    throw new IllegalStateException("Oversized original task reply");
                }
                bytes.write(chunk, 0, chunk.length);
            }));
        });
        try {
            pending.get(remaining, TimeUnit.MILLISECONDS);
            if (bytes.size() == 0) {
                throw new MissingReply(null);
            }
            return bytes.toByteString().toByteArray();
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Original task exchange did not confirm its outcome", interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            pending.cancel(true);
            var cause = failure.getCause() == null ? failure : failure.getCause();
            LOG.warn("event=original_task_ack_unconfirmed type={}", cause.getClass().getSimpleName());
            if (cause instanceof java.io.IOException && !(cause instanceof javax.net.ssl.SSLException)
                    && !(cause instanceof java.net.http.HttpTimeoutException)) {
                throw new MissingReply(failure);
            }
            throw new IllegalStateException("Original task outcome unknown", failure);
        }
    }
}
