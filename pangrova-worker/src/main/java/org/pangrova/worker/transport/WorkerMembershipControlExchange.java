package org.pangrova.worker.transport;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** One bounded control exchange for registration, heartbeat and exact withdrawal. No automatic replay. */
public final class WorkerMembershipControlExchange {
    private static final int MAX_REPLY_BYTES = 64 * 1024;

    private WorkerMembershipControlExchange() {}

    public record Reply(int statusCode, String body) {}

    /** Waits only for the complete bounded control reply, otherwise reports an unconfirmed outcome. */
    public static Reply send(HttpClient client, HttpRequest request, Duration timeout)
            throws IOException, InterruptedException {
        if (timeout.isZero() || timeout.isNegative() || client.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new IllegalArgumentException("Worker membership requires bounded direct control transport");
        }
        var bytes = new ByteArrayOutputStream();
        long started = System.nanoTime();
        var pending = client.sendAsync(request, ignored -> HttpResponse.BodySubscribers.ofByteArrayConsumer(
                chunk -> chunk.ifPresent(value -> {
                    if (value.length > MAX_REPLY_BYTES - bytes.size()) {
                        throw new IllegalStateException("Worker control reply exceeds maximum size");
                    }
                    bytes.write(value, 0, value.length);
                })));
        try {
            long remaining = timeout.toNanos() - (System.nanoTime() - started);
            if (remaining <= 0) throw new TimeoutException("Worker control deadline elapsed");
            var response = pending.get(remaining, TimeUnit.NANOSECONDS);
            if (System.nanoTime() - started >= timeout.toNanos()) {
                throw new TimeoutException("Worker control deadline elapsed");
            }
            return new Reply(response.statusCode(), bytes.toString(StandardCharsets.UTF_8));
        } catch (TimeoutException expired) {
            pending.cancel(true);
            throw new HttpTimeoutException("Worker control outcome not confirmed before deadline");
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            throw interrupted;
        } catch (ExecutionException failure) {
            pending.cancel(true);
            throw new IOException("Worker control outcome not confirmed", failure.getCause());
        }
    }
}
