package org.pangrova.client.http;

import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/** Bounded, one-shot HTTP exchange; never includes credential-bearing requests/bodies in errors. */
final class BoundedHttpExchange {
    private BoundedHttpExchange() {}

    /** Product-specific error semantics over the same bounded HTTP owner. */
    enum Purpose {
        FILE("FILE", "INVALID_FILE_RESPONSE", "FILE"),
        DATASET_METADATA("DATASET_METADATA", "INVALID_DATASET_METADATA_RESPONSE", "Dataset metadata"),
        DATASET_READ("DATASET_READ", "INVALID_DATASET_READ_RESPONSE", "Dataset read"),
        QUERY_DIAGNOSTICS("QUERY_DIAGNOSTICS", "INVALID_QUERY_DIAGNOSTICS_RESPONSE", "Query diagnostics");

        private final String prefix;
        private final String invalidCode;
        private final String label;

        Purpose(String prefix, String invalidCode, String label) {
            this.prefix = prefix;
            this.invalidCode = invalidCode;
            this.label = label;
        }

        PangrovaConnectionException connection(String suffix, String detail) {
            return new PangrovaConnectionException(prefix + "_REQUEST_" + suffix, label + " request " + detail);
        }

        PangrovaProtocolException invalid(String message, int status) {
            return new PangrovaProtocolException(invalidCode, message, status);
        }
    }

    static HttpResponse<byte[]> bytes(HttpClient client, HttpRequest request, int limit, Duration timeout) {
        return bytes(client, request, limit, timeout, ignored -> {});
    }

    static HttpResponse<byte[]> bytes(HttpClient client, HttpRequest request, int limit, Duration timeout,
            Consumer<CompletableFuture<?>> started) {
        return exchange(client, request, boundedBytes(limit), timeout, started, Purpose.FILE);
    }

    static HttpResponse<byte[]> bytes(HttpClient client, HttpRequest request, int limit, Duration timeout,
            Purpose purpose) {
        return exchange(client, request, boundedBytes(limit), timeout, ignored -> {}, purpose);
    }

    /** Keeps the JDK text decoder and charset selection; the shared limiter forwards the admitted buffers. */
    static HttpResponse.BodyHandler<String> controlStringBody(int limit) {
        return bounded(HttpResponse.BodyHandlers.ofString(), limit);
    }

    private static HttpResponse.BodyHandler<byte[]> boundedBytes(int limit) {
        return bounded(ignored -> new ByteCollector(limit), limit);
    }

    private static <T> HttpResponse.BodyHandler<T> bounded(HttpResponse.BodyHandler<T> handler, int limit) {
        if (limit < 1) throw new IllegalArgumentException("Positive HTTP response limit required");
        return info -> new BoundedSubscriber<>(handler.apply(info), limit);
    }

    static HttpResponse<InputStream> stream(HttpClient client, HttpRequest request, Duration timeout) {
        return exchange(client, request, HttpResponse.BodyHandlers.ofInputStream(), timeout, ignored -> {},
                Purpose.FILE);
    }

    private static <T> HttpResponse<T> exchange(HttpClient client, HttpRequest request,
            HttpResponse.BodyHandler<T> handler, Duration timeout, Consumer<CompletableFuture<?>> started,
            Purpose purpose) {
        CompletableFuture<HttpResponse<T>> future;
        try {
            future = client.sendAsync(request, handler);
        } catch (RuntimeException failure) {
            throw purpose.connection("FAILED", "could not start");
        }
        try {
            started.accept(future);
            return future.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            cancelAndClose(future);
            Thread.currentThread().interrupt();
            throw purpose.connection("INTERRUPTED", "was interrupted");
        } catch (TimeoutException timeoutFailure) {
            cancelAndClose(future);
            throw purpose.connection("TIMEOUT", "deadline expired");
        } catch (CancellationException cancelled) {
            throw purpose.connection("INTERRUPTED", "was cancelled");
        } catch (ExecutionException failed) {
            if (containsLimitFailure(failed)) {
                throw purpose.invalid(purpose.label + " control response exceeds its byte limit", -1);
            }
            throw purpose.connection("FAILED", "could not complete");
        }
    }

    private static void cancelAndClose(CompletableFuture<? extends HttpResponse<?>> future) {
        if (!future.cancel(true)) {
            // Completion can win the deadline race after returning a streaming body.
            future.whenComplete((response, failure) -> {
                if (response != null && response.body() instanceof InputStream input) {
                    try {
                        input.close();
                    } catch (IOException ignored) {
                        // The timed-out operation cannot present a valid receipt.
                    }
                }
            });
        }
    }

    static boolean containsLimitFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof BodyLimitExceeded) return true;
        }
        return false;
    }

    static PangrovaProtocolException invalidResponse(String message, int httpStatus) {
        return Purpose.FILE.invalid(message, httpStatus);
    }

    static PangrovaConnectionException timeout() {
        return Purpose.FILE.connection("TIMEOUT", "deadline expired");
    }

    private static final class BodyLimitExceeded extends RuntimeException {}

    /** Counts actual bytes before forwarding a buffer list, without another body copy. */
    private static final class BoundedSubscriber<T> implements HttpResponse.BodySubscriber<T> {
        private final HttpResponse.BodySubscriber<T> downstream;
        private int remaining;
        private Flow.Subscription subscription;
        private boolean terminated;

        BoundedSubscriber(HttpResponse.BodySubscriber<T> downstream, int limit) {
            this.downstream = downstream;
            remaining = limit;
        }

        @Override
        public CompletionStage<T> getBody() {
            return downstream.getBody();
        }

        @Override
        public void onSubscribe(Flow.Subscription subscribed) {
            if (subscription != null) {
                subscribed.cancel();
                return;
            }
            subscription = subscribed;
            downstream.onSubscribe(subscribed);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            if (terminated) return;
            for (ByteBuffer buffer : buffers) {
                int bytes = buffer.remaining();
                if (bytes > remaining) {
                    terminated = true;
                    subscription.cancel();
                    downstream.onError(new BodyLimitExceeded());
                    return;
                }
                remaining -= bytes;
            }
            downstream.onNext(buffers);
        }

        @Override
        public void onError(Throwable failure) {
            if (terminated) return;
            terminated = true;
            downstream.onError(failure);
        }

        @Override
        public void onComplete() {
            if (terminated) return;
            terminated = true;
            downstream.onComplete();
        }
    }

    /** Backpressure one admitted HTTP buffer list at a time for bounded byte responses. */
    private static final class ByteCollector implements HttpResponse.BodySubscriber<byte[]> {
        private static final int COPY_BYTES = 8192;
        private final ByteArrayOutputStream output;
        private final byte[] scratch = new byte[COPY_BYTES];
        private final CompletableFuture<byte[]> body = new CompletableFuture<>();
        private Flow.Subscription subscription;

        ByteCollector(int limit) {
            output = new ByteArrayOutputStream(Math.min(limit, COPY_BYTES));
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return body;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscribed) {
            if (subscription != null) {
                subscribed.cancel();
                return;
            }
            subscription = subscribed;
            subscription.request(1);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            if (body.isDone()) return;
            for (ByteBuffer buffer : buffers) {
                while (buffer.hasRemaining()) {
                    int length = Math.min(buffer.remaining(), scratch.length);
                    buffer.get(scratch, 0, length);
                    output.write(scratch, 0, length);
                }
            }
            subscription.request(1);
        }

        @Override
        public void onError(Throwable failure) {
            body.completeExceptionally(failure);
        }

        @Override
        public void onComplete() {
            body.complete(output.toByteArray());
        }
    }
}
