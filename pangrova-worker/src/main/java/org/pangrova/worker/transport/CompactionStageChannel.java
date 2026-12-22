package org.pangrova.worker.transport;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.client.constants.ApiVersion;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.transport.http.client.HttpClientConfig;
import org.pangrova.transport.http.client.HttpClientFactory;
import org.pangrova.transport.http.client.ManagedHttpClient;

import java.io.UncheckedIOException;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Lifecycle owner of the existing bounded registered-Worker HTTPS stage channel. */
@Internal
public final class CompactionStageChannel implements AutoCloseable {
    private static final Duration TIMEOUT = Duration.ofSeconds(12);
    private final URI endpoint;
    private final String peerCredential;
    private final ManagedHttpClient transport;
    private volatile boolean closing;

    /** Opens one independently trusted stage transport, scoped to the installed stage capacity. */
    public CompactionStageChannel(URI coordinator, String peerCredential, int stageConcurrency,
            javax.net.ssl.SSLContext tls) {
        Objects.requireNonNull(tls, "dedicated stage HTTPS trust");
        if (stageConcurrency <= 0) throw new IllegalArgumentException("Stage concurrency must be positive");
        if (!"https".equals(coordinator.getScheme()) || coordinator.getHost() == null
                || coordinator.getRawUserInfo() != null || coordinator.getRawQuery() != null
                || coordinator.getRawFragment() != null
                || (!coordinator.getRawPath().isEmpty() && !"/".equals(coordinator.getRawPath()))) {
            throw new IllegalArgumentException("Stage control requires an authenticated Coordinator HTTPS origin");
        }
        if (peerCredential == null || peerCredential.isBlank()) {
            throw new IllegalArgumentException("Missing peer credential");
        }
        this.endpoint = coordinator;
        this.peerCredential = peerCredential;
        this.transport = HttpClientFactory.create(new HttpClientConfig(
                "compaction-stage-control", Math.max(2, stageConcurrency), TIMEOUT, TIMEOUT), tls);
    }

    /** The owning backend first joins physical stages; this then joins transport callbacks. */
    @Override
    public synchronized void close() {
        closing = true;
        transport.close();
    }

    /** Opens only the original frozen FILE issuance; no generic path, claim, or storage access is exposed. */
    public org.pangrova.protocol.stage.FrozenStageReadSourceExchange.Opened openFrozenStageRead(
            org.pangrova.protocol.stage.FrozenStageReadCommand command) {
        return exchange(org.pangrova.protocol.stage.FrozenStageReadSourceExchange.PATH, command,
                org.pangrova.protocol.stage.FrozenStageReadSourceExchange.Opened.class,
                org.pangrova.protocol.stage.FrozenStageReadSourceExchange.MAX_BYTES);
    }

    /** Obtains the original durable read claim once; an unknown outcome is never retried here. */
    public void claimFrozenStageRead(org.pangrova.protocol.stage.FrozenStageReadCommand command) {
        frozenStageReadClaim(org.pangrova.protocol.stage.FrozenStageReadSourceExchange.CLAIM_PATH, command);
    }

    /** Rechecks the exact original read claim before the next bounded storage request. */
    public void requireLiveFrozenStageRead(org.pangrova.protocol.stage.FrozenStageReadCommand command) {
        frozenStageReadClaim(org.pangrova.protocol.stage.FrozenStageReadSourceExchange.CHECK_PATH, command);
    }

    /** Reads one manifest-ordered page from the exact current claimed roster. */
    public org.pangrova.file.api.importing.FrozenStageFilePage readFrozenStagePage(
            org.pangrova.protocol.stage.FrozenStageReadSourceExchange.PageRequest request) {
        return exchange(org.pangrova.protocol.stage.FrozenStageReadSourceExchange.PAGE_PATH, request,
                org.pangrova.file.api.importing.FrozenStageFilePage.class,
                org.pangrova.protocol.stage.FrozenStageReadSourceExchange.MAX_PAGE_BYTES);
    }

    /** Commits the original completed observation over the already authenticated Worker channel. */
    public void recordFrozenStageReadJoined(
            org.pangrova.protocol.stage.FrozenStageReadCommand.Observation observation) {
        var accepted = exchange(org.pangrova.protocol.stage.FrozenStageReadSourceExchange.JOINED_PATH, observation,
                org.pangrova.protocol.stage.FrozenStageReadCommand.Observation.class,
                org.pangrova.protocol.stage.FrozenStageReadCommand.MAX_BYTES);
        if (!observation.equals(accepted)) {
            throw new IllegalStateException("The FILE read receipt acknowledgement differs from the original read");
        }
    }

    /** Acknowledges only the stopped original claim; not a valid read result. */
    public void recordFrozenStageReadStopped(
            org.pangrova.protocol.stage.FrozenStageReadSourceExchange.StoppedBeforeStorage stopped) {
        var ack = exchange(org.pangrova.protocol.stage.FrozenStageReadSourceExchange.STOPPED_PATH, stopped,
                org.pangrova.protocol.stage.FrozenStageReadSourceExchange.StoppedBeforeStorage.class,
                org.pangrova.protocol.stage.FrozenStageReadCommand.MAX_BYTES);
        if (!stopped.equals(ack)) throw new IllegalStateException("Frozen FILE stop acknowledgement differs");
    }

    /** Acknowledges a failed read only after it joined; this cannot report successful read bytes. */
    public void recordFrozenStageReadDrained(
            org.pangrova.protocol.stage.FrozenStageReadSourceExchange.StoppedAfterStorageJoined drained) {
        var ack = exchange(org.pangrova.protocol.stage.FrozenStageReadSourceExchange.DRAINED_PATH, drained,
                org.pangrova.protocol.stage.FrozenStageReadSourceExchange.StoppedAfterStorageJoined.class,
                org.pangrova.protocol.stage.FrozenStageReadCommand.MAX_BYTES);
        if (!drained.equals(ack)) throw new IllegalStateException("Frozen FILE drain acknowledgement differs");
    }

    private void frozenStageReadClaim(String path, org.pangrova.protocol.stage.FrozenStageReadCommand command) {
        exchange(path, command, org.pangrova.protocol.stage.FrozenStageReadSourceExchange.Claimed.class,
                org.pangrova.protocol.stage.FrozenStageReadCommand.MAX_BYTES).require(command);
    }

    /** Only installed format clients select their compile-time private endpoint, never the request body. */
    public <T> T exchange(String path, Object call, Class<T> type) {
        return exchange(path, call, type, CompactionStageFrames.MAX_REPLY_BYTES);
    }

    /** Sends one private stage exchange with an explicit bounded reply budget. */
    public <T> T exchange(String path, Object call, Class<T> type, int replyLimit) {
        if (!path.matches("/v1/internal/[a-z0-9-]+") || replyLimit <= 0
                || replyLimit > CompactionStageFrames.MAX_REPLY_BYTES) {
            throw new IllegalArgumentException("Invalid stage path or reply budget");
        }
        try {
            var bytes = CompactionStageFrames.write(call, CompactionStageFrames.MAX_COMMAND_BYTES);
            return post(endpoint.resolve(path), bytes, replyLimit).read(type);
        } catch (IOException failure) {
            throw new IllegalStateException("Invalid compaction stage control exchange", failure);
        }
    }

    /** Join the bounded body before the deadline, including a peer that stops producing after headers. */
    private CompactionStageFrames.Frame post(URI target, byte[] bytes, int replyLimit) throws IOException {
        if (closing) throw new IllegalStateException("Stage control transport is closed");
        var request = HttpRequest.newBuilder(target).timeout(TIMEOUT).header("Content-Type", "application/json")
                .header(ApiVersion.HEADER_NAME, Integer.toString(ApiVersion.CURRENT))
                .header("Authorization", "Bearer " + peerCredential)
                .POST(HttpRequest.BodyPublishers.ofByteArray(bytes)).build();
        var buffer = new CompactionStageFrames.FrameBuffer(replyLimit);
        var pending = transport.httpClient().sendAsync(request, info -> {
            if (info.statusCode() != HttpURLConnection.HTTP_OK) return HttpResponse.BodySubscribers.discarding();
            if (info.headers().firstValueAsLong("Content-Length").orElse(-1) > replyLimit) {
                throw new IllegalStateException("Stage reply exceeds control limit");
            }
            return HttpResponse.BodySubscribers.ofByteArrayConsumer(next -> next.ifPresent(chunk -> {
                try {
                    buffer.write(chunk);
                } catch (IOException limit) {
                    throw new UncheckedIOException(limit);
                }
            }));
        });
        try {
            var reply = pending.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (reply.statusCode() != HttpURLConnection.HTTP_OK) {
                throw new IllegalStateException("Coordinator did not accept the exact original stage operation");
            }
            return buffer.finish();
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted compaction stage operation", interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            pending.cancel(true);
            throw new IllegalStateException("Compaction stage outcome is unknown; do not replay writes", failure);
        }
    }
}
