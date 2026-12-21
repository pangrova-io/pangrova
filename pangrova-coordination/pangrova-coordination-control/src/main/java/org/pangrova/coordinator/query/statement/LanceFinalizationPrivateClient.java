package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.coordinator.exception.LanceUnconfirmedTransportException;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalReply;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Target;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLSession;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Private bounded I/O only; the existing host supplies mTLS, registration and current owner. */
final class LanceFinalizationPrivateClient implements LanceFinalizationSequence.PrivateDispatch {
    @FunctionalInterface
    interface RegisteredPeer {
        Target requireOriginal(SSLSession session, FinalizationDispatch dispatch) throws IOException;
    }

    private final HttpClient client;
    private final String internalAuth;
    private final RegisteredPeer peer;
    private final Clock clock;

    LanceFinalizationPrivateClient(HttpClient client, String internalAuth, RegisteredPeer peer, Clock clock) {
        this.client = Objects.requireNonNull(client);
        if (client.followRedirects() != HttpClient.Redirect.NEVER || internalAuth == null || internalAuth.isBlank()) {
            throw new IllegalArgumentException(
                    "Private Lance finalization requires a nonredirecting authenticated client");
        }
        this.internalAuth = internalAuth;
        this.peer = Objects.requireNonNull(peer);
        this.clock = Objects.requireNonNull(clock);
    }

    @Override
    public LanceFinalizationSequence.AuthenticatedReply execute(FinalizationDispatch dispatch,
            SourcePrepareInvocation issued) throws IOException {
        var endpoint = dispatch.privateEndpoint();
        if (!LanceCompactionFinalCommand.PATH.equals(endpoint.getRawPath())
                || !endpoint.toASCIIString().equals(issued.workerEndpoint())) {
            throw new IllegalArgumentException("Lance finalization does not use the exact originally issued endpoint");
        }
        var command = LanceCompactionFinalCommand.from(dispatch.lease().role(), issued);
        try {
            return exchange(dispatch, command, endpoint);
        } catch (LanceUnconfirmedTransportException original) {
            if (command.role() != LanceFinalizationRole.OBSERVER
                    || clock.millis() >= dispatch.lease().deadlineEpochMs()) {
                throw original;
            }
            // A read-only same-origin lookup never submits the task again.
            URI reply = endpoint.resolve(LanceCompactionFinalCommand.PATH + LanceCompactionFinalCommand.REPLY_SUFFIX);
            try {
                return exchange(dispatch, command, reply);
            } catch (IOException unavailable) {
                original.addSuppressed(unavailable);
                throw original;
            }
        }
    }

    private LanceFinalizationSequence.AuthenticatedReply exchange(FinalizationDispatch dispatch,
            LanceCompactionFinalCommand command, URI endpoint) throws IOException {
        byte[] payload;
        try (var output = new ByteArrayOutputStream()) {
            command.writeTo(output);
            payload = output.toByteArray();
        }
        long remaining = dispatch.lease().deadlineEpochMs() - clock.millis();
        if (remaining <= 0) throw new IOException("The original Lance Worker deadline elapsed");
        var request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofMillis(remaining))
                .header("Content-Type", "application/json").header("Accept", "application/json")
                .header("X-Internal-Auth", internalAuth)
                .POST(HttpRequest.BodyPublishers.ofByteArray(payload)).build();
        try (var buffer = new CompactionStageFrames.FrameBuffer(CompactionStageFrames.MAX_REPLY_BYTES)) {
            return awaitReply(dispatch, endpoint, request, remaining, buffer);
        }
    }

    private LanceFinalizationSequence.AuthenticatedReply awaitReply(FinalizationDispatch dispatch,
            URI endpoint, HttpRequest request, long remaining, CompactionStageFrames.FrameBuffer buffer)
            throws IOException {
        var pending = client.sendAsync(request, response -> subscriber(response, buffer));
        try {
            var response = pending.get(remaining, TimeUnit.MILLISECONDS);
            if (response.statusCode() != HttpURLConnection.HTTP_OK || !endpoint.equals(response.uri())
                    || !response.headers().firstValue("Content-Type").orElse("").split(";", 2)[0]
                            .equalsIgnoreCase("application/json")) {
                throw new IOException("The original Lance Worker did not confirm its dispatch"
                        + " role=" + dispatch.lease().role() + " status=" + response.statusCode());
            }
            var session = response.sslSession().orElseThrow(() -> new IOException("Missing Lance mutual TLS session"));
            if (session.getLocalCertificates() == null || session.getLocalCertificates().length == 0) {
                throw new IOException("Missing local Lance mutual TLS identity");
            }
            var registered = peer.requireOriginal(session, dispatch);
            dispatch.lease().requireLocal(registered.workerId(), registered.identity());
            var joined = LanceCompactionFinalReply.decode(buffer.finish(), dispatch.lease().role());
            return new LanceFinalizationSequence.AuthenticatedReply(
                    registered.workerId(), registered.identity(), joined);
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted Lance Worker dispatch; original outcome is unknown", interrupted);
        } catch (ExecutionException failure) {
            pending.cancel(true);
            if (failure.getCause() instanceof IOException transport && !(transport instanceof SSLException)) {
                throw new LanceUnconfirmedTransportException(transport);
            }
            throw new IOException("Original Lance Worker dispatch did not return a valid response", failure);
        } catch (TimeoutException timeout) {
            pending.cancel(true);
            throw new IOException("Original Lance Worker deadline elapsed before confirmation", timeout);
        }
    }

    private static HttpResponse.BodySubscriber<Void> subscriber(HttpResponse.ResponseInfo info,
            CompactionStageFrames.FrameBuffer buffer) {
        if (info.statusCode() != HttpURLConnection.HTTP_OK) return HttpResponse.BodySubscribers.discarding();
        if (info.headers().firstValueAsLong("Content-Length").orElse(-1) > CompactionStageFrames.MAX_REPLY_BYTES) {
            throw new IllegalStateException("The original Lance Worker reply exceeds its bound");
        }
        return HttpResponse.BodySubscribers.ofByteArrayConsumer(next -> next.ifPresent(chunk -> {
            try {
                buffer.write(chunk);
            } catch (IOException limit) {
                throw new UncheckedIOException(limit);
            }
        }));
    }
}
