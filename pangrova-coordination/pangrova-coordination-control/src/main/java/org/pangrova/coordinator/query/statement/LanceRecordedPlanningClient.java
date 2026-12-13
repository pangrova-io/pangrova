package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanObservation;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import javax.net.ssl.SSLSession;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.cert.CertificateEncodingException;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Invokes the independently enrolled read-only planner for the original run, using the existing private listener. */
@Internal
public final class LanceRecordedPlanningClient {
    /** Trusted original endpoint, not selected from an untrusted body or a redirect. */
    public record OriginalPlanner(URI endpoint, String leafSha256, String workerId, WorkerExecutionIdentity worker,
            int controlPort, Runnable requireCurrent) {
        public OriginalPlanner {
            Objects.requireNonNull(endpoint);
            Objects.requireNonNull(requireCurrent);
            Objects.requireNonNull(worker);
            if (workerId == null || workerId.isBlank() || controlPort <= 0) {
                throw new IllegalArgumentException("Original planner requires the registered Worker control identity");
            }
            Sha256Digests.requireSha256(leafSha256, "original planning Worker TLS leaf");
            if (!"https".equals(endpoint.getScheme()) || endpoint.getHost() == null || endpoint.getPort() <= 0
                    || !LanceRecordedPlanningCommand.PATH.equals(endpoint.getRawPath())
                    || endpoint.getRawUserInfo() != null || endpoint.getRawQuery() != null
                    || endpoint.getRawFragment() != null) {
                throw new IllegalArgumentException("Lance planner requires its exact private HTTPS endpoint");
            }
        }
    }

    private final HttpClient client;
    private final String internalAuth;
    private final Clock clock;

    /** Builds a bounded client for the existing private mutual TLS listener. */
    public LanceRecordedPlanningClient(HttpClient client, String internalAuth, Clock clock) {
        this.client = Objects.requireNonNull(client);
        if (client.followRedirects() != HttpClient.Redirect.NEVER || internalAuth == null || internalAuth.isBlank()) {
            throw new IllegalArgumentException("Lance recorded planning requires nonredirecting private transport");
        }
        this.internalAuth = internalAuth;
        this.clock = Objects.requireNonNull(clock);
    }

    /** Returns only SDK facts tied to the independently retained source and authenticated original Worker. */
    public LanceOrdinaryPlanResult.Prepared prepare(OriginalPlanner target, CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource retained, LanceOrdinaryRewriteGroup.Profile profile)
            throws IOException {
        target.requireCurrent().run();
        long remaining = request.deadlineEpochMs() - clock.millis();
        if (remaining <= 0) throw new IOException("Original Lance planning deadline elapsed");
        var command = LanceRecordedPlanningCommand.from(request, retained, profile);
        var body = CompactionStageFrames.write(command, LanceRecordedPlanningCommand.MAX_BYTES);
        var outbound = HttpRequest.newBuilder(target.endpoint()).timeout(Duration.ofMillis(remaining))
                .header("Content-Type", "application/json").header("Accept", "application/json")
                .header("X-Internal-Auth", internalAuth).POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
        var buffer = new CompactionStageFrames.FrameBuffer(CompactionStageFrames.MAX_COMMAND_BYTES);
        var pending = client.sendAsync(outbound, info -> responseBody(info, buffer));
        try {
            var response = pending.get(remaining, TimeUnit.MILLISECONDS);
            if (response.statusCode() != HttpURLConnection.HTTP_OK || !target.endpoint().equals(response.uri())) {
                throw new IOException("Original Lance Worker did not return a planning observation");
            }
            requirePeer(target, response.sslSession().orElseThrow(() -> new IOException("Missing planner TLS")));
            target.requireCurrent().run();
            var result = buffer.finish().read(LanceRecordedPlanObservation.class);
            if (result == null) throw new IOException("Original Lance Worker returned no planning observation");
            return result.requireOriginal(request, retained, profile);
        } catch (InterruptedException failure) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted original Lance planning", failure);
        } catch (ExecutionException | TimeoutException failure) {
            pending.cancel(true);
            throw new IOException("Original Lance planning did not finish", failure);
        }
    }

    private static void requirePeer(OriginalPlanner target, SSLSession tls) throws IOException {
        var chain = tls.getPeerCertificates();
        var local = tls.getLocalCertificates();
        if (local == null || local.length == 0 || chain.length == 0 || !(chain[0] instanceof X509Certificate leaf)
                || !target.endpoint().getHost().equalsIgnoreCase(tls.getPeerHost())
                || target.endpoint().getPort() != tls.getPeerPort()) {
            throw new IOException("Lance planning connection differs from its original mutual TLS endpoint");
        }
        try {
            if (!Sha256Digests.equalSha256(target.leafSha256(), Sha256Digests.sha256Hex(leaf.getEncoded()))) {
                throw new IOException("Lance planning peer differs from its independent enrollment");
            }
        } catch (CertificateEncodingException failure) {
            throw new IOException("Cannot verify the original Lance planning peer", failure);
        }
    }

    private static HttpResponse.BodySubscriber<Void> responseBody(HttpResponse.ResponseInfo info,
            CompactionStageFrames.FrameBuffer buffer) {
        if (info.statusCode() != HttpURLConnection.HTTP_OK) return HttpResponse.BodySubscribers.discarding();
        if (!info.headers().firstValue("Content-Type").orElse("").split(";", 2)[0].equalsIgnoreCase("application/json")
                || info.headers().firstValueAsLong("Content-Length").orElse(-1)
                        > CompactionStageFrames.MAX_COMMAND_BYTES) {
            throw new IllegalStateException("Invalid Lance planning response bounds");
        }
        return HttpResponse.BodySubscribers.ofByteArrayConsumer(next -> next.ifPresent(bytes -> {
            try {
                buffer.write(bytes);
            } catch (IOException limit) {
                throw new UncheckedIOException(limit);
            }
        }));
    }
}
