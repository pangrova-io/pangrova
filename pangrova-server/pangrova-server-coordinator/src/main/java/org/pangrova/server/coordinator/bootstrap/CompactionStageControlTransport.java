package org.pangrova.server.coordinator.bootstrap;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsExchange;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.protocol.catalog.CompactionStageFrames;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSession;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.HttpURLConnection;
import java.time.Duration;
import java.util.List;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

/**
 * Shared HTTPS listener for explicitly qualified original maintenance stages. The deployment supplies
 * TLS identity and a peer authenticator independent of ordinary cluster credentials.
 * This listener cannot infer any Worker identity from command data or dispatch a stage.
 */
@Internal
public final class CompactionStageControlTransport implements CoordinatorCompactionDeployment.StageControlLifetime {
    private final HttpsServer server;
    private final ExecutorService callbacks;
    private final long drainMillis;
    private boolean stopped;

    private CompactionStageControlTransport(HttpsServer server, ExecutorService callbacks, long drainMillis) {
        this.server = server;
        this.callbacks = callbacks;
        this.drainMillis = drainMillis;
    }

    /** Exact peer authentication is owned by the trusted deployment's independently provisioned authority. */
    @FunctionalInterface
    public interface PeerAuthenticator {
        Optional<IssuedCompactionStages.Peer> authenticate(SSLSession session, String authorization);
    }

    /** Explicit listener and execution capacity. No plaintext listener or default TLS is installed. */
    public record Settings(InetSocketAddress address, SSLContext tls, int backlog,
            int threads, int queue, Duration drainTimeout) {
        public Settings {
            Objects.requireNonNull(address, "HTTPS address");
            Objects.requireNonNull(tls, "deployment TLS context");
            Objects.requireNonNull(drainTimeout, "transport drain timeout");
            if (address.isUnresolved() || backlog <= 0 || threads <= 0 || queue <= 0
                    || drainTimeout.isZero() || drainTimeout.isNegative() || drainTimeout.toMillis() < 1) {
                throw new IllegalArgumentException("Stage transport requires bounded listener resources");
            }
        }
    }

    /** A private format operation bound to a deployment-selected path and a fixed message type. */
    public record Endpoint<C>(String path, Class<C> command, StageCalls<C> calls, int maxRequestBytes) {
        public Endpoint(String path, Class<C> command, StageCalls<C> calls) {
            this(path, command, calls, CompactionStageFrames.MAX_COMMAND_BYTES);
        }

        public Endpoint {
            if (maxRequestBytes <= 0 || maxRequestBytes > CompactionStageFrames.MAX_COMMAND_BYTES) {
                throw new IllegalArgumentException("Expected a bounded private stage command");
            }
            Objects.requireNonNull(command);
            Objects.requireNonNull(calls);
            if (path == null || !path.matches("/v1/internal/[a-z0-9-]+")) {
                throw new IllegalArgumentException("Expected an exact private stage path");
            }
        }
    }

    @FunctionalInterface
    public interface StageCalls<C> {
        CompactionStageFrames.Frame execute(IssuedCompactionStages.Peer peer, C call) throws IOException;
    }

    /** The existing task-stage listener authenticates once per call, then enters only the selected format SPI. */
    public static CompactionStageControlTransport start(Settings settings, PeerAuthenticator peers,
            List<Endpoint<?>> endpoints) {
        return start(settings, peers, endpoints, false);
    }

    /** Require a verified TLS leaf before the deployment checks the exact enrolled Worker and credential. */
    public static CompactionStageControlTransport startMutualTls(Settings settings, PeerAuthenticator peers,
            List<Endpoint<?>> endpoints) {
        return start(settings, peers, endpoints, true);
    }

    private static CompactionStageControlTransport start(Settings settings, PeerAuthenticator peers,
            List<Endpoint<?>> endpoints, boolean requireClientCertificate) {
        Objects.requireNonNull(settings, "stage listener settings");
        Objects.requireNonNull(peers, "deployment peer authentication");
        var routes = List.copyOf(endpoints);
        var paths = new HashSet<String>();
        if (routes.isEmpty() || routes.stream().anyMatch(route -> !paths.add(route.path()))) {
            throw new IllegalArgumentException("Stage transport requires unique qualified routes");
        }
        var callbacks = ManagedExecutorFactory.newBoundedThreadPool(
                "compaction-stage-control", settings.threads(), settings.queue());
        final HttpsServer server;
        try {
            server = HttpsServer.create(settings.address(), settings.backlog());
        } catch (IOException failure) {
            callbacks.shutdown();
            throw new IllegalStateException("Cannot bind qualified stage HTTPS listener", failure);
        } catch (RuntimeException | Error failure) {
            callbacks.shutdown();
            throw failure;
        }
        var transport = new CompactionStageControlTransport(server, callbacks, settings.drainTimeout().toMillis());
        try {
            server.setHttpsConfigurator(new HttpsConfigurator(settings.tls()) {
                @Override
                public void configure(com.sun.net.httpserver.HttpsParameters parameters) {
                    var tls = getSSLContext().getDefaultSSLParameters();
                    if (requireClientCertificate) tls.setNeedClientAuth(true);
                    parameters.setSSLParameters(tls);
                }
            });
            server.setExecutor(callbacks);
            for (var route : routes) {
                server.createContext(route.path(), exchange ->
                        ExecutorDrain.runOwned(callbacks, () -> serve(exchange, peers, route)));
            }
            server.start();
            return transport;
        } catch (RuntimeException | Error failure) {
            try {
                transport.close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    // The exception message may contain storage locations, object metadata or credentials.
    // Record only the deployed route, exception type and code location, never the request or body.
    private static void rejected(String route, int status, Exception failure) {
        Throwable cause = failure;
        for (int i = 0; i < 8 && cause.getCause() != null; i++) cause = cause.getCause();
        var trace = cause.getStackTrace();
        var origin = trace.length == 0 ? "unknown" : trace[0].toString();
        org.slf4j.LoggerFactory.getLogger(CompactionStageControlTransport.class).warn(
                "event=compaction_stage_rejected route={} status={} failure={} origin={}",
                route, status, cause.getClass().getName(), origin);
    }

    private static <C> void serve(HttpExchange request, PeerAuthenticator peers, Endpoint<C> route) {
        try (request) {
            if (!(request instanceof HttpsExchange secure)
                    || !"POST".equals(request.getRequestMethod())
                    || !route.path().equals(request.getRequestURI().toASCIIString())) {
                request.sendResponseHeaders(HttpURLConnection.HTTP_FORBIDDEN, -1);
                return;
            }
            var authorizations = request.getRequestHeaders().get("Authorization");
            if (authorizations == null || authorizations.size() != 1) {
                request.sendResponseHeaders(HttpURLConnection.HTTP_FORBIDDEN, -1);
                return;
            }
            // The independently provisioned deployment verifies the peer; the newly
            // decoded command is never involved in deriving that identity.
            var peer = peers.authenticate(secure.getSSLSession(), authorizations.get(0));
            if (peer.isEmpty()) {
                request.sendResponseHeaders(HttpURLConnection.HTTP_FORBIDDEN, -1);
                return;
            }
            C call;
            try {
                call = CompactionStageFrames.read(request.getRequestBody(), route.maxRequestBytes(), route.command());
            } catch (IOException | IllegalArgumentException invalid) {
                rejected(route.path(), HttpURLConnection.HTTP_BAD_REQUEST, invalid);
                request.sendResponseHeaders(HttpURLConnection.HTTP_BAD_REQUEST, -1);
                return;
            }
            final CompactionStageFrames.Frame response;
            try {
                response = route.calls().execute(peer.orElseThrow(), call);
            } catch (IOException | RuntimeException unavailable) {
                // An unavailable original does not authorize replay or a different attempt.
                rejected(route.path(), HttpURLConnection.HTTP_CONFLICT, unavailable);
                request.sendResponseHeaders(HttpURLConnection.HTTP_CONFLICT, -1);
                return;
            }
            request.getResponseHeaders().set("Content-Type", "application/json");
            request.sendResponseHeaders(HttpURLConnection.HTTP_OK, response.size());
            response.writeTo(request.getResponseBody());
        } catch (IOException disconnected) {
            // A disconnected reply is not publication or drain evidence.
        }
    }

    /** Actual bound listener address; useful for independent deployment and local qualification. */
    public InetSocketAddress address() { return server.getAddress(); }

    @Override
    public synchronized void close() {
        // Stopping sockets is not proof that callbacks have actually exited.
        // If joining times out, retain this owner for the next shutdown attempt.
        if (!stopped) {
            server.stop(0);
            stopped = true;
        }
        ExecutorDrain.shutdownAndAwait(callbacks, drainMillis);
    }
}
