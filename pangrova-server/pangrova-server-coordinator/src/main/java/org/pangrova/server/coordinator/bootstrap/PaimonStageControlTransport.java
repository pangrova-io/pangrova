package org.pangrova.server.coordinator.bootstrap;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsExchange;
import com.sun.net.httpserver.HttpsServer;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.coordinator.query.statement.PaimonWorkerStageOperations;
import org.pangrova.protocol.catalog.PaimonStageExchange;
import org.pangrova.protocol.catalog.PaimonStageMessages;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSession;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.HttpURLConnection;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

/**
 * Dedicated HTTPS listener for the existing Paimon stage protocol. The deployment supplies
 * TLS identity and a peer authenticator independent of ordinary cluster credentials.
 * This listener cannot infer any Worker identity from command data or dispatch a stage.
 */
@Internal
public final class PaimonStageControlTransport implements CoordinatorCompactionDeployment.StageControlLifetime {
    private final HttpsServer server;
    private final ExecutorService callbacks;
    private final long drainMillis;
    private boolean stopped;

    private PaimonStageControlTransport(HttpsServer server, ExecutorService callbacks, long drainMillis) {
        this.server = server;
        this.callbacks = callbacks;
        this.drainMillis = drainMillis;
    }

    /** Exact peer authentication is owned by the trusted deployment's independently provisioned authority. */
    @FunctionalInterface
    public interface PeerAuthenticator {
        Optional<PaimonWorkerStageOperations.Peer> authenticate(SSLSession session, String authorization);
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

    public static PaimonStageControlTransport start(Settings settings, PeerAuthenticator peers,
            PaimonWorkerStageOperations operations) {
        return start(settings, peers, Objects.requireNonNull(operations, "stage authority")::execute);
    }

    @FunctionalInterface
    interface StageCalls {
        PaimonStageMessages.Frame execute(PaimonWorkerStageOperations.Peer peer,
                PaimonStageMessages.Call call) throws IOException;
    }

    static PaimonStageControlTransport start(Settings settings, PeerAuthenticator peers, StageCalls calls) {
        Objects.requireNonNull(settings, "stage listener settings");
        Objects.requireNonNull(peers, "deployment peer authentication");
        Objects.requireNonNull(calls, "stage authority");
        var callbacks = ManagedExecutorFactory.newBoundedThreadPool(
                "paimon-stage-control", settings.threads(), settings.queue());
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
        var transport = new PaimonStageControlTransport(server, callbacks, settings.drainTimeout().toMillis());
        try {
            server.setHttpsConfigurator(new HttpsConfigurator(settings.tls()));
            server.setExecutor(callbacks);
            server.createContext(PaimonStageExchange.PATH, exchange ->
                    ExecutorDrain.runOwned(callbacks, () -> serve(exchange, peers, calls)));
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

    private static void serve(HttpExchange request, PeerAuthenticator peers, StageCalls calls) {
        try (request) {
            if (!(request instanceof HttpsExchange secure)
                    || !"POST".equals(request.getRequestMethod())
                    || !PaimonStageExchange.PATH.equals(request.getRequestURI().toASCIIString())) {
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
            PaimonStageMessages.Call call;
            try {
                call = PaimonStageMessages.read(request.getRequestBody(), PaimonStageExchange.MAX_COMMAND_BYTES,
                        PaimonStageMessages.Call.class);
            } catch (IOException | IllegalArgumentException invalid) {
                request.sendResponseHeaders(HttpURLConnection.HTTP_BAD_REQUEST, -1);
                return;
            }
            final PaimonStageMessages.Frame response;
            try {
                response = calls.execute(peer.orElseThrow(), call);
            } catch (IOException | RuntimeException unavailable) {
                // An unavailable original does not authorize replay or a different attempt.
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
