package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogSnapshotCommit;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.rest.RESTCatalog;
import org.apache.paimon.rest.ResourcePaths;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.connector.paimon.PaimonCatalogCommitHandler;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCatalogAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Actual Paimon 1.4.1 HTTP client and callback, with one private loopback credential per independent owner. */
final class PaimonCatalogWireHarness implements AutoCloseable {
    private final HttpServer server;
    private final Options options;
    private final String token = UUID.randomUUID().toString();
    private volatile int status;
    private final java.util.concurrent.atomic.AtomicBoolean loseNext = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile boolean replyLost;

    PaimonCatalogWireHarness(JdbcPaimonCatalogAuthority authority, ExecutionAnchor owner) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        options = Options.fromMap(Map.of("uri", "http://127.0.0.1:" + server.getAddress().getPort(),
                "token", token, "token.provider", org.apache.paimon.rest.auth.AuthProviderEnum.BEAR.identifier(),
                "prefix", "authority-test", "warehouse", "paimon-test"));
        String path = ResourcePaths.forCatalogProperties(options).commitTable("db", "docs");
        server.createContext("/", request -> receive(request, path, authority, owner));
        server.start();
    }

    private void receive(HttpExchange exchange, String path, JdbcPaimonCatalogAuthority authority, ExecutionAnchor owner)
            throws IOException {
        try (exchange) {
            if (!"POST".equals(exchange.getRequestMethod()) || !path.equals(exchange.getRequestURI().getRawPath())) {
                respond(exchange, 404, "{}");
                return;
            }
            if (!("Bearer " + token).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                respond(exchange, 401, "{}");
                return;
            }
            try {
                var response = PaimonCatalogCommitHandler.commit("db", "docs", exchange.getRequestBody(),
                        incoming -> authority.publishPrepared(owner, incoming));
                if (response.isSuccess() && authority.preparedForReplay(owner).isEmpty()) {
                    throw new AssertionError("The accepted original request must remain recoverable");
                }
                if (response.isSuccess() && loseNext.compareAndSet(true, false)) {
                    replyLost = true;
                    respond(exchange, 503, "{\"message\":\"Injected lost catalog success response\"}");
                    return;
                }
                respond(exchange, 200, JsonSerdeUtil.toJson(response));
            } catch (SecurityException | org.pangrova.security.api.exception.AccessDeniedException denied) {
                respond(exchange, 403, "{\"message\":\"Denied Paimon commit\"}");
            } catch (IllegalArgumentException invalid) {
                respond(exchange, 400, "{\"message\":\"Invalid Paimon request\"}");
            } catch (RuntimeException invalid) {
                respond(exchange, 500, "{\"message\":\"Catalog commit failed\"}");
                throw invalid;
            }
        }
    }

    private void respond(HttpExchange exchange, int code, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        status = code;
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(code, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    boolean commit(PaimonCatalogProposal p) throws Exception {
        return commit(p, false);
    }

    boolean commitWithDifferentStatistics(PaimonCatalogProposal p) throws Exception {
        return commit(p, true);
    }

    private boolean commit(PaimonCatalogProposal p, boolean different) throws Exception {
        status = 0;
        var request = JsonSerdeUtil.fromJson(new String(p.requestWire(), StandardCharsets.UTF_8), CommitTableRequest.class);
        try (var sdk = transport(UUID.fromString(request.getTableId()))) {
            return sdk.commit(request.getBaseSnapshotUuid(), request.getSnapshot(), "main", different
                    ? List.of(new PartitionStatistics(Map.of("p", "x"), 1, 4, 1, 10, 1))
                    : request.getStatistics());
        }
    }

    CatalogSnapshotCommit transport(UUID tableUuid) {
        return new CatalogSnapshotCommit(new RESTCatalog(CatalogContext.create(options), false),
                Identifier.create("db", "docs"), tableUuid.toString());
    }

    void loseNextAcceptedReply() { loseNext.set(true); }
    boolean replyLost() { return replyLost; }

    int lastStatus() { return status; }

    @Override public void close() { server.stop(0); }
}
