package org.pangrova.worker.bootstrap;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.constants.ApiVersion;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.worker.bootstrap.registration.WorkerRegistrationClient;
import org.pangrova.worker.catalog.CatalogDeploymentClient;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** The Coordinator's REST contract version must travel with worker control traffic, not only SDK traffic. */
class WorkerControlApiVersionTest {

    @Test
    void registrationAndDeploymentRequestsDeclareTheContractVersion() throws Exception {
        Map<String, String> headers = new ConcurrentHashMap<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/workers/register", exchange -> {
            headers.put("register", exchange.getRequestHeaders().getFirst(ApiVersion.HEADER_NAME));
            respond(exchange, 200, "{\"status\":\"registered\",\"coordinator_epoch\":1}");
        });
        server.createContext("/v1/workers/", exchange -> {
            headers.put("deregister", exchange.getRequestHeaders().getFirst(ApiVersion.HEADER_NAME));
            respond(exchange, 200, "{\"status\":\"deregistered\"}");
        });
        server.createContext("/v1/internal/catalog-deployments/", exchange -> {
            headers.put("deployment", exchange.getRequestHeaders().getFirst(ApiVersion.HEADER_NAME));
            respond(exchange, 500, "{}");
        });
        server.start();
        String base = "http://127.0.0.1:" + server.getAddress().getPort();
        try (var client = new WorkerRegistrationClient(base)) {
            client.register(registration("api-version-worker"));
            client.deregister("api-version-worker");
        }
        try {
            new CatalogDeploymentClient(base, "internal-secret")
                    .fetch("lance", "00000000-0000-0000-0000-0000000000a1", 1L);
        } catch (IllegalStateException expected) {
            assertEquals("Catalog deployment fetch failed with status 500", expected.getMessage());
        }
        assertEquals(3, headers.size(), "every worker control call must reach the stub");
        headers.forEach((call, header) -> {
            assertFalse(header == null || header.isBlank(), call + " omits the API version header");
            assertEquals(String.valueOf(ApiVersion.CURRENT), header, call + " declares the wrong API version");
        });
        server.stop(0);
    }

    private static WorkerRegistrationRequest registration(String workerId) {
        return new WorkerRegistrationRequest(workerId, "127.0.0.1", 0, 0, 0, 2, null, List.of(), null,
                CapabilityInventoryCodec.encode(ActualNativeCatalogue.inventory()),
                new WorkerExecutionIdentity("00000000-0000-0000-0000-000000000001",
                        "00000000-0000-0000-0000-000000000002"));
    }

    private static void respond(HttpExchange exchange, int status, String body) throws java.io.IOException {
        exchange.getRequestBody().readAllBytes();
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }
}
