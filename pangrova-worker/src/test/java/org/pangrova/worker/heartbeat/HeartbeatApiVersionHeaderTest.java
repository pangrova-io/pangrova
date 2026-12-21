package org.pangrova.worker.heartbeat;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.constants.ApiVersion;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.worker.HeartbeatRequest;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Heartbeat traffic is the highest-volume worker call, so its contract version must be explicit. */
class HeartbeatApiVersionHeaderTest {

    private static final WorkerExecutionIdentity IDENTITY = new WorkerExecutionIdentity(
            "00000000-0000-0000-0000-0000000000d1", "00000000-0000-0000-0000-0000000000e1");

    @Test
    void heartbeatDeclaresTheContractVersion() throws Exception {
        AtomicReference<String> header = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/worker/heartbeat", exchange -> {
            header.set(exchange.getRequestHeaders().getFirst(ApiVersion.HEADER_NAME));
            exchange.getRequestBody().readAllBytes();
            byte[] body = "{\"status\":\"ok\",\"coordinator_epoch\":1}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (var output = exchange.getResponseBody()) {
                output.write(body);
            }
        });
        server.start();
        ScheduledExecutorService scheduler = new ScheduledThreadPoolExecutor(1);
        var sender = new HeartbeatSender(
                new HeartbeatConfig("http://127.0.0.1:" + server.getAddress().getPort(), "w-version", 1000),
                () -> new HeartbeatRequest("w-version", "NONE", 0.1, 0, 1024, IDENTITY), scheduler);
        try {
            sender.sendHeartbeat();
            assertEquals(String.valueOf(ApiVersion.CURRENT), header.get());
        } finally {
            sender.stop();
            scheduler.shutdownNow();
            server.stop(0);
        }
    }
}
