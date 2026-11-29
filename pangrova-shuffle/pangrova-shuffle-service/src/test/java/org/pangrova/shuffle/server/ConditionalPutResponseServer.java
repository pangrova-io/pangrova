package org.pangrova.shuffle.server;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/** Supplies a specific S3 wire response to the real SDK for conditional-write conflict tests. */
final class ConditionalPutResponseServer implements AutoCloseable {
    private final HttpServer server;
    private final AtomicInteger puts = new AtomicInteger();
    private final AtomicInteger reads = new AtomicInteger();

    ConditionalPutResponseServer(int status, String code, byte[] existing) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().transferTo(OutputStream.nullOutputStream());
                if ("PUT".equals(exchange.getRequestMethod())) {
                    puts.incrementAndGet();
                    sendError(exchange, status, code);
                } else if ("GET".equals(exchange.getRequestMethod())) {
                    reads.incrementAndGet();
                    if (existing == null) {
                        sendError(exchange, 404, "NoSuchKey");
                    } else {
                        exchange.sendResponseHeaders(200, existing.length);
                        exchange.getResponseBody().write(existing);
                    }
                } else {
                    sendError(exchange, 405, "MethodNotAllowed");
                }
            }
        });
        server.start();
    }

    private static void sendError(HttpExchange exchange, int status, String code) throws IOException {
        byte[] body = ("<Error><Code>" + code + "</Code><Message>" + code
                + "</Message><RequestId>fixture</RequestId></Error>").getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.getResponseHeaders().set("x-amz-request-id", "fixture");
        exchange.sendResponseHeaders(status, body.length);
        exchange.getResponseBody().write(body);
    }

    URI endpoint() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    int puts() {
        return puts.get();
    }

    int reads() {
        return reads.get();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
