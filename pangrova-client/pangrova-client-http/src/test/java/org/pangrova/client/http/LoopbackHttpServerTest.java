package org.pangrova.client.http;

import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class LoopbackHttpServerTest {
    @Test
    void closesActualNonDaemonRequestWorkerAfterServingALoopbackRequest() throws Exception {
        var worker = new AtomicReference<Thread>();
        var owner = LoopbackHttpServer.start();
        try {
            owner.server().createContext("/ready", exchange -> {
                worker.set(Thread.currentThread());
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            });
            var connection = (HttpURLConnection) URI.create(
                    "http://127.0.0.1:" + owner.port() + "/ready").toURL().openConnection();
            try {
                connection.setConnectTimeout(5_000);
                connection.setReadTimeout(5_000);
                assertThat(connection.getResponseCode()).isEqualTo(204);
            } finally {
                connection.disconnect();
            }
            assertThat(worker.get()).isNotNull();
            assertThat(worker.get().isDaemon()).isFalse();
        } finally {
            owner.close();
        }
        assertThat(owner.executorTerminated()).isTrue();
        worker.get().join(5_000);
        assertThat(worker.get().isAlive()).isFalse();
        owner.close(); // Repeated shutdown does not create a new owner.
        assertThat(owner.executorTerminated()).isTrue();
    }
}
