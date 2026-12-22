package org.pangrova.worker.http.endpoint;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class LanceFinalizationResourceTest {
    @Test
    void rejectsRequestsWithoutMutualTlsBeforeReadingTheCommand() throws Exception {
        var endpoint = new LanceFinalizationResource((caller, command) -> {
            throw new AssertionError("Original invocation must not be resolved without mutual TLS");
        }, 1);
        requireMutualTls(endpoint::execute);
        requireMutualTls(endpoint::readReply);
    }

    @Test
    void recordedPlannerRequiresMutualTlsBeforeReadingItsLocator() throws Exception {
        var endpoint = new LanceRecordedPlanningResource((caller, locator) -> {
            throw new AssertionError("Original planning must not be resolved without mutual TLS");
        }, 1);
        requireMutualTls(endpoint::prepare);
    }

    @FunctionalInterface
    private interface PrivateRequest {
        void send(HttpServletRequest request, HttpServletResponse response, InputStream body) throws Exception;
    }

    private static void requireMutualTls(PrivateRequest endpoint) throws Exception {
        var unread = new InputStream() {
            @Override public int read() { throw new AssertionError("Request body must not be read"); }
        };
        for (boolean secure : new boolean[]{false, true}) {
            var status = new AtomicInteger();
            var request = model(HttpServletRequest.class, (object, method, args) -> switch (method.getName()) {
                case "isSecure" -> secure;
                case "getAttribute" -> null;
                default -> throw new AssertionError(method);
            });
            var response = model(HttpServletResponse.class, (object, method, args) -> {
                assertThat(method.getName()).isEqualTo("sendError");
                status.set((Integer) args[0]);
                return null;
            });
            endpoint.send(request, response, unread);
            assertThat(status.get()).isEqualTo(HttpServletResponse.SC_FORBIDDEN);
        }
    }

    private static <T> T model(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
