package org.pangrova.server.coordinator.http.endpoint;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.StatusOnlyQueryManagerFixture;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;

/**
 * Integration test for the bounded Web UI query listing. Starts an embedded Jetty + Jersey server
 * and verifies that paging walks every caller-owned query exactly once and that offsets outside
 * the bounded projection are rejected.
 */
class WebUiResourceQueryPagingTest {

    private static Server server;
    private static int port;
    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
            .proxy(ProxySelector.of(null))
            .connectTimeout(Duration.ofSeconds(10)).build();
    private static final ObjectMapper MAPPER = JsonMapperFactory.create();
    private static QueryManager queryManager;

    @BeforeAll
    static void startServer() throws Exception {
        queryManager = StatusOnlyQueryManagerFixture.create(
                new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry()),
                new CoordinatorTaskTracker());

        ResourceConfig config = new ResourceConfig();
        config.register(new WebUiResource(queryManager, null, null, null));
        config.register(CoordinatorExceptionMapper.class);
        config.register(JacksonFeature.class);

        ServletContextHandler handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
        handler.setContextPath("/");
        handler.addServlet(new ServletHolder(new ServletContainer(config)), "/*");

        server = EmbeddedHttpServerFactory.create(0, handler);
        server.start();
        port = EmbeddedHttpServerFactory.getPort(server);
    }

    @AfterAll
    static void stopServer() throws Exception {
        if (server != null) {
            server.stop();
        }
    }

    @Test
    void pagingWalksEveryOwnedQueryExactlyOnce() throws Exception {
        for (int i = 0; i < 5; i++) {
            QueryStateMachine sm = new QueryStateMachine();
            sm.tryTransition(QueryState.PLANNING);
            queryManager.registerStateMachine("webui-page-" + i, sm);
        }

        List<String> walked = new ArrayList<>();
        int totalCount = -1;
        String pageToken = "0";
        while (pageToken != null) {
            HttpResponse<String> response = sendGet("/api/queries?pageSize=2&pageToken=" + pageToken);
            assertThat(response.statusCode()).isEqualTo(200);

            totalCount = Integer.parseInt(response.headers().firstValue("X-Total-Count").orElseThrow());
            List<Map<String, Object>> queries = MAPPER.readValue(response.body(), new TypeReference<>() {});
            assertThat(queries.size()).isLessThanOrEqualTo(2);
            queries.forEach(query -> walked.add((String) query.get("queryId")));

            var next = response.headers().firstValue("X-Next-Page-Token");
            if (walked.size() < totalCount) {
                assertThat(next).isPresent();
                assertThat(queries).isNotEmpty();
            } else {
                assertThat(next).isEmpty();
            }
            pageToken = next.orElse(null);
        }

        assertThat(totalCount).isEqualTo(5);
        assertThat(walked).doesNotHaveDuplicates();
        assertThat(walked).hasSize(5);
        for (int i = 0; i < 5; i++) {
            assertThat(walked).contains("webui-page-" + i);
        }
    }

    @Test
    void pageTokensOutsideTheBoundedProjectionAreRejected() throws Exception {
        assertThat(flatError(sendGet("/api/queries?pageToken=-1"), 400).get("error_code").textValue())
                .isEqualTo("REST_BAD_REQUEST");
        assertThat(flatError(sendGet("/api/queries?pageToken=10001"), 400).get("error_code").textValue())
                .isEqualTo("REST_BAD_REQUEST");
    }

    /** The profile route reports an unavailable service as a readable failure, not an empty body. */
    @Test
    void profileWithoutServiceIsAFlatContractFailure() throws Exception {
        assertThat(flatError(sendGet("/api/queries/any-query/profile"), 503)
                .get("error_code").textValue()).isEqualTo("REST_SERVICE_UNAVAILABLE");
    }

    /**
     * Every {@code /api} rejection must use the one flat body the rest of the coordinator emits,
     * otherwise a client needs a second classifier for the Web UI routes.
     */
    private static com.fasterxml.jackson.databind.JsonNode flatError(HttpResponse<String> response, int status)
            throws Exception {
        assertThat(response.statusCode()).isEqualTo(status);
        var node = MAPPER.readTree(response.body());
        assertThat(node.has("error")).isFalse();
        assertThat(node.get("error_code").textValue()).isNotBlank();
        assertThat(node.get("error_type").textValue()).isNotBlank();
        assertThat(node.get("message").textValue()).isNotBlank();
        return node;
    }

    private static HttpResponse<String> sendGet(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + port + path))
                .GET()
                .build();
        return HTTP_CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
