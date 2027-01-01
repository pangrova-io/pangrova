package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** The submitting and recovering hosts share the deployment key but have different process identities. */
public final class LiveReceiptRecovery {
    private final String peerKey;

    public LiveReceiptRecovery(String peerKey) {
        this.peerKey = peerKey;
    }

    public String peerKey() {
        return peerKey;
    }

    public void verify(QueryOwnerEndpoint reader, QueryOwnerEndpoint original, String queryId,
            String principal, String member, String outsider) throws Exception {
        var client = HttpClient.newHttpClient();
        var endpoint = URI.create("http://127.0.0.1:" + reader.port() + "/v1/query/" + queryId + "/receipt-recovery");
        String accepted = original.routeTicket();
        assertThat(accepted).isNotBlank();
        assertThat(reader.incarnation()).isNotEqualTo(original.incarnation());
        String other;
        try (var routing = new QueryPeerRouting(peerKey)) {
            assertThat(routing.authenticatesReceipt(accepted, queryId, principal)).isTrue();
            other = routing.issue(reader, queryId, principal).routeTicket();
            assertThat(routing.authenticatesReceipt(other, queryId, principal)).isTrue();
            assertThat(other).isNotEqualTo(accepted);
        }
        // Even a correctly issued route to a different owner is not the original acceptance.
        read(client, endpoint, null, accepted, 401);
        read(client, endpoint, member, null, 404);
        read(client, endpoint, member, "not-a-route", 404);
        read(client, endpoint, outsider, accepted, 404);
        read(client, endpoint, member, other, 404);
        var expected = QueryStatusResponse.recovered(queryId, "FINISHED", null, ResultDisposition.UNAVAILABLE, null);
        var json = JsonMapperFactory.shared();
        var first = read(client, endpoint, member, accepted, 200);
        assertEquals(json.valueToTree(expected), json.readTree(first));
        assertEquals(expected, json.readValue(read(client, endpoint, member, accepted, 200), QueryStatusResponse.class));
        System.out.println("PASS only the original ticket recovered FINISHED with drained=true and no stream");
    }

    /** An authenticated acceptance alone proves neither retirement nor a terminal result. */
    public static void verifyPending(HttpClient client, URI endpoint, String member, String original) throws Exception {
        assertThat(original).isNotBlank();
        requireUnavailable(client, endpoint, member, original, "QUERY_RECOVERY_PENDING");
        System.out.println("PASS original ticket returned HTTP 503 QUERY_RECOVERY_PENDING while planning was paused");
    }

    public static void verifyMissingFrame(HttpClient client, URI endpoint, String member, String original)
            throws Exception {
        requireUnavailable(client, endpoint, member, original, PangrovaErrorCode.COORDINATOR_QUERY_REJECTED.getCode());
    }

    private static void requireUnavailable(HttpClient client, URI endpoint, String member, String original,
            String code) throws Exception {
        var error = JsonMapperFactory.shared().readTree(read(client, endpoint, member, original, 503));
        assertEquals(code, error.path("error_code").asText());
        for (String name : new String[] {"state", "drained", "result_disposition", "result_endpoint", "version"}) {
            assertThat(error.has(name)).as(name).isFalse();
        }
    }

    private static String read(HttpClient client, URI endpoint, String token, String ticket, int status)
            throws Exception {
        var request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(10)).GET();
        if (token != null) request.header("Authorization", "Bearer " + token);
        if (ticket != null) request.header(QueryOwnerEndpoint.ROUTE_HEADER, ticket);
        var response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(status, response.statusCode(), response::body);
        return response.body();
    }
}
