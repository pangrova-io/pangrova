package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.json.JsonMapperFactory;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Use the authenticated owner route and verify the complete public projection. */
final class ProcessQualityMeasurements {
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    private final int port;
    private final String authorization;

    ProcessQualityMeasurements(IndependentLocalProcesses processes, String user, String password) {
        port = processes.coordinatorPort();
        byte[] credentials = (user + ":" + password).getBytes(StandardCharsets.UTF_8);
        authorization = "Basic " + Base64.getEncoder().encodeToString(credentials);
    }

    static ProcessQualityMeasurements owner(IndependentLocalProcesses processes) {
        return new ProcessQualityMeasurements(processes, ProcessSecurityAuthority.USER, ProcessSecurityAuthority.PASSWORD);
    }

    record Measurement(long ruleId, long committedRevision, long totalRows, long failedRows, boolean passed) {}

    static Measurement read(IndependentLocalProcesses processes, String executionId, String qualifiedTable,
            UUID tableId, long ruleId) throws Exception {
        return owner(processes).read(executionId, qualifiedTable, tableId, ruleId);
    }

    Measurement read(String executionId, String qualifiedTable, UUID tableId, long ruleId) throws Exception {
        var response = request(executionId, qualifiedTable, tableId, ruleId);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Cache-Control")).hasValue("private, no-store");
        var row = JsonMapperFactory.shared().readTree(response.body());
        assertThat(row.size()).isEqualTo(5);
        for (String property : new String[] {"rule_id", "committed_revision", "total_rows", "failed_rows"}) {
            assertThat(row.required(property).isIntegralNumber()).isTrue();
            assertThat(row.required(property).canConvertToLong()).isTrue();
        }
        assertThat(row.required("passed").isBoolean()).isTrue();
        var value = new Measurement(row.get("rule_id").longValue(), row.get("committed_revision").longValue(),
                row.get("total_rows").longValue(), row.get("failed_rows").longValue(), row.get("passed").booleanValue());
        assertThat(value.ruleId()).isEqualTo(ruleId);
        assertThat(value.committedRevision()).isGreaterThan(ruleId);
        assertThat(value.failedRows()).isBetween(0L, value.totalRows());
        assertThat(value.passed()).isEqualTo(value.failedRows() == 0);
        return value;
    }

    static void assertHidden(IndependentLocalProcesses processes, String executionId, String qualifiedTable,
            UUID tableId, long ruleId) throws Exception {
        owner(processes).assertHidden(executionId, qualifiedTable, tableId, ruleId);
    }

    void assertHidden(String executionId, String qualifiedTable, UUID tableId, long ruleId) throws Exception {
        var response = request(executionId, qualifiedTable, tableId, ruleId);
        assertThat(response.statusCode()).isEqualTo(404);
        assertThat(new String(response.body(), StandardCharsets.UTF_8))
                .doesNotContain("total_rows", "failed_rows", "commit_fingerprint", "rule_ids", "object_key");
    }

    private HttpResponse<byte[]> request(String executionId,
            String qualifiedTable, UUID tableId, long ruleId) throws Exception {
        var parts = qualifiedTable.split("\\.", -1);
        assertThat(parts).hasSize(3);
        var url = "http://127.0.0.1:" + port + "/v1/query/" + encode(executionId)
                + "/quality/" + ruleId + "?catalog=" + encode(parts[0]) + "&schema=" + encode(parts[1])
                + "&table=" + encode(parts[2]) + "&table_id=" + tableId;
        var request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(15))
                .header("Authorization", authorization).GET().build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofByteArray());
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}
