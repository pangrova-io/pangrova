package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.persistence.catalog.api.exception.LanceSnapshotConflictException;
import org.pangrova.persistence.catalog.api.source.LanceSnapshotRegistry.RegisteredSnapshot;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.bearer;
import static org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.execute;

/** Exact producer receipts through the real secured Coordinator and Meta state machine. */
final class LiveLanceSnapshotDeclarations {
    private static final String DATASET = "s3://bucket/dataset";
    private static final String PRODUCER = "lake-producer";
    private static final String MANIFEST = "_pangrova/prepared/abc.manifest";
    private static final String DIGEST = "a".repeat(64);
    private static final String SCHEMA = "c".repeat(64);

    private LiveLanceSnapshotDeclarations() {}

    static void verify(CoordinatorBootstrap host, SignedOidcIssuer issuer, boolean restart) throws Exception {
        var client = HttpClient.newHttpClient();
        var producer = issuer.token("pangrova", true, PRODUCER);
        var member = issuer.token("pangrova", true, "lake-owner");
        var endpoint = URI.create("http://127.0.0.1:" + host.getHttpPort() + "/v1/lance/snapshots");
        var list = URI.create(endpoint + "?dataset=" + DATASET);
        var unknown = URI.create(endpoint + "?dataset=s3://unknown");
        var registry = new MetaLanceSnapshotRegistry(host.metaRuntime(), "tenant", PRODUCER);
        execute(client, HttpRequest.newBuilder(list).GET(), 401);
        execute(client, bearer(HttpRequest.newBuilder(list).GET(), member), 403);
        execute(client, bearer(post(endpoint, 2, MANIFEST, DIGEST, SCHEMA), member), 403);
        assertThat(results(client, producer, unknown).size()).isZero();
        if (!restart) {
            var missing = execute(client, bearer(HttpRequest.newBuilder(endpoint).GET(), producer), 400);
            assertThat(error(missing).get("message").asText()).isEqualTo("dataset query parameter is required");
            execute(client, bearer(post(endpoint, 1, MANIFEST, "not-a-digest", SCHEMA), producer), 400);
            execute(client, bearer(post(endpoint, 1, "", DIGEST, SCHEMA), producer), 400);
            assertThat(results(client, producer, list).size()).isZero();
            for (var version : new int[] {5, 1, 2}) {
                var body = execute(client, bearer(post(endpoint, version, MANIFEST, DIGEST, SCHEMA), producer), 201);
                var saved = JsonMapperFactory.create().readTree(body);
                assertThat(saved.get("datasetUri").asText()).isEqualTo(DATASET);
                assertThat(saved.get("version").asLong()).isEqualTo(version);
                assertThat(saved.get("registeredAtMs").asLong()).isPositive();
            }
        }
        var other = RegisteredSnapshot.fromExternal("s3://bucket/second", 2L, "second/path",
                "aabbccdd".repeat(8), "ccddffee".repeat(8));
        if (!restart) {
            var first = registry.register(other);
            assertThat(registry.register(other)).isEqualTo(first);
            var changed = RegisteredSnapshot.fromExternal(other.datasetUri(), 2L, "another/path",
                    other.manifestSha256(), other.schemaSha256());
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> registry.register(changed))
                    .isInstanceOf(LanceSnapshotConflictException.class);
        }
        var second = registry.listByDataset(other.datasetUri());
        assertThat(second).hasSize(1);
        assertThat(second.get(0).manifestPath()).isEqualTo(other.manifestPath());
        assertThat(second.get(0).manifestSha256()).isEqualTo(other.manifestSha256());
        assertThat(second.get(0).schemaSha256()).isEqualTo(other.schemaSha256());
        assertThat(second.get(0).registeredAtMs()).isPositive();
        var before = results(client, producer, list);
        assertThat(before.size()).isEqualTo(3);
        assertThat(before.get(0).get("version").asLong()).isOne();
        assertThat(before.get(1).get("version").asLong()).isEqualTo(2);
        assertThat(before.get(2).get("version").asLong()).isEqualTo(5);
        var replay = execute(client, bearer(post(endpoint, 2, MANIFEST, DIGEST, SCHEMA), producer), 201);
        assertThat(JsonMapperFactory.create().readTree(replay)).isEqualTo(before.get(1));
        for (var changed : new HttpRequest.Builder[] {
                post(endpoint, 2, "path-b", DIGEST, SCHEMA),
                post(endpoint, 2, MANIFEST, "b".repeat(64), SCHEMA),
                post(endpoint, 2, MANIFEST, DIGEST, "e".repeat(64))}) {
            var conflict = execute(client, bearer(changed, producer), 409);
            assertThat(error(conflict).get("error_code").asText()).isEqualTo("REST_CONFLICT");
        }
        assertThat(results(client, producer, list)).isEqualTo(before);
        var exact = registry.find(DATASET, 2).orElseThrow();
        assertThat(exact.manifestPath()).isEqualTo(MANIFEST);
        assertThat(exact.manifestSha256()).isEqualTo(DIGEST);
        assertThat(exact.schemaSha256()).isEqualTo(SCHEMA);
        assertThat(exact.registeredAtMs()).isEqualTo(before.get(1).get("registeredAtMs").asLong());
        assertThat(registry.find(DATASET, 99)).isEmpty();
        System.out.println("PASS external Lance snapshots tenant, role, ordered versions, point read, exact replay "
                + "and unchanged conflict receipts restart=" + restart);
    }

    private static HttpRequest.Builder post(URI endpoint, int version, String manifest, String digest, String schema) {
        var body = """
                {"datasetUri":"%s","version":%d,"manifestPath":"%s","manifestSha256":"%s","schemaSha256":"%s"}
                """.formatted(DATASET, version, manifest, digest, schema);
        return HttpRequest.newBuilder(endpoint).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
    }

    private static JsonNode results(HttpClient client, String token, URI endpoint) throws Exception {
        var list = execute(client, bearer(HttpRequest.newBuilder(endpoint).GET(), token), 200);
        return JsonMapperFactory.create().readTree(list).get("results");
    }

    private static JsonNode error(String body) throws Exception {
        var node = JsonMapperFactory.create().readTree(body);
        assertThat(node.has("error")).isFalse();
        assertThat(node.get("error_code").asText()).isNotBlank();
        assertThat(node.get("error_type").asText()).isNotBlank();
        assertThat(node.get("message").asText()).isNotBlank();
        return node;
    }
}
