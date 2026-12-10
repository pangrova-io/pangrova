package org.pangrova.server.coordinator.http.endpoint;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.query.task.TaskStatusReceiverContext;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.StatusOnlyQueryManagerFixture;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.catalog.postgresql.source.JdbcLanceSnapshotRegistry;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.pangrova.server.coordinator.http.CoordinatorHttpServer;
import org.pangrova.server.coordinator.http.CoordinatorHttpServerContext;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

class LanceSnapshotResourceTest {

    private static DataSource dataSource;

    @BeforeAll
    static void migrateRegistry() throws Exception {
        dataSource = MigratedPostgres.create();
    }

    private CoordinatorHttpServer server;
    private HttpClient client;
    private String base;

    @BeforeEach
    void startServer() throws Exception {
        var tasks = new CoordinatorTaskTracker();
        var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
        var queries = StatusOnlyQueryManagerFixture.create(workers, tasks);
        var receiver = new TaskStatusReceiver(TaskStatusReceiverContext.withoutSpeculation(
                queries, tasks, workers, new InMemoryWriteCommitJournal()));
        var registry = new JdbcLanceSnapshotRegistry(dataSource);
        var snapshotResource = new LanceSnapshotResource(registry);
        var deps = new CoordinatorHttpServerContext(receiver, null, null, null,
                null, null, null, null, null, null, null, null, null, null, null,
                null, null, null, null, null, null, null, snapshotResource);
        server = new CoordinatorHttpServer(new InetSocketAddress("127.0.0.1", 0), deps);
        server.start();
        client = HttpClient.newHttpClient();
        base = "http://127.0.0.1:" + server.getPort();
    }

    @AfterEach
    void stopServer() throws Exception {
        if (server != null) {
            server.stop();
        }
    }

    @Test
    void registerSnapshotReturnsCreated() throws Exception {
        var body = """
                {"datasetUri":"s3://bucket/dataset","version":1,
                 "manifestPath":"_pangrova/prepared/abc.manifest",
                 "manifestSha256":"%s","schemaSha256":"%s"}
                """.formatted("a".repeat(64), "c".repeat(64));
        var request = HttpRequest.newBuilder(URI.create(base + "/v1/lance/snapshots"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(201);
        var mapper = JsonMapperFactory.create();
        var node = mapper.readTree(response.body());
        assertThat(node.get("datasetUri").textValue()).isEqualTo("s3://bucket/dataset");
        assertThat(node.get("version").longValue()).isEqualTo(1L);
        assertThat(node.get("registeredAtMs").longValue()).isGreaterThan(0);
    }

    @Test
    void registerSnapshotRejectsMissingFields() throws Exception {
        var body = """
                {"datasetUri":"","version":1,
                 "manifestPath":"path","manifestSha256":"%s","schemaSha256":"%s"}
                """.formatted("a".repeat(64), "b".repeat(64));
        var request = HttpRequest.newBuilder(URI.create(base + "/v1/lance/snapshots"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(400);
    }

    @Test
    void malformedDigestIsRejectedBeforePersistence() throws Exception {
        var body = """
                {"datasetUri":"s3://bucket/dataset","version":1,"manifestPath":"path",
                 "manifestSha256":"not-a-digest","schemaSha256":"%s"}
                """.formatted("b".repeat(64));
        assertThat(post(body).statusCode()).isEqualTo(400);
    }

    @Test
    void listSnapshotsReturnsRegisteredOnes() throws Exception {
        var body = """
                {"datasetUri":"s3://bucket/ds","version":5,
                 "manifestPath":"_pangrova/prepared/x.manifest",
                 "manifestSha256":"%s","schemaSha256":"%s"}
                """.formatted("a".repeat(64), "b".repeat(64));
        var post = HttpRequest.newBuilder(URI.create(base + "/v1/lance/snapshots"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        client.send(post, HttpResponse.BodyHandlers.discarding());

        var get = HttpRequest.newBuilder(
                URI.create(base + "/v1/lance/snapshots?dataset=s3://bucket/ds"))
                .GET().build();
        var response = client.send(get, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        var mapper = JsonMapperFactory.create();
        var node = mapper.readTree(response.body());
        assertThat(node.get("results").size()).isEqualTo(1);
        assertThat(node.get("results").get(0).get("version").longValue()).isEqualTo(5L);
    }

    @Test
    void conflictingRegistrationReturnsConflictInsteadOfAFalseSuccess() throws Exception {
        var first = """
                {"datasetUri":"s3://bucket/conflict","version":2,
                 "manifestPath":"path-a","manifestSha256":"%s","schemaSha256":"%s"}
                """.formatted("a".repeat(64), "b".repeat(64));
        var second = """
                {"datasetUri":"s3://bucket/conflict","version":2,
                 "manifestPath":"path-b","manifestSha256":"%s","schemaSha256":"%s"}
                """.formatted("c".repeat(64), "d".repeat(64));
        assertThat(post(first).statusCode()).isEqualTo(201);
        var replay = post(first);
        assertThat(replay.statusCode()).isEqualTo(201);
        var conflict = post(second);
        assertThat(conflict.statusCode()).isEqualTo(409);
        assertThat(flatError(conflict).get("error_code").textValue()).isEqualTo("REST_CONFLICT");

        var list = client.send(HttpRequest.newBuilder(
                URI.create(base + "/v1/lance/snapshots?dataset=s3://bucket/conflict"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(list.statusCode()).isEqualTo(200);
        assertThat(JsonMapperFactory.create().readTree(list.body())
                .get("results").get(0).get("manifestPath").textValue()).isEqualTo("path-a");
    }

    private HttpResponse<String> post(String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base + "/v1/lance/snapshots"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void listSnapshotsRequiresDatasetParam() throws Exception {
        var get = HttpRequest.newBuilder(URI.create(base + "/v1/lance/snapshots"))
                .GET().build();
        var response = client.send(get, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(flatError(response).get("message").textValue())
                .isEqualTo("dataset query parameter is required");
    }

    /**
     * Rejections must be the platform's single flat error body so a client can classify them
     * without knowing this endpoint; a resource-local key such as "error" is not a contract.
     */
    private com.fasterxml.jackson.databind.JsonNode flatError(HttpResponse<String> response) throws Exception {
        var node = JsonMapperFactory.create().readTree(response.body());
        assertThat(node.has("error")).isFalse();
        assertThat(node.get("error_code").textValue()).isNotBlank();
        assertThat(node.get("error_type").textValue()).isNotBlank();
        assertThat(node.get("message").textValue()).isNotBlank();
        return node;
    }

    @Test
    void listSnapshotsReturnsEmptyForUnknownDataset() throws Exception {
        var get = HttpRequest.newBuilder(
                URI.create(base + "/v1/lance/snapshots?dataset=s3://unknown"))
                .GET().build();
        var response = client.send(get, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        var mapper = JsonMapperFactory.create();
        var node = mapper.readTree(response.body());
        assertThat(node.get("results").size()).isEqualTo(0);
    }

}
