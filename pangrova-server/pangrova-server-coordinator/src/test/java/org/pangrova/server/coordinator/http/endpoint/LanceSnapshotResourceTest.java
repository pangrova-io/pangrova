package org.pangrova.server.coordinator.http.endpoint;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.query.task.TaskStatusReceiverContext;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.StatusOnlyQueryManagerFixture;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.pangrova.server.coordinator.http.CoordinatorHttpServer;
import org.pangrova.server.coordinator.http.CoordinatorHttpServerContext;
import org.pangrova.server.coordinator.http.endpoint.exception.SnapshotConflictException;

class LanceSnapshotResourceTest {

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
        var registry = new InMemoryLanceSnapshotRegistry();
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
                 "manifestSha256":"aabb","schemaSha256":"ccdd"}
                """;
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
                 "manifestPath":"path","manifestSha256":"aa","schemaSha256":"bb"}
                """;
        var request = HttpRequest.newBuilder(URI.create(base + "/v1/lance/snapshots"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(400);
    }

    @Test
    void listSnapshotsReturnsRegisteredOnes() throws Exception {
        var body = """
                {"datasetUri":"s3://bucket/ds","version":5,
                 "manifestPath":"_pangrova/prepared/x.manifest",
                 "manifestSha256":"aa","schemaSha256":"bb"}
                """;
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
                 "manifestPath":"path-a","manifestSha256":"aa","schemaSha256":"bb"}
                """;
        var second = """
                {"datasetUri":"s3://bucket/conflict","version":2,
                 "manifestPath":"path-b","manifestSha256":"cc","schemaSha256":"dd"}
                """;
        assertThat(post(first).statusCode()).isEqualTo(201);
        var replay = post(first);
        assertThat(replay.statusCode()).isEqualTo(201);
        assertThat(post(second).statusCode()).isEqualTo(409);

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

    /** Simple in-memory registry for testing. */
    static final class InMemoryLanceSnapshotRegistry implements LanceSnapshotRegistry {
        private final List<RegisteredSnapshot> snapshots = new ArrayList<>();

        @Override
        public synchronized RegisteredSnapshot register(RegisteredSnapshot snapshot) {
            for (var existing : snapshots) {
                if (existing.datasetUri().equals(snapshot.datasetUri())
                        && existing.version() == snapshot.version()) {
                    if (!existing.manifestPath().equals(snapshot.manifestPath())
                            || !existing.manifestSha256().equals(snapshot.manifestSha256())
                            || !existing.schemaSha256().equals(snapshot.schemaSha256())) {
                        throw new SnapshotConflictException(
                                "Lance snapshot is already registered with different content");
                    }
                    return existing;
                }
            }
            snapshots.add(snapshot);
            return snapshot;
        }

        @Override
        public synchronized List<RegisteredSnapshot> listByDataset(String datasetUri) {
            return snapshots.stream()
                    .filter(s -> s.datasetUri().equals(datasetUri))
                    .toList();
        }
    }
}
