package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.transport.client.FlightResultFetcher;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/** Real Coordinator Bootstrap, OIDC, HTTP and versioned journal for the Rust host qualification. */
public final class LiveMetaQueryHost {
    private static final String WRITER = "dedicated-meta-host";
    private static final String READER = "dedicated-history-reader";
    private static final String PRINCIPAL = "lake-owner";
    private static final String TENANT = "tenant-a";
    private static final String SESSIONS = "/v1/sql-sessions";
    private static final Duration CALL = Duration.ofSeconds(10);

    public static final ObjectLocation CATALOG = location("catalog-config");
    public static final ObjectLocation FRAMES = location("source-frame");

    private LiveMetaQueryHost() {}

    private static ObjectLocation location(String purpose) {
        return ObjectLocation.forRoot(purpose, StorageType.S3, "s3://bucket/private/" + purpose,
                "https://fixture.invalid", "us-east-1", Map.of(), Map.of());
    }

    /** Both Coordinators own distinct accessors. The observer outlives both and reads exact versions only. */
    public record JournalStorage(ObjectLocation location, Supplier<ObjectStoreAccessorProvider> newProvider,
            Supplier<ObjectStoreAccessorProvider> unusedProvider, Supplier<List<ExactObjectRevision>> inventory,
            BiFunction<ExactObjectRevision, Duration, byte[]> readExact) {
        List<ExactObjectRevision> versions() {
            return inventory.get();
        }
    }

    public record Published(CoordinatorProcessIdentity identity, UUID sessionId, LiveQueryJournalReadback journal) {
        public void requireClosed(MetaClient issuer, MetaRoute sourceRoute) {
            var reader = issuer.sourceIssuerAuthority(sourceRoute);
            var deadline = MetaCallDeadline.absoluteAfter(CALL);
            var workflow = MetaCallDeadline.start(deadline, CALL);
            var actor = reader.currentIssuerActor(deadline, workflow);
            var result = reader.readClosedHead(new SourceIssuerIntentCodec.Owner(TENANT, PRINCIPAL),
                    sessionId, actor, deadline, workflow);
            assertInstanceOf(SourceIssuerAuthorityClient.VerifiedSessionRead.class, result).requireClosedHead(workflow);
        }
    }

    public record Configuration(Path directory, MetaDeploymentSettings.CoordinatorIdentity identity,
            MetaSqlSessionSettings sessions, JournalStorage storage, Consumer<CoordinatorProcessIdentity> enroll) {}

    @FunctionalInterface
    private interface Verification<T> {
        T run(CoordinatorBootstrap host, CoordinatorProcessIdentity identity, SignedOidcIssuer issuer) throws Exception;
    }

    public static Published verify(Configuration setup) throws Exception {
        return withHost(WRITER, setup, (host, identity, issuer) -> {
            int port = host.getHttpPort();
            var sessionId = verifySessions(issuer, port);
            assertThat(setup.storage().versions()).isEmpty();
            return new Published(identity, sessionId, verifyShowCatalogs(issuer, port, setup.storage(), host));
        });
    }

    /** Serve a diagnostic read on a separately enrolled Coordinator with no local copy of the submitted query. */
    public static void verifyHistory(Configuration setup, Published original) throws Exception {
        withHost(READER, setup, (host, identity, issuer) -> {
            assertThat(identity.getCoordinatorId()).isNotEqualTo(original.identity().getCoordinatorId());
            assertThat(identity.getIncarnation()).isNotEqualTo(original.identity().getIncarnation());
            String id = original.journal().grant().executionId();
            assertThat(host.getQueryManager().getStateMachine(id)).isNull();
            var client = HttpClient.newHttpClient();
            String base = "http://127.0.0.1:" + host.getHttpPort() + "/v1/query/";
            var path = URI.create(base + id + "/state?history=true");
            var member = issuer.token("pangrova", true, PRINCIPAL);
            var outsider = issuer.token("pangrova", true, "lake-owne");
            execute(client, HttpRequest.newBuilder(path).GET(), 401);
            execute(client, bearer(HttpRequest.newBuilder(path).GET(), outsider), 403);
            var missing = URI.create(base + UUID.randomUUID() + "/state?history=true");
            execute(client, bearer(HttpRequest.newBuilder(missing).GET(), member), 404);
            var body = execute(client, bearer(HttpRequest.newBuilder(path).GET(), member), 200);
            var json = JsonMapperFactory.shared();
            assertEquals(json.valueToTree(Map.of("query_id", id, "state", "FINISHED")), json.readTree(body));
            assertThat(host.getQueryManager().getStateMachine(id)).isNull();
            System.out.println("PASS history 401/403/404 and exact query_id plus FINISHED without local state");
            assertThat(setup.storage().versions()).isEqualTo(original.journal().versions());
            return identity;
        });
    }

    private static <T> T withHost(String id, Configuration setup, Verification<T> verification) throws Exception {
        var selected = setup.identity();
        var storage = setup.storage();
        try (var issuer = new SignedOidcIssuer()) {
            var ledger = setup.directory().resolve(id);
            var config = dedicatedQueryConfig(issuer, id);
            var host = new CoordinatorBootstrap(config, ledger);
            host.configureMetaDeployment(selected);
            host.configureMetaSqlSession(setup.sessions());
            host.configureMetaQueryJournalProvider(storage.location(), storage.newProvider().get());
            host.configureMetaCatalogConfigProvider(CATALOG, storage.unusedProvider().get());
            host.configureMetaSourceFrameProvider(FRAMES, storage.unusedProvider().get());
            ProcessIncarnationStore.Identity process;
            T result;
            var starter = ManagedExecutorFactory.newSingleThreadExecutor("rust-meta-query-host");
            try {
                var started = starter.submit(host::start);
                process = await().atMost(CALL).ignoreException(IOException.class).until(() -> {
                    if (started.isDone()) {
                        started.get();
                        throw new AssertionError("Host started without enrollment");
                    }
                    return ProcessIncarnationStore.readPublishedIdentity(ledger);
                }, Objects::nonNull);
                assertThat(host.isStarted()).isFalse();
                var identity = CoordinatorProcessIdentity.newBuilder().setCoordinatorId(id)
                        .setIncarnation(process.incarnationId()).build();
                setup.enroll().accept(identity);
                Files.createFile(selected.enrollmentReadyDirectory().resolve(process.ownershipDomainId()
                                + "." + process.incarnationId() + "." + selected.leafSha256() + ".ready"),
                        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                started.get(45, TimeUnit.SECONDS);
                assertThat(host.isStarted()).isTrue();
                assertThat(host.metadataDataSource()).isNull();
                assertThat(host.coordinatorRegistry()).isNull();
                assertThat(host.getQueryManager()).isNotNull();
                assertThatThrownBy(() -> ProcessIncarnationStore.open(ledger))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("already owned");
                int port = host.getHttpPort();
                assertThat(port).isPositive();
                assertThat(host.queryOwnerEndpoint(port)).isEqualTo(new QueryOwnerEndpoint(id,
                        process.incarnationId(), config.coordinatorTransportAdvertisedHost(), port));
                assertThat(host.getWorkerManager().getActiveWorkers()).extracting(WorkerInfo::workerId)
                        .containsExactly("worker-alpha");
                System.out.println("PASS real CoordinatorBootstrap Ready, Rust discovery and no JDBC authority");
                result = verification.run(host, identity, issuer);
            } finally {
                starter.shutdownNow();
                try {
                    host.shutdown();
                } finally {
                    assertThat(starter.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
                }
            }
            assertThat(host.isStarted()).isFalse();
            var next = ProcessIncarnationStore.open(ledger);
            try {
                assertThat(next.isRetired(process)).isTrue();
            } finally {
                next.closeAfterDrain(() -> {});
            }
            return result;
        }
    }

    private static LiveQueryJournalReadback verifyShowCatalogs(SignedOidcIssuer issuer, int port,
            JournalStorage storage, CoordinatorBootstrap host)
            throws Exception {
        var client = HttpClient.newHttpClient();
        var token = issuer.token("pangrova", true, PRINCIPAL);
        String base = "http://127.0.0.1:" + port + "/v1/query/";
        var receipt = submitShow(client, base, token);
        var local = host.getQueryManager().getStateMachine(receipt.queryId());
        assertThat(local).isNotNull();
        assertThat(receipt.ownerEndpoint().routeTicket()).isNotBlank();
        assertThat(receipt.ownerEndpoint().port()).isEqualTo(port);
        String path = base + receipt.queryId() + "/state";
        var ready = readState(client, path + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL", token);
        assertEquals(receipt.queryId(), ready.queryId());
        assertThat(ready.error()).isNull();
        assertThat(ready.resultEndpoint()).as("SHOW receipt %s", ready).isNotNull();
        try (var fetcher = new FlightResultFetcher();
             var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 5_000)) {
            assertThat(cursor.columns()).isNotEmpty();
            assertThat(cursor.next()).isFalse();
        }
        await().atMost(CALL).until(() -> Boolean.TRUE.equals(readState(client, path, token).drained()));
        var terminal = readState(client, path, token);
        assertThat(terminal.error()).isNull();
        assertThat(terminal.state()).isEqualTo("FINISHED");
        assertThat(terminal.queryId()).isEqualTo(receipt.queryId());
        var pair = storage.versions();
        assertThat(pair).hasSize(2);
        assertThat(pair).extracting(ExactObjectRevision::objectKey).doesNotHaveDuplicates();
        assertThat(submitShow(client, base, token)).isEqualTo(receipt);
        assertThat(storage.versions()).isEqualTo(pair);
        System.out.println("PASS real SHOW CATALOGS, Flight consumed, FINISHED/drained, two immutable "
                + "MinIO versions, explicit replay without a second transfer");
        return LiveQueryJournalReadback.capture(local, receipt.queryId(), pair);
    }

    private static SubmitQueryResponse submitShow(HttpClient client, String base, String token) throws Exception {
        var request = bearer(HttpRequest.newBuilder(URI.create(base + "submit")), token)
                .header("Idempotency-Key", LiveQueryJournalReadback.KEY).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SHOW CATALOGS\"}"));
        return JsonMapperFactory.shared().readValue(execute(client, request, 200), SubmitQueryResponse.class);
    }

    private static QueryStatusResponse readState(HttpClient client, String path, String token) throws Exception {
        var request = bearer(HttpRequest.newBuilder(URI.create(path)), token)
                .header("X-Pangrova-Query-Observer", UUID.randomUUID().toString()).GET();
        return JsonMapperFactory.shared().readValue(execute(client, request, 200), QueryStatusResponse.class);
    }

    private static UUID verifySessions(SignedOidcIssuer issuer, int port) throws Exception {
        var client = HttpClient.newHttpClient();
        var member = issuer.token("pangrova", true, PRINCIPAL);
        var outsider = issuer.token("pangrova", true, "lake-owne");
        var endpoint = URI.create("http://127.0.0.1:" + port + SESSIONS);
        var json = JsonMapperFactory.reader().forType(SqlSessionRevisionResponse.class);
        execute(client, post(endpoint, "no-auth"), 401);
        execute(client, bearer(post(endpoint, "no-member"), outsider), 403);
        var opened = execute(client, bearer(post(endpoint, "open-session"), member), 200);
        SqlSessionRevisionResponse first = json.readValue(opened);
        var selected = URI.create(endpoint + "/" + first.sessionId());
        execute(client, bearer(HttpRequest.newBuilder(selected).GET(), outsider), 403);
        var replay = execute(client, bearer(post(endpoint, "open-session"), member), 200);
        assertEquals(first, json.<SqlSessionRevisionResponse>readValue(replay));
        var head = execute(client, bearer(HttpRequest.newBuilder(selected).GET(), member), 200);
        assertEquals(first, json.<SqlSessionRevisionResponse>readValue(head));
        execute(client, bearer(HttpRequest.newBuilder(selected).DELETE(), outsider), 403);
        execute(client, bearer(HttpRequest.newBuilder(selected).DELETE(), member), 204);
        execute(client, bearer(HttpRequest.newBuilder(selected).DELETE(), member), 204);
        System.out.println("PASS real host HTTP OIDC 401/403, authenticated OPEN/REPLAY/HEAD/CLOSE");
        return first.sessionId();
    }

    private static HttpRequest.Builder bearer(HttpRequest.Builder request, String token) {
        return request.header("Authorization", "Bearer " + token);
    }

    private static HttpRequest.Builder post(URI endpoint, String key) {
        String body = "{\"properties\":{},\"lifetime_ms\":300000}";
        return HttpRequest.newBuilder(endpoint).header("Content-Type", "application/json")
                .header("Idempotency-Key", key).POST(HttpRequest.BodyPublishers.ofString(body));
    }

    private static String execute(HttpClient client, HttpRequest.Builder request, int status) throws Exception {
        var response = client.send(request.timeout(CALL).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(status, response.statusCode(), response::body);
        return response.body();
    }

    private static CoordinatorBootstrapConfig dedicatedQueryConfig(SignedOidcIssuer issuer, String id) {
        var security = SecurityConfigurationLoader.load(PangrovaConfiguration.fromYaml(Map.of(
                "security.enabled", "true",
                "security.auth.type", "OAUTH2",
                "security.auth.properties.issuer-uri", issuer.uri(),
                "security.auth.properties.audience", "pangrova",
                "coordinator.internal-auth-secret", UUID.randomUUID().toString(),
                "coordinator.query-peer-key", UUID.randomUUID().toString())));
        return new CoordinatorBootstrapConfig(new CoordinatorBootstrapConfig.CoreConfig(id, 0,
                CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, CoordinatorDeploymentRole.QUERY, "127.0.0.1"),
                new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false, false, false, true, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), null, security, null);
    }
}
