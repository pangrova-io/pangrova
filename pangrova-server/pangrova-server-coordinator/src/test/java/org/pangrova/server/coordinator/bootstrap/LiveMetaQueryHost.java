package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SqlSessionRevisionResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.MemoryPressure;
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
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.QueryJournalIntentCodec;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.security.api.authentication.AuthenticationRequest;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.server.coordinator.http.endpoint.LiveReceiptRecovery;
import org.pangrova.transport.client.FlightResultFetcher;

import java.nio.file.NoSuchFileException;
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
import java.util.Optional;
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
    public static final String READER = "dedicated-history-reader";
    private static final String PRINCIPAL = "lake-owner";
    public static void expectedEmbedding(float[] expected) {
        LiveEmbeddingSql.expected(expected);
    }

    public static final boolean EMBEDDING = "--embedding".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    public static final boolean PAIMON_EVOLVE = "--paimon-evolve".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    public static final boolean GENERATED_APPEND =
            "--generated-append".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    public static final boolean GENERATED_CREATE = GENERATED_APPEND
            || "--generated-create".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    public static final boolean ICEBERG_CREATE = GENERATED_CREATE
            || "--iceberg-create".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    public static final boolean PAIMON_CREATE = PAIMON_EVOLVE
            || "--paimon-create".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    public static final boolean MATERIALIZATION_REFRESH =
            "--materialization-refresh".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    public static final boolean MATERIALIZATION =
            "--materialization".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    public static final boolean INDEX = "--index".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    private static final boolean TABLE_CREATE = ICEBERG_CREATE || PAIMON_CREATE;
    public static final boolean STREAM = LiveStreamAppend.ENABLED || "--stream".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    public static final boolean LANCE_QUALITY = "--lance-quality".equals(System.getenv("PANGROVA_QUERY_HOST_SCENARIO"));
    static final String TENANT = LANCE_QUALITY ? "tenant" : "tenant-a";
    private static final String SESSIONS = "/v1/sql-sessions";
    private static final Duration CALL = Duration.ofSeconds(10);

    public static final ObjectLocation CATALOG = location("catalog-config");
    public static final ObjectLocation FRAMES = location("source-frame");

    private LiveMetaQueryHost() {}

    public static String paimonFingerprint(String warehouse) {
        return LiveManagedCreateSql.paimonFingerprint(warehouse);
    }

    public static String generatedDeclaration() {
        return LiveManagedCreateSql.declaration();
    }

    /** Exercise the production selection before starting containers on the dedicated runtime. */
    public static void verifyDedicatedStoreSelection() {
        assertThatThrownBy(() -> Class.forName("org.pangrova.persistence.semantic.postgresql.JdbcSemanticViewStore",
                false, LiveMetaQueryHost.class.getClassLoader())).isInstanceOf(ClassNotFoundException.class);
        assertThat(org.pangrova.semantic.api.version.SemanticViewStore.class)
                .isAssignableFrom(MetaSemanticViewStore.class);
    }

    private static ObjectLocation location(String purpose) {
        return ObjectLocation.forRoot(purpose, StorageType.S3, "s3://bucket/private/" + purpose,
                "https://fixture.invalid", "us-east-1", Map.of(), Map.of());
    }

    /** Separate modes preserve the original manual and scheduled rule scenarios. */
    public enum QualityWrite {
        NONE, WARNING, ERROR;

        public boolean enabled() { return this != NONE; }

        public int journalPairs() {
            // COUNT, CREATE, INSERT plus the accepted write's two publication objects.
            return switch (this) {
                case ERROR -> 3;
                case WARNING -> 4;
                case NONE -> throw new IllegalStateException("No managed write selected");
            };
        }
    }

    /** Each host owns its own provider. Only the parent process runs the independent inventory and byte checks. */
    public record Routes(ObjectLocation location, Supplier<ObjectStoreAccessorProvider> newProvider,
            Supplier<ObjectStoreAccessorProvider> unusedProvider,
            Optional<ObjectLocation> frames, Optional<ObjectLocation> catalog, boolean quality,
            QualityWrite write) {
        boolean membershipOnly() {
            return !quality && catalog.isEmpty() && frames.isEmpty();
        }

        public boolean semantic() {
            return !TABLE_CREATE && !quality && catalog.isPresent() && frames.isPresent();
        }
    }

    public record JournalStorage(ObjectLocation location, Supplier<List<ExactObjectRevision>> inventory,
            BiFunction<ExactObjectRevision, Duration, byte[]> readExact) {
        List<ExactObjectRevision> versions() {
            return inventory.get();
        }
    }

    public record Assignment(UUID sessionId, String queryId, QueryOwnerEndpoint endpoint) {}

    public record Published(CoordinatorProcessIdentity identity, Assignment assignment, LiveQueryJournalReadback journal,
            LiveReceiptRecovery receipts, Optional<LiveQueryJournalReadback> alteration) {
        public void requireClosed(SourceIssuerAuthorityClient reader) {
            var deadline = MetaCallDeadline.absoluteAfter(CALL);
            var workflow = MetaCallDeadline.start(deadline, CALL);
            var actor = reader.currentIssuerActor(deadline, workflow);
            var result = reader.readClosedHead(new SourceIssuerIntentCodec.Owner(TENANT, PRINCIPAL),
                    assignment.sessionId(), actor, deadline, workflow);
            assertInstanceOf(SourceIssuerAuthorityClient.VerifiedSessionRead.class, result).requireClosedHead(workflow);
        }
    }

    public record Configuration(Path directory, MetaDeploymentSettings.CoordinatorIdentity identity,
            MetaSqlSessionSettings sessions, Routes routes, Consumer<CoordinatorProcessIdentity> enroll) {}

    @FunctionalInterface
    interface Verification<T> {
        T run(CoordinatorBootstrap host, CoordinatorProcessIdentity identity, SignedOidcIssuer issuer) throws Exception;
    }

    public static Published verify(Configuration setup, JournalStorage storage, int coordinatorPort,
            String internalKey, boolean unresolved, Consumer<WorkerInfo> checkWorker,
            Optional<LiveStreamCheckpoint> stream) throws Exception {
        var receipts = new LiveReceiptRecovery(UUID.randomUUID().toString());
        return withHost(WRITER, setup, receipts, coordinatorPort, internalKey, List.of("worker-alpha"), (host, identity, issuer) -> {
            var members = host.getWorkerManager().getActiveWorkers();
            assertThat(members).hasSize(1);
            var worker = members.get(0);
            if (coordinatorPort == 0) checkWorker.accept(worker);
            int port = host.getHttpPort();
            if (LANCE_QUALITY) LiveLanceSnapshotDeclarations.verify(host, issuer, false);
            assertThat(storage.versions()).isEmpty();
            boolean semantic = setup.routes().semantic();
            boolean alter = setup.identity().catalogConfigProvider().isPresent() && !semantic
                    && !setup.routes().quality() && !TABLE_CREATE;
            var journal = verifyShowCatalogs(issuer, port, storage, host,
                    alter || semantic || setup.routes().quality() || TABLE_CREATE);
            var session = verifySessions(issuer, port, alter);
            var beforeDispatch = storage.versions();
            assertThat(beforeDispatch).hasSize(alter ? 6 : 4).containsAll(journal.versions());
            assertThat(beforeDispatch).extracting(ExactObjectRevision::objectKey).doesNotHaveDuplicates();
            boolean remote = coordinatorPort != 0;
            boolean measurement = remote && setup.routes().quality() && !MATERIALIZATION_REFRESH;
            assertEquals(measurement, setup.identity().qualityResultProvider().isPresent());
            if (remote) {
                checkWorker.accept(worker);
                // A Ready identity alone has no placement capacity before its exact telemetry sample.
                // Observe the same Worker before the only submission. An unavailable sample never permits dispatch.
                await().atMost(CALL).until(() -> {
                    var available = host.getWorkerManager().getActiveWorkers();
                    var selected = available.stream().filter(member ->
                            member.workerExecutionIdentity().equals(worker.workerExecutionIdentity())
                                    && member.workerId().equals(worker.workerId())
                                    && member.availableMemoryBytes() >= 64L * 1024 * 1024
                                    && member.memoryPressure() != MemoryPressure.CRITICAL).toList();
                    System.out.println("Worker placement observed=" + java.time.Instant.now() + " active="
                            + available.size() + " eligible=" + selected.size() + " capacity="
                            + available.stream().map(WorkerInfo::availableMemoryBytes).toList());
                    return selected.size() == 1;
                });
                if (!setup.routes().quality()) verifyWorkerQuery(issuer, port, storage, worker, unresolved);
            }
            if (setup.routes().membershipOnly()) {
                verifyNoPlacement(issuer, host, worker, storage, beforeDispatch, setup.directory());
                LiveSecurityAudit.verify(host, journal.grant().executionId(), PRINCIPAL, false);
                verifyConsumer(issuer, port, setup.directory(), false);
            }
            var versions = storage.versions();
            int added = (remote && !setup.routes().quality()) || setup.routes().membershipOnly() ? 2 : 0;
            assertThat(versions).hasSize(beforeDispatch.size() + added).containsAll(beforeDispatch);
            assertThat(versions).extracting(ExactObjectRevision::objectKey).doesNotHaveDuplicates();
            if (EMBEDDING) LiveEmbeddingSql.verify(issuer, port, false);
            if (TABLE_CREATE) LiveManagedCreateSql.verify(issuer, port, false, setup.directory());
            if (STREAM) verifyStream(issuer, host, false, stream.orElseThrow().endpoint());
            else if (semantic) verifySemantic(issuer, port, storage, host, setup.directory());
            boolean scheduled = remote && setup.routes().quality() && setup.identity().catalogConfigProvider().isEmpty();
            if (MATERIALIZATION || MATERIALIZATION_REFRESH) {
                LiveMaterializationSql.verify(issuer, port, setup.directory(), false);
            } else if (INDEX) {
                LiveIndexSql.verify(issuer, port, setup.directory(), false);
            } else if (setup.routes().quality()) {
                LiveQualityRuleSql.verify(issuer, port, setup.directory(), false, remote, scheduled ? host : null,
                        setup.routes().write());
            }
            var witnessed = storage.versions();
            int addedVersions = setup.routes().write().enabled() ? 2 * setup.routes().write().journalPairs()
                    : EMBEDDING || GENERATED_APPEND ? 16 : GENERATED_CREATE ? 12 : MATERIALIZATION_REFRESH ? 8 : INDEX ? 12 : MATERIALIZATION ? 10 : TABLE_CREATE ? 8 : STREAM ? 10 : semantic ? 12 : setup.routes().quality() ? (LANCE_QUALITY ? 14 : scheduled ? 18 : remote ? 20 : 18) : 0;
            assertThat(witnessed).hasSize(versions.size() + addedVersions).containsAll(versions);
            assertThat(witnessed).extracting(ExactObjectRevision::objectKey).doesNotHaveDuplicates();
            var inventory = new LiveQueryJournalReadback(journal.grant(), journal.initial(), journal.terminal(),
                    journal.originalEndpoint(), journal.outcome(), witnessed, journal.selection(), journal.audit(),
                    measurement
                            ? Optional.of(Files.readString(setup.directory().resolve("audit-count-id")))
                            : Optional.empty());
            var alteration = session.alteration().map(receipt -> {
                var local = host.getQueryManager().getStateMachine(receipt.queryId());
                assertThat(local).isNotNull();
                var selection = new SourceIssuerIntentCodec.Session(
                        session.assignment().sessionId(), session.revision());
                return LiveQueryJournalReadback.capture(local, receipt, witnessed, Optional.of(selection));
            });
            return new Published(identity, session.assignment(), inventory, receipts, alteration);
        });
    }

    /** Serve a diagnostic read on a separately enrolled Coordinator with no local copy of the submitted query. */
    public static void verifyHistory(Configuration setup, LiveReceiptRecovery receipts,
            String id, QueryOwnerEndpoint original, Assignment assignment, Runnable removeVersion) throws Exception {
        withHost(READER, setup, receipts, 0, UUID.randomUUID().toString(), List.of("worker-alpha"), (host, identity, issuer) -> {
            if (LANCE_QUALITY) LiveLanceSnapshotDeclarations.verify(host, issuer, true);
            assertThat(identity.getCoordinatorId()).isNotEqualTo(original.coordinatorId());
            assertThat(identity.getIncarnation()).isNotEqualTo(original.incarnation());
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
            var profile = URI.create(base + "profile/" + id + "/json?history=true");
            execute(client, HttpRequest.newBuilder(profile).GET(), 401);
            execute(client, bearer(HttpRequest.newBuilder(profile).GET(), outsider), 403);
            var retained = json.readTree(execute(client, bearer(HttpRequest.newBuilder(profile).GET(), member), 200));
            assertEquals(id, retained.path("queryId").asText());
            assertEquals("SHOW CATALOGS", retained.path("sql").asText());
            assertThat(retained.path("success").asBoolean()).isTrue();
            assertThat(retained.path("totals").path("wallTimeMs").asLong(-1)).isNotNegative();
            assertThat(retained.has("tenantId") || retained.has("userId")).isFalse();
            assertThat(host.getQueryManager().getStateMachine(id)).isNull();
            if (setup.routes().quality() && Files.exists(setup.directory().resolve("audit-count-id"))) {
                String count = Files.readString(setup.directory().resolve("audit-count-id"));
                var lookup = URI.create(base + "profile/" + count + "/json?history=true");
                assertThat(host.getQueryManager().getStateMachine(count)).isNull();
                execute(client, bearer(HttpRequest.newBuilder(lookup).GET(), outsider), 403);
                var audit = json.readTree(execute(client, bearer(HttpRequest.newBuilder(lookup).GET(), member), 200));
                assertEquals(count, audit.path("queryId").asText());
                assertEquals("SELECT COUNT(*) FROM lake.sales.orders", audit.path("sql").asText());
                assertThat(audit.has("lineage") || audit.has("userId") || audit.has("tenantId")).isFalse();
                assertThat(audit.path("attempts")).isEmpty();
                String byId = "/v1/lineage/query?query_id=";
                URI lineage = URI.create(base).resolve(byId + count);
                execute(client, HttpRequest.newBuilder(lineage).GET(), 401);
                execute(client, bearer(HttpRequest.newBuilder(lineage).GET(), outsider), 403);
                execute(client, bearer(HttpRequest.newBuilder(lineage.resolve(byId + UUID.randomUUID())).GET(),
                        member), 404);
                var terminal = json.readTree(execute(client, bearer(HttpRequest.newBuilder(lineage).GET(), member), 200));
                assertEquals(count, terminal.path("queryId").asText());
                assertEquals("COMPLETE", terminal.path("phase").asText());
                assertThat(terminal.path("timestampMs").asLong()).isPositive();
                assertThat(terminal.hasNonNull("sql") || terminal.has("tenantId") || terminal.has("principal")).isFalse();
                assertThat(terminal.path("inputs").size()).isEqualTo(1);
                assertEquals("lake.sales.orders", terminal.path("inputs").get(0).path("name").asText());
                assertThat(terminal.path("outputs")).isEmpty();
                assertThat(host.getQueryManager().getStateMachine(count)).isNull();
                var inputs = lineage.resolve("/v1/lineage/source?dataset=lake.sales.orders&limit=100");
                execute(client, HttpRequest.newBuilder(inputs).GET(), 401);
                execute(client, bearer(HttpRequest.newBuilder(inputs).GET(), outsider), 403);
                var source = json.readTree(execute(client, bearer(HttpRequest.newBuilder(inputs).GET(), member), 200));
                assertThat(source.required("results").findValuesAsText("queryId")).containsOnlyOnce(count);
                var outputs = lineage.resolve("/v1/lineage/target?dataset=lake.sales.orders&limit=100");
                execute(client, HttpRequest.newBuilder(outputs).GET(), 401);
                execute(client, bearer(HttpRequest.newBuilder(outputs).GET(), outsider), 403);
                var target = json.readTree(execute(client, bearer(HttpRequest.newBuilder(outputs).GET(), member), 200));
                assertThat(target.required("results").findValuesAsText("queryId")).doesNotContain(count);
                System.out.println("PASS lineage dataset lookup after restart, COUNT in source only, both 401/403");
                System.out.println("PASS lineage 401/403/404 and authenticated COUNT source without resident state");
            }
            System.out.println("PASS history 401/403/404 and exact query_id plus FINISHED without local state");
            if (setup.routes().membershipOnly()) {
                verifyNoPlacementRecovery(setup.directory(), host, client, base, member, outsider);
                LiveSecurityAudit.verify(host, id, PRINCIPAL, true);
                verifyConsumer(issuer, host.getHttpPort(), setup.directory(), true);
            }
            if (!STREAM && setup.routes().semantic()) {
                String semantic = Files.readString(setup.directory().resolve("semantic-query-id"));
                assertThat(host.getQueryManager().getStateMachine(semantic)).isNull();
                var diagnostic = URI.create(base + semantic + "/state?history=true");
                execute(client, HttpRequest.newBuilder(diagnostic).GET(), 401);
                execute(client, bearer(HttpRequest.newBuilder(diagnostic).GET(), outsider), 403);
                String failed = execute(client, bearer(HttpRequest.newBuilder(diagnostic).GET(), member), 200);
                assertEquals(json.valueToTree(Map.of("query_id", semantic, "state", "FINISHED")), json.readTree(failed));
                assertThat(host.getQueryManager().getStateMachine(semantic)).isNull();
                System.out.println("SEMANTIC isolated reader after restart query=" + semantic + " state=FINISHED");
                var accepted = json.readValue(Files.readString(setup.directory().resolve("semantic-acceptance")),
                        SubmitQueryResponse.class);
                var terminal = json.readValue(Files.readString(setup.directory().resolve("semantic-terminal")),
                        QueryStatusResponse.class);
                assertEquals(semantic, accepted.queryId());
                assertEquals(semantic, terminal.queryId());
                var outcome = URI.create(base + semantic + "/receipt-recovery");
                var recovery = HttpRequest.newBuilder(outcome).GET()
                        .header(QueryOwnerEndpoint.ROUTE_HEADER, accepted.ownerEndpoint().routeTicket());
                execute(client, recovery.copy(), 401);
                execute(client, bearer(HttpRequest.newBuilder(outcome).GET(), member), 404);
                execute(client, bearer(recovery.copy(), outsider), 404);
                var restored = json.readValue(execute(client, bearer(recovery, member), 200), QueryStatusResponse.class);
                assertEquals(terminal, restored);
                assertThat(restored.recovered()).isTrue();
                assertThat(restored.resultEndpoint()).isNull();
                System.out.println("SEMANTIC original ticket after restart matched FINISHED, drained, original state, no endpoint");
                var repeat = HttpRequest.newBuilder(URI.create(base + "submit"))
                        .header("Idempotency-Key", Files.readString(setup.directory().resolve("semantic-key")))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(Map.of("query",
                                Files.readString(setup.directory().resolve("semantic-sql"))))));
                execute(client, repeat.copy(), 401);
                execute(client, bearer(repeat.copy(), outsider), 403);
                for (int attempt = 0; attempt < 2; attempt++) {
                    var replay = json.readTree(execute(client, bearer(repeat.copy(), member), 503));
                    assertEquals("COORDINATOR-0002", replay.path("error_code").asText());
                    assertThat(replay.has("query_id") || replay.has("owner_endpoint") || replay.has("result_endpoint")).isFalse();
                    assertThat(host.getQueryManager().getStateMachine(semantic)).isNull();
                }
                System.out.println("SEMANTIC different owner original key anonymous=401 outsider=403 member=503 COORDINATOR-0002 twice no replacement receipt");
            }
            receipts.verify(host.queryOwnerEndpoint(host.getHttpPort()), original, id, PRINCIPAL, member, outsider);
            assertThat(host.getQueryManager().getStateMachine(id)).isNull();
            var uri = URI.create("http://127.0.0.1:" + host.getHttpPort() + SESSIONS + "/" + assignment.sessionId()
                    + "/receipts/" + assignment.queryId());
            var saved = execute(client, bearer(HttpRequest.newBuilder(uri).GET(), member), 200);
            var revision = json.readValue(saved, SqlSessionRevisionResponse.class);
            assertEquals(assignment.sessionId(), revision.sessionId());
            assertEquals(1L, revision.revision());
            assertThat(revision.properties()).containsEntry("schema", "analytics");
            var sessions = URI.create("http://127.0.0.1:" + host.getHttpPort() + SESSIONS);
            var originalOpen = json.readValue(execute(client, bearer(post(sessions, "open-session"), member), 200),
                    SqlSessionRevisionResponse.class);
            assertEquals(assignment.sessionId(), originalOpen.sessionId());
            assertEquals(0L, originalOpen.revision());
            assertThat(originalOpen.properties()).isEmpty();
            assertEquals(revision.expiresAt(), originalOpen.expiresAt());
            execute(client, bearer(HttpRequest.newBuilder(URI.create(sessions + "/" + assignment.sessionId()))
                    .GET(), member), 404);
            assertThat(host.getQueryManager().getStateMachine(assignment.queryId())).isNull();
            receipts.verify(host.queryOwnerEndpoint(host.getHttpPort()), assignment.endpoint(), assignment.queryId(),
                    PRINCIPAL, member, outsider);
            assertThat(host.getQueryManager().getStateMachine(assignment.queryId())).isNull();
            System.out.println("PASS SET assignment and signed receipt recovered after close and restart");

            removeVersion.run();
            if (EMBEDDING) LiveEmbeddingSql.verify(issuer, host.getHttpPort(), true);
            if (TABLE_CREATE) LiveManagedCreateSql.verify(issuer, host.getHttpPort(), true, setup.directory());
            if (MATERIALIZATION || MATERIALIZATION_REFRESH) {
                LiveMaterializationSql.verify(issuer, host.getHttpPort(), setup.directory(), true);
            } else if (INDEX) {
                LiveIndexSql.verify(issuer, host.getHttpPort(), setup.directory(), true);
            } else if (setup.routes().quality()) {
                LiveQualityRuleSql.verify(issuer, host.getHttpPort(), setup.directory(), true, false, null,
                        setup.routes().write());
            }
            if (STREAM) verifyStream(issuer, host, true, null);
            else if (setup.routes().semantic()) {
                var after = bearer(HttpRequest.newBuilder(URI.create(base + "submit")), member)
                        .header("Idempotency-Key", "semview-after-restart").header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(Map.of("query",
                                "SHOW SEMANTIC VIEWS FROM lake.sales"))));
                var receiptAfter = json.readValue(execute(client, after, 200), SubmitQueryResponse.class);
                var stateAfter = base + receiptAfter.queryId() + "/state";
                var readyAfter = readState(client, stateAfter + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL", member);
                verifyResult("RESTART", readyAfter);
                await().pollInterval(Duration.ofMillis(500)).atMost(Duration.ofSeconds(20)).until(() -> Boolean.TRUE.equals(readState(client, stateAfter, member).drained()));
                assertEquals("FINISHED", readState(client, stateAfter, member).state());
                System.out.println("SEMANTIC freshly enrolled independent reader SHOW after restart returned active=7 epoch=2");
            }
            LiveReceiptRecovery.verifyMissingFrame(client, URI.create(base + id + "/receipt-recovery"),
                    member, original.routeTicket());
            var history = execute(client, bearer(HttpRequest.newBuilder(path).GET(), member), 200);
            assertEquals(json.readTree(body), json.readTree(history));
            assertThat(host.getQueryManager().getStateMachine(id)).isNull();
            System.out.println("PASS exact terminal version loss returned 503 and retained diagnostic history");
            return identity;
        });
    }

    @FunctionalInterface
    public interface WorkerLifecycle {
        void run(CoordinatorBootstrap host) throws Exception;
    }

    /** Starts discovery before the Worker enrolls, then observes admission and retirement on the same host. */
    public static void verifyWorkerLifecycle(String id, Configuration setup, String internalKey,
            WorkerLifecycle lifecycle) throws Exception {
        var receipts = new LiveReceiptRecovery(UUID.randomUUID().toString());
        withHost(id, setup, receipts, 0, internalKey, List.of(), (host, identity, issuer) -> {
            lifecycle.run(host);
            return identity;
        });
    }

    private static <T> T withHost(String id, Configuration setup, LiveReceiptRecovery receipts,
            int httpPort, String internalKey, List<String> initialWorkers, Verification<T> verification) throws Exception {
        try (var issuer = new SignedOidcIssuer()) {
            return withHost(id, setup, receipts, httpPort, internalKey, initialWorkers, issuer, verification);
        }
    }

    static <T> T withHost(String id, Configuration setup, LiveReceiptRecovery receipts,
            int httpPort, String internalKey, List<String> initialWorkers, SignedOidcIssuer issuer,
            Verification<T> verification) throws Exception {
        var selected = setup.identity();
        var storage = setup.routes();
        var ledger = setup.directory().resolve(id);
        var previous = Files.exists(ledger) ? ProcessIncarnationStore.readPublishedIdentity(ledger) : null;
        var config = dedicatedQueryConfig(issuer, id, receipts.peerKey(), httpPort, internalKey,
                (LiveStreamAppend.ENABLED && READER.equals(id))
                        || selected.qualityResultProvider().isPresent() && selected.catalogConfigProvider().isEmpty(),
                setup.routes().quality());
        var host = new CoordinatorBootstrap(config, ledger);
        host.configureMetaDeployment(selected);
        host.configureMetaSqlSession(setup.sessions());
        host.configureMetaQueryJournalProvider(storage.location(), storage.newProvider().get());
        host.configureMetaCatalogConfigProvider(storage.catalog().orElse(CATALOG),
                storage.catalog().map(route -> ObjectStoreProviders.openExplicit(route.profile()))
                        .orElseGet(storage.unusedProvider()));
        host.configureMetaSourceFrameProvider(storage.frames().orElse(FRAMES),
                storage.frames().map(route -> ObjectStoreProviders.openExplicit(route.profile()))
                        .orElseGet(storage.unusedProvider()));
        ProcessIncarnationStore.Identity process;
        T result;
        Runnable disconnectedClaims = null;
        var starter = ManagedExecutorFactory.newSingleThreadExecutor("rust-meta-query-host");
        // Preserve the first assertion if draining this process also fails.
        try (AutoCloseable shutdown = host::shutdown;
                AutoCloseable stopStarter = () -> {
                    starter.shutdownNow();
                    assertThat(starter.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
                }) {
            var started = starter.submit(host::start);
            process = await().atMost(CALL).ignoreException(NoSuchFileException.class).until(() -> {
                if (started.isDone()) {
                    started.get();
                    throw new AssertionError("Host started without enrollment");
                }
                var published = ProcessIncarnationStore.readPublishedIdentity(ledger);
                return published.equals(previous) ? null : published;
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
            assertThat(host.getClass().getDeclaredFields()).noneMatch(field ->
                    javax.sql.DataSource.class.isAssignableFrom(field.getType()));
            assertThat(host.metaRuntime().currentProcessFence().getIdentity().getIncarnation())
                    .isEqualTo(process.incarnationId());
            assertThat(host.getQueryManager()).isNotNull();
            assertThatThrownBy(() -> ProcessIncarnationStore.open(ledger))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("already owned");
            int port = host.getHttpPort();
            assertThat(port).isPositive();
            assertThat(host.queryOwnerEndpoint(port)).isEqualTo(new QueryOwnerEndpoint(id,
                    process.incarnationId(), config.coordinatorTransportAdvertisedHost(), port));
            assertThat(host.getWorkerManager().getActiveWorkers()).extracting(WorkerInfo::workerId)
                    .containsExactlyElementsOf(initialWorkers);
            System.out.println("PASS real CoordinatorBootstrap Ready, Rust discovery and no JDBC authority");
            if (WRITER.equals(id)) verifyActiveTenant(host, config, issuer);
            result = verification.run(host, identity, issuer);
            if (INDEX && WRITER.equals(id)) {
                var claims = new LiveIndexBuildClaimOwnership(new MetaIndexBuildClaims(host.metaRuntime()),
                        Files.readString(setup.directory().resolve("index-id")));
                claims.verify();
                disconnectedClaims = claims.disconnected();
            }
        }
        assertThat(host.isStarted()).isFalse();
        if (disconnectedClaims != null) disconnectedClaims.run();
        var next = ProcessIncarnationStore.open(ledger);
        try {
            assertThat(next.isRetired(process)).isTrue();
        } finally {
            next.closeAfterDrain(() -> {});
        }
        return result;
    }

    private static void verifyActiveTenant(CoordinatorBootstrap host, CoordinatorBootstrapConfig config,
            SignedOidcIssuer issuer) throws Exception {
        try (var auth = SecurityBootstrap.startAuthentication(config.securityConfig());
                var request = new AuthenticationRequest(null, null, issuer.token("pangrova", true, PRINCIPAL),
                        null, Map.of(), "127.0.0.1")) {
            var authenticated = auth.authenticate(request);
            assertThat(authenticated.success()).isTrue();
            var user = authenticated.userIdentity();
            assertThat(host.requireActiveTenant(user)).isEqualTo(TENANT);
            var mismatch = new UserIdentity(user.principal(), user.groups(), Map.of("tenant_id", "foreign"),
                    user.authenticatedAt());
            assertThatThrownBy(() -> host.requireActiveTenant(mismatch))
                    .isInstanceOf(AuthorizationDeniedException.class);
            System.out.println("PASS signed active tenant resolved through Meta and foreign claim rejected");
        }
    }

    private static LiveQueryJournalReadback verifyShowCatalogs(SignedOidcIssuer issuer, int port,
            JournalStorage storage, CoordinatorBootstrap host, boolean alter)
            throws Exception {
        var client = HttpClient.newHttpClient();
        var token = issuer.token("pangrova", true, PRINCIPAL);
        String base = "http://127.0.0.1:" + port + "/v1/query/";
        SubmitQueryResponse receipt;
        var barrier = new AcceptedQueryBarrier(host.getQueryManager());
        try (barrier) {
            receipt = submitShow(client, base, token);
            barrier.requirePlanning(receipt);
            var initial = storage.versions();
            assertThat(initial).hasSize(1);
            String path = base + receipt.queryId();
            var queued = readState(client, path + "/state?history=true", token);
            assertEquals(QueryStatusResponse.historical(receipt.queryId(), "QUEUED"), queued);
            LiveReceiptRecovery.verifyPending(client, URI.create(path + "/receipt-recovery"), token,
                    receipt.ownerEndpoint().routeTicket());
            barrier.requirePlanning(receipt);
            assertThat(storage.versions()).isEqualTo(initial);
        }
        barrier.requireResumed();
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
            if (alter) {
                assertThat(cursor.next()).isTrue();
                assertEquals("lake", cursor.value(0).toString());
            }
            assertThat(cursor.next()).isFalse();
        }
        awaitDrain(client, path, token);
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
        return LiveQueryJournalReadback.capture(local, receipt, pair, Optional.empty());
    }

    private static void verifyNoPlacement(SignedOidcIssuer issuer, CoordinatorBootstrap host, WorkerInfo worker,
            JournalStorage storage, List<ExactObjectRevision> prior, Path directory) throws Exception {
        // The control-only member has a live lease but no capacity sample. A valid user is still admitted.
        assertThat(worker.availableMemoryBytes()).isZero();
        var client = HttpClient.newHttpClient();
        var token = issuer.token("pangrova", true, PRINCIPAL);
        String base = "http://127.0.0.1:" + host.getHttpPort() + "/v1/query/";
        var submit = bearer(HttpRequest.newBuilder(URI.create(base + "submit")), token)
                .header("Idempotency-Key", "query-without-placement").header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SELECT 1\"}"));
        var original = client.send(submit.timeout(CALL).build(), HttpResponse.BodyHandlers.ofString());
        var manager = host.getQueryManager();
        org.pangrova.server.coordinator.testinfra.QuerySubmissionTestSupport
                .assertAdmissionThenWorkerFailure(manager, original);
        var receipt = JsonMapperFactory.shared().readValue(original.body(), SubmitQueryResponse.class);
        String path = base + receipt.queryId() + "/state";
        awaitDrain(client, path, token);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(manager.getActiveQueryCount()).isZero());
        var terminal = readState(client, path, token);
        assertEquals("FAILED", terminal.state());
        assertEquals("COORDINATOR-0001", terminal.error().errorCode());
        assertThat(terminal.resultEndpoint()).isNull();
        var pair = storage.versions().stream().filter(item -> !prior.contains(item)).toList();
        assertThat(pair).hasSize(2).extracting(ExactObjectRevision::objectKey).doesNotHaveDuplicates();
        var owner = manager.getStateMachine(receipt.queryId());
        assertEquals(PRINCIPAL, owner.getAuditPrincipal());
        assertEquals(TENANT, owner.getTenantId());
        var remaining = new java.util.ArrayList<>(pair);
        for (var state : List.of(QueryState.QUEUED, QueryState.FAILED)) {
            var event = owner.journalEvent(state, () -> {
                throw new AssertionError("Missing original " + state + " event");
            });
            var route = storage.location();
            boolean matched = remaining.removeIf(revision -> {
                byte[] content = storage.readExact().apply(revision, CALL);
                var expected = QueryJournalIntentCodec.providerTarget(route.baseKey(), route.revisionScopeSha256(),
                        route.profile().type(), receipt.queryId(), event.context().eventId(), content);
                return revision.equals(expected.target().acknowledged(revision.versionId()));
            });
            assertThat(matched).as("MinIO version for %s", state).isTrue();
        }
        assertThat(remaining).isEmpty();
        var json = JsonMapperFactory.shared();
        assertEquals(receipt, json.readValue(execute(client, submit, 200), SubmitQueryResponse.class));
        assertThat(storage.versions()).containsAll(prior).containsAll(pair).hasSize(prior.size() + 2);
        Files.writeString(directory.resolve("no-placement-receipt"), json.writeValueAsString(receipt));
        System.out.println("PASS signed SELECT admitted, no schedulable Worker, exact failure replay and drain");
    }

    private static void verifyNoPlacementRecovery(Path directory, CoordinatorBootstrap host, HttpClient client,
            String base, String member, String outsider) throws Exception {
        var json = JsonMapperFactory.shared();
        var receipt = json.readValue(Files.readString(directory.resolve("no-placement-receipt")),
                SubmitQueryResponse.class);
        String id = receipt.queryId();
        assertThat(host.getQueryManager().getStateMachine(id)).isNull();
        assertEquals(QueryStatusResponse.historical(id, "FAILED"),
                readState(client, base + id + "/state?history=true", member));
        var recovery = HttpRequest.newBuilder(URI.create(base + id + "/receipt-recovery")).GET()
                .header(QueryOwnerEndpoint.ROUTE_HEADER, receipt.ownerEndpoint().routeTicket());
        execute(client, recovery.copy(), 401);
        execute(client, bearer(recovery.copy(), outsider), 404);
        var restored = json.readValue(execute(client, bearer(recovery, member), 200), QueryStatusResponse.class);
        assertEquals(id, restored.queryId());
        assertEquals("FAILED", restored.state());
        assertEquals("COORDINATOR-0001", restored.error().errorCode());
        assertThat(restored.error().message()).contains("No available worker for task dispatch");
        assertThat(restored.recovered()).isTrue();
        assertThat(restored.resultEndpoint()).isNull();
        assertThat(host.getQueryManager().getStateMachine(id)).isNull();
        System.out.println("PASS original signed no-capacity failure recovered by independent Coordinator");
    }

    private static void verifyWorkerQuery(SignedOidcIssuer issuer, int port, JournalStorage storage, WorkerInfo worker,
            boolean unresolved) throws Exception {
        var client = HttpClient.newHttpClient();
        var token = issuer.token("pangrova", true, PRINCIPAL);
        String base = "http://127.0.0.1:" + port + "/v1/query/";
        var submit = bearer(HttpRequest.newBuilder(URI.create(base + "submit")), token)
                .header("Idempotency-Key", "native-read-original").header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SELECT 1 + 2 AS result\"}"));
        var json = JsonMapperFactory.shared();
        var receipt = json.readValue(execute(client, submit, 200), SubmitQueryResponse.class);
        String path = base + receipt.queryId() + "/state";
        // A long poll can return a running query without an endpoint. Keep the host alive until
        // the original SELECT has produced an endpoint or a definitive failure.
        var wait = path + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL";
        var ready = await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(250)).atMost(CALL)
                .until(() -> readState(client, wait, token), state -> state.resultEndpoint() != null
                        || state.error() != null || Boolean.TRUE.equals(state.drained()));
        if (unresolved) {
            assertThat(ready.error()).as("unresolved dispatch %s", ready).isNotNull();
            assertThat(ready.resultEndpoint()).isNull();
            assertEquals("FAILED", ready.state());
            assertEquals("COORDINATOR-0003", ready.error().errorCode());
            assertEquals(Boolean.FALSE, ready.drained());
            await().atMost(CALL).until(() -> storage.versions().size() == 6);
            System.out.println("PASS unresolved Dispatch rejected SELECT without a Flight endpoint: " + ready);
            return;
        }
        assertThat(ready.error()).as("dispatched SELECT %s", ready).isNull();
        assertThat(ready.resultEndpoint()).isNotNull();
        assertEquals(worker.host(), ready.resultEndpoint().host());
        assertEquals(worker.resultServerPort(), ready.resultEndpoint().port());
        try (var fetcher = new FlightResultFetcher();
                var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
            assertThat(cursor.columns()).hasSize(1);
            assertThat(cursor.next()).isTrue();
            assertEquals(3L, ((Number) cursor.value(0)).longValue());
            assertThat(cursor.next()).isFalse();
        }
        awaitDrain(client, path, token);
        assertEquals("FINISHED", readState(client, path, token).state());
        var versions = storage.versions();
        assertThat(versions).hasSize(6);
        assertEquals(receipt, json.readValue(execute(client, submit, 200), SubmitQueryResponse.class));
        assertEquals(versions, storage.versions());
        System.out.println("PASS Worker-dispatched SELECT 1 + 2 returned exactly 3 over the registered Native Flight "
                + "endpoint, FINISHED/drained, original receipt replay kept all six versions");
    }

    private static void verifyConsumer(SignedOidcIssuer issuer, int port, Path directory,
                                       boolean resume) throws Exception {
        var client = HttpClient.newHttpClient();
        String member = issuer.token("pangrova", true, PRINCIPAL);
        String other = issuer.token("pangrova", true, "lake-owne");
        String root = "http://127.0.0.1:" + port + "/v1/streaming/cdc/";
        var path = directory.resolve("consumer-id");
        if (!resume) {
            var registration = HttpRequest.newBuilder(URI.create(root + "register"))
                    .header("Idempotency-Key", UUID.randomUUID().toString()).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(
                            "{\"consumer_id\":\"live-feed\",\"max_concurrent_writes\":2}"));
            execute(client, registration.copy(), 401);
            execute(client, bearer(registration.copy().setHeader("Idempotency-Key", "bad"), member), 400);
            var mismatch = HttpRequest.BodyPublishers.ofString(
                    "{\"consumer_id\":\"live-feed\",\"tenant_id\":\"other-tenant\"}");
            execute(client, bearer(registration.copy().POST(mismatch), member), 403);
            execute(client, bearer(registration.copy(), other), 403);
            var result = execute(client, bearer(registration, member), 200);
            var response = JsonMapperFactory.shared().readValue(result,
                    org.pangrova.streaming.api.cdc.CdcLifecycleManager.CdcRegistrationResult.class);
            assertEquals(2, response.maxConcurrentWrites());
            assertEquals(90_000, response.leaseTtlMs());
            Files.writeString(path, UUID.fromString(response.streamId()).toString());
        }
        var heartbeat = HttpRequest.newBuilder(URI.create(root + "heartbeat"))
                .header("Idempotency-Key", UUID.randomUUID().toString()).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"stream_id\":\"" + Files.readString(path) + "\"}"));
        execute(client, bearer(heartbeat.copy(), other), 403);
        execute(client, bearer(heartbeat, member), 204);
        System.out.println("PASS CDC authenticated heartbeat, restarted=" + resume);
    }

    private static void verifyStream(SignedOidcIssuer issuer, CoordinatorBootstrap host, boolean restarted,
            String endpoint) throws Exception {
        int port = host.getHttpPort();
        var lifecycle = new LiveStreamCheckpoint.Lifecycle(host.metaRuntime(), PRINCIPAL);
        if (!restarted) assertThat(lifecycle.selected()).isEmpty();
        var client = HttpClient.newHttpClient();
        var member = issuer.token("pangrova", true, PRINCIPAL);
        var outsider = issuer.token("pangrova", true, "lake-owne");
        String base = "http://127.0.0.1:" + port;
        var json = JsonMapperFactory.shared();
        String key = restarted ? "stream-restart-" : "stream-new-";
        var opened = json.readValue(execute(client, bearer(post(URI.create(base + SESSIONS), key + "session"),
                member), 200), SqlSessionRevisionResponse.class);
        var commands = restarted ? List.of("SHOW STREAMS", "DROP STREAM order_changes") : List.of(
                "CREATE STREAM order_changes FROM kafka ('bootstrap.servers'='" + endpoint + "'"
                        + ", 'topic'='orders', 'auto.offset.reset'='earliest')"
                        + " FORMAT 'debezium-json' INTO lake.sales.orders"
                        + (LiveStreamAppend.ENABLED ? " WITH ('cdc.write.privileges'='INSERT')" : ""),
                "ALTER STREAM order_changes SUSPEND", "DESCRIBE STREAM order_changes",
                "ALTER STREAM order_changes RESUME", "SHOW STREAMS");
        for (int i = 0; i < commands.size(); i++) {
            String sql = commands.get(i);
            var request = HttpRequest.newBuilder(URI.create(base + "/v1/query/submit"))
                    .header("Idempotency-Key", key + i).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(
                            Map.of("query", sql, "sql_session", Map.of("session_id", opened.sessionId(),
                                    "revision", opened.revision())))));
            execute(client, request.copy(), 401);
            execute(client, bearer(request.copy(), outsider), 403);
            var original = bearer(request, member);
            var accepted = json.readValue(execute(client, original, 200), SubmitQueryResponse.class);
            var state = base + "/v1/query/" + accepted.queryId() + "/state";
            var ready = readState(client, state + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL", member);
            assertThat(ready.error()).as("stream operation %s %s", key, i).isNull();
            try (var fetcher = new FlightResultFetcher();
                 var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
                assertThat(cursor.next()).isTrue();
                if (sql.startsWith("SHOW") || sql.startsWith("DESCRIBE")) {
                    assertEquals("order_changes", cursor.value(0).toString());
                    assertEquals(TENANT, cursor.value(1).toString());
                    assertEquals(sql.startsWith("DESCRIBE") ? "SUSPENDED" : "RUNNING", cursor.value(2).toString());
                    assertEquals("lake.sales.orders", cursor.value(3).toString());
                }
                assertThat(cursor.next()).isFalse();
            }
            awaitDrain(client, state, member);
            assertEquals("FINISHED", readState(client, state, member).state());
            var observed = lifecycle.selected();
            lifecycle.verify(sql, accepted.queryId(), observed);
            assertEquals(accepted, json.readValue(execute(client, original, 200), SubmitQueryResponse.class));
            assertEquals(observed, lifecycle.selected());
            System.out.println("PASS Stream SQL " + key + i + " 401/403, original and exact replay");
        }
    }

    private static void verifySemantic(SignedOidcIssuer issuer,
            int port, JournalStorage storage, CoordinatorBootstrap host, Path directory) throws Exception {
        var client = HttpClient.newHttpClient();
        var member = issuer.token("pangrova", true, PRINCIPAL);
        var outsider = issuer.token("pangrova", true, "lake-owne");
        String root = "http://127.0.0.1:" + port + "/v1/query/";
        var json = JsonMapperFactory.shared();
        var definition = json.writeValueAsString(Map.of("logicalTables",
                List.of(Map.of("name", "orders", "source", "lake.sales.orders"))));
        var sessionRoot = URI.create("http://127.0.0.1:" + port + SESSIONS);
        var opened = json.readValue(execute(client, bearer(post(sessionRoot, "semantic-session"), member), 200),
                SqlSessionRevisionResponse.class);
        var selectedSession = URI.create(sessionRoot + "/" + opened.sessionId());
        var names = List.of("CREATE", "PUBLISH", "SHOW");
        var statements = List.of(
                "CREATE SEMANTIC VIEW lake.sales.revenue VERSION 7 AS '" + definition + "'",
                "ALTER SEMANTIC VIEW lake.sales.revenue PUBLISH VERSION 7",
                "SHOW SEMANTIC VIEWS FROM lake.sales");
        for (int i = 0; i < names.size(); i++) {
            var versions = storage.versions();
            String sql = statements.get(i);
            String name = names.get(i);
            var request = HttpRequest.newBuilder(URI.create(root + "submit"))
                    .header("Idempotency-Key", "semview-" + name.toLowerCase(java.util.Locale.ROOT))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(
                            name.equals("SHOW") ? Map.of("query", sql)
                                    : Map.of("query", sql, "sql_session",
                                            Map.of("session_id", opened.sessionId(), "revision", opened.revision())))));
            execute(client, request.copy(), 401);
            execute(client, bearer(request.copy(), outsider), 403);
            assertEquals(versions, storage.versions());
            System.out.println("SEMANTIC " + name + " anonymous=401 outsider=403 journalDelta=0");
            var original = bearer(request, member);
            var accepted = json.readValue(execute(client, original, 200), SubmitQueryResponse.class);
            var path = root + accepted.queryId() + "/state";
            var ready = readState(client, path + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL", member);
            System.out.println("SEMANTIC " + name + " member=200 query=" + ready.queryId() + " state="
                    + ready.state() + " err=" + ready.error());
            assertEquals(accepted.queryId(), ready.queryId());
            verifyResult(name, ready);
            await().pollInterval(Duration.ofMillis(500)).atMost(Duration.ofSeconds(20)).until(() -> Boolean.TRUE.equals(readState(client, path, member).drained()));
            var terminal = readState(client, path, member);
            assertEquals("FINISHED", terminal.state());
            assertThat(terminal.error()).isNull();
            var after = storage.versions();
            assertThat(after).containsAll(versions).hasSize(versions.size() + 2);
            assertEquals(accepted, json.readValue(execute(client, original, 200), SubmitQueryResponse.class));
            assertEquals(after, storage.versions());
            var state = host.getQueryManager().getStateMachine(accepted.queryId());
            assertThat(state).isNotNull();
            assertEquals(PRINCIPAL, state.getAuditPrincipal());
            assertEquals(TENANT, state.getTenantId());
            assertThat(state.isOwnedBy(PRINCIPAL)).isTrue();
            assertThat(state.isOwnedBy("lake-owne")).isFalse();
            var authority = new CoordinatorMetaCatalogAuthority(host.metaRuntime());
            var acl = authority.read(state.getTenantId(), state.getAuditPrincipal());
            var schema = acl.canAccessSchema("lake", "sales");
            var show = acl.canShowTables("lake", "sales");
            var metadata = acl.canSelectTable("lake", "sales", "orders");
            acl.requireLive();
            assertThat(schema && show && metadata).isTrue();
            System.out.println("SEMANTIC " + name + " owner=original tenant=original schemaAccess=" + schema
                    + " showTables=" + show + " tableMetadataSelect=" + metadata);
            if (name.equals("CREATE")) Files.writeString(directory.resolve("semantic-create-query"), accepted.queryId());
            Files.writeString(directory.resolve("semantic-query-id"), accepted.queryId());
            Files.writeString(directory.resolve("semantic-sql"), sql);
            Files.writeString(directory.resolve("semantic-key"), "semview-" + name.toLowerCase(java.util.Locale.ROOT));
            Files.writeString(directory.resolve("semantic-acceptance"), json.writeValueAsString(accepted));
            Files.writeString(directory.resolve("semantic-terminal"), json.writeValueAsString(
                    QueryStatusResponse.recovered(terminal.queryId(), terminal.state(), terminal.error(),
                            org.pangrova.common.enums.ResultDisposition.UNAVAILABLE, terminal.branchSelection())));
            System.out.println("SEMANTIC " + name + " drained=" + terminal.drained() + " journalDelta=2 replay=same");
        }
        var same = statements.get(0).replace("VIEW lake", "VIEW IF NOT EXISTS lake");
        var repeated = semanticDdl(client, root, member, opened, "semview-duplicate-key", same);
        assertThat(repeated).isTrue();
        var race = statements.get(1) + " EXPECTING EPOCH 1";
        var first = java.util.concurrent.CompletableFuture.supplyAsync(() ->
                semanticDdl(client, root, member, opened, "semview-cas-a", race));
        var second = java.util.concurrent.CompletableFuture.supplyAsync(() ->
                semanticDdl(client, root, member, opened, "semview-cas-b", race));
        var results = List.of(first.get(15, java.util.concurrent.TimeUnit.SECONDS),
                second.get(15, java.util.concurrent.TimeUnit.SECONDS));
        assertThat(results).containsExactlyInAnyOrder(true, false);
        System.out.println("SEMANTIC concurrent epoch-1 CAS one success, one METADATA_STALE_EPOCH, no replay");
        execute(client, bearer(HttpRequest.newBuilder(selectedSession).DELETE(), member), 204);
    }

    private static boolean semanticDdl(HttpClient client, String root, String member,
            SqlSessionRevisionResponse opened, String key, String statement) {
        try {
            var json = JsonMapperFactory.shared();
            var request = bearer(HttpRequest.newBuilder(URI.create(root + "submit")), member)
                    .header("Idempotency-Key", key).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(Map.of("query", statement,
                            "sql_session", Map.of("session_id", opened.sessionId(), "revision", opened.revision())))));
            var accepted = json.readValue(execute(client, request, 200), SubmitQueryResponse.class);
            var path = root + accepted.queryId() + "/state";
            var ready = readState(client, path + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL", member);
            System.out.println("SEMANTIC key=" + key + " query=" + accepted.queryId() + " state="
                    + ready.state() + " error=" + ready.error());
            boolean success = ready.error() == null;
            if (!success) {
                assertThat(key).startsWith("semview-cas-");
                assertEquals("FAILED", ready.state());
                assertEquals(org.pangrova.common.enums.PangrovaErrorCode.METADATA_STALE_EPOCH.getCode(),
                        ready.error().errorCode());
                assertThat(ready.resultEndpoint()).isNull();
            } else {
                verifyResult(statement.startsWith("CREATE") ? "CREATE" : "CAS", ready);
            }
            await().pollInterval(Duration.ofMillis(500)).atMost(Duration.ofSeconds(20)).until(() -> Boolean.TRUE.equals(readState(client, path, member).drained()));
            assertEquals(success ? "FINISHED" : "FAILED", readState(client, path, member).state());
            assertEquals(accepted, json.readValue(execute(client, request, 200), SubmitQueryResponse.class));
            return success;
        } catch (Exception failure) {
            throw new java.util.concurrent.CompletionException(failure);
        }
    }

    private static void verifyResult(String name, QueryStatusResponse ready) throws Exception {
        assertThat(ready.error()).as("Semantic statement %s: %s", name, ready).isNull();
        assertThat(ready.resultEndpoint()).isNotNull();
        try (var fetcher = new FlightResultFetcher();
            var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 10_000)) {
            assertThat(cursor.next()).isTrue();
            assertEquals("lake", cursor.value(0).toString());
            assertEquals("sales", cursor.value(1).toString());
            assertEquals("revenue", cursor.value(2).toString());
            assertEquals(7L, ((Number)cursor.value(3)).longValue());
            if (name.equals("CREATE")) {
                assertEquals("VALIDATED", cursor.value(4).toString());
            } else if (name.equals("CAS")) {
                assertEquals(2L, ((Number)cursor.value(4)).longValue());
            } else if (name.equals("PUBLISH")) {
                assertEquals(1L, ((Number)cursor.value(4)).longValue());
            } else {
                assertThat(name).isIn("SHOW", "RESTART");
                assertEquals(Boolean.TRUE, cursor.value(4));
                assertEquals(7L, ((Number)cursor.value(5)).longValue());
                assertEquals(name.equals("SHOW") ? 1L : 2L, ((Number)cursor.value(6)).longValue());
                assertEquals("VALIDATED", cursor.value(7).toString());
                assertEquals(PRINCIPAL, cursor.value(8).toString());
            }
            assertThat(cursor.next()).isFalse();
        }
    }

    private static SubmitQueryResponse submitShow(HttpClient client, String base, String token) throws Exception {
        var request = bearer(HttpRequest.newBuilder(URI.create(base + "submit")), token)
                .header("Idempotency-Key", LiveQueryJournalReadback.KEY).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SHOW CATALOGS\"}"));
        return JsonMapperFactory.shared().readValue(execute(client, request, 200), SubmitQueryResponse.class);
    }

    private static void awaitDrain(HttpClient client, String path, String token) {
        String wait = path + "?afterVersion=0&waitMs=5000&until=DRAINED";
        await().pollDelay(Duration.ZERO).atMost(CALL)
                .until(() -> Boolean.TRUE.equals(readState(client, wait, token).drained()));
    }

    static QueryStatusResponse readState(HttpClient client, String path, String token) throws Exception {
        var request = bearer(HttpRequest.newBuilder(URI.create(path)), token)
                .header("X-Pangrova-Query-Observer", UUID.randomUUID().toString()).GET();
        return JsonMapperFactory.shared().readValue(execute(client, request, 200), QueryStatusResponse.class);
    }

    private record SessionRun(Assignment assignment, long revision, Optional<SubmitQueryResponse> alteration) {}

    private static SessionRun verifySessions(SignedOidcIssuer issuer, int port, boolean alter) throws Exception {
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
        String base = "http://127.0.0.1:" + port + "/v1/query/";
        String body = """
                {"query":"SET 'schema' = 'analytics'","sql_session":{"session_id":"%s","revision":%d}}
                """.formatted(first.sessionId(), first.revision());
        var submit = bearer(HttpRequest.newBuilder(URI.create(base + "submit")), member)
                .header("Idempotency-Key", "session-set-schema").header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        var accepted = JsonMapperFactory.shared().readValue(execute(client, submit, 200), SubmitQueryResponse.class);
        String path = base + accepted.queryId() + "/state";
        var ready = readState(client, path + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL", member);
        assertThat(ready.error()).as(ready.toString()).isNull();
        assertThat(ready.resultEndpoint()).isNotNull();
        try (var fetcher = new FlightResultFetcher();
             var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 5_000)) {
            assertThat(cursor.next()).isTrue();
            assertEquals(first.sessionId().toString(), cursor.value(0).toString());
            assertEquals(Long.toString(first.revision() + 1), cursor.value(1).toString());
            assertThat(cursor.next()).isFalse();
        }
        awaitDrain(client, path, member);
        assertEquals("FINISHED", readState(client, path, member).state());
        String updated = execute(client, bearer(HttpRequest.newBuilder(selected).GET(), member), 200);
        SqlSessionRevisionResponse revision = json.readValue(updated);
        assertEquals(first.revision() + 1, revision.revision());
        assertThat(revision.properties()).containsEntry("schema", "analytics");
        assertEquals(accepted, JsonMapperFactory.shared().readValue(execute(client, submit, 200),
                SubmitQueryResponse.class));
        Optional<SubmitQueryResponse> alteration = alter
                ? Optional.of(verifyCatalogAlter(client, base, member, outsider, revision)) : Optional.empty();
        execute(client, bearer(HttpRequest.newBuilder(selected).DELETE(), outsider), 403);
        execute(client, bearer(HttpRequest.newBuilder(selected).DELETE(), member), 204);
        execute(client, bearer(HttpRequest.newBuilder(selected).DELETE(), member), 204);
        var receipt = URI.create(selected + "/receipts/" + accepted.queryId());
        var stored = execute(client, bearer(HttpRequest.newBuilder(receipt).GET(), member), 200);
        assertEquals(revision, json.<SqlSessionRevisionResponse>readValue(stored));
        var closedReplay = execute(client, bearer(post(endpoint, "open-session"), member), 200);
        assertEquals(first, json.<SqlSessionRevisionResponse>readValue(closedReplay));
        execute(client, bearer(HttpRequest.newBuilder(selected).GET(), member), 404);
        System.out.println("PASS SET advanced exactly once, Flight consumed and receipt verified after close");
        System.out.println("PASS real host HTTP OIDC 401/403, authenticated OPEN/REPLAY/HEAD/CLOSE");
        var assignment = new Assignment(first.sessionId(), accepted.queryId(), accepted.ownerEndpoint());
        return new SessionRun(assignment, revision.revision(), alteration);
    }

    private static SubmitQueryResponse verifyCatalogAlter(HttpClient client, String base, String member,
            String outsider, SqlSessionRevisionResponse revision) throws Exception {
        String body = """
                {"query":"%s","sql_session":{"session_id":"%s","revision":%d}}
                """.formatted(LiveQueryJournalReadback.ALTER, revision.sessionId(), revision.revision());
        var endpoint = URI.create(base + "submit");
        var submit = HttpRequest.newBuilder(endpoint).header("Idempotency-Key", LiveQueryJournalReadback.ALTER_KEY)
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
        execute(client, bearer(submit.copy(), outsider), 403);
        var original = bearer(submit, member);
        var accepted = JsonMapperFactory.shared().readValue(execute(client, original, 200), SubmitQueryResponse.class);
        String path = base + accepted.queryId() + "/state";
        var ready = readState(client, path + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL", member);
        assertThat(ready.error()).as(ready.toString()).isNull();
        if (ready.resultEndpoint() != null) {
            try (var fetcher = new FlightResultFetcher();
                 var cursor = fetcher.open(ready.resultEndpoint(), System.currentTimeMillis() + 5_000)) {
                assertThat(cursor.next()).isFalse();
            }
        }
        awaitDrain(client, path, member);
        var terminal = readState(client, path, member);
        assertThat(terminal.state()).as(terminal.toString()).isEqualTo("FINISHED");
        assertEquals(accepted, JsonMapperFactory.shared().readValue(execute(client, original, 200),
                SubmitQueryResponse.class));
        System.out.println("PASS OIDC SQL ALTER CATALOG through the original session and replay");
        return accepted;
    }

    static HttpRequest.Builder bearer(HttpRequest.Builder request, String token) {
        return request.header("Authorization", "Bearer " + token);
    }

    static HttpRequest.Builder post(URI endpoint, String key) {
        String body = "{\"properties\":{},\"lifetime_ms\":300000}";
        return HttpRequest.newBuilder(endpoint).header("Content-Type", "application/json")
                .header("Idempotency-Key", key).POST(HttpRequest.BodyPublishers.ofString(body));
    }

    static String execute(HttpClient client, HttpRequest.Builder request, int status) throws Exception {
        var response = client.send(request.timeout(CALL).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(status, response.statusCode(), response::body);
        return response.body();
    }

    private static CoordinatorBootstrapConfig dedicatedQueryConfig(
            SignedOidcIssuer issuer, String id, String peerKey, int httpPort, String internalKey, boolean combined,
            boolean governance) {
        var security = SecurityConfigurationLoader.load(PangrovaConfiguration.fromYaml(Map.of(
                "security.enabled", "true",
                "security.auth.type", "OAUTH2",
                "security.auth.properties.issuer-uri", issuer.uri(),
                "security.auth.properties.audience", "pangrova",
                "coordinator.internal-auth-secret", internalKey,
                "coordinator.query-peer-key", peerKey)));
        var defaults = CoordinatorBootstrapConfig.QueryConfig.defaults();
        var budgets = new CoordinatorBootstrapConfig.QueryConfig(defaults.queryTimeoutSeconds(),
                defaults.timeoutCheckIntervalSeconds(), defaults.taskTimeoutSeconds(),
                defaults.queryRetentionSeconds(), defaults.queryCleanupIntervalSeconds(),
                new org.pangrova.scheduler.api.resource.SpillBudget(
                        org.pangrova.config.constants.CoordinatorOptions.TASK_SPILL_MAX_BYTES.defaultValue()),
                defaults.workerMaxRetry(), defaults.placementProvider(), defaults.adaptiveQueryEnabled());
        return new CoordinatorBootstrapConfig(new CoordinatorBootstrapConfig.CoreConfig(id, httpPort,
                CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS,
                combined ? CoordinatorDeploymentRole.COMBINED : CoordinatorDeploymentRole.QUERY, "127.0.0.1"),
                new CoordinatorBootstrapConfig.FeatureFlags(
                        false, true, true, governance, false, true, false,
                        false, false, false, EMBEDDING || GENERATED_CREATE, false, org.pangrova.config.enums.ShuffleMode.NATIVE, List.of()),
                budgets,
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), security, null);
    }
}
