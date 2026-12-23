package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.constants.CoordinatorOptions;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.feature.DatasetPhysicalServingPolicy;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.workflow.postgresql.generation.PostgresGenerationStores;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.server.bootstrap.VerifiedDatasetDeployment;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Test-only launcher over the exact normal Coordinator bootstrap. The test process receives
 * only receipts at its private fixture directory; there is no new HTTP route or product feature flag.
 */
public final class MaterializedDatasetQualificationMain {
    public static final String CATALOG = "spec_catalog";
    public static final String SCHEMA = "default";
    public static final String DATASET = "materialized_qualification";
    public static final String OSS_DESTINATION = "training_artifacts";
    public static final String FIRST = CATALOG + "." + SCHEMA + ".materialized_first";
    public static final String SECOND = CATALOG + "." + SCHEMA + ".materialized_second";
    public static final Duration TIMEOUT = Duration.ofMinutes(3);

    public record Input(UserIdentity actor, String tenant, long firstSnapshot, long secondSnapshot,
            String destination) {
        public Input(UserIdentity actor, String tenant, long firstSnapshot, long secondSnapshot) {
            this(actor, tenant, firstSnapshot, secondSnapshot, CATALOG);
        }

        public Input {
            if (actor == null || tenant == null || tenant.isBlank() || firstSnapshot <= 0 || secondSnapshot <= 0
                    || (!CATALOG.equals(destination) && !OSS_DESTINATION.equals(destination))) {
                throw new IllegalArgumentException("Invalid bounded materialized fixture");
            }
        }
    }

    public record Publication(String manifest, long rows) {}

    public enum Probe { TERMINAL, COMPUTE, SINGLETON_TERMINAL }

    public record Preflight(String coordinator, String roles, String nativeLibrary, String worker, String inventory,
            Map<String, String> snapshots, Probe probe) {}

    public record MixedInput(UserIdentity actor, String tenant, Map<String, String> snapshots) {}

    public record MixedPublication(String manifest, long rows, String job, String generation) {}

    private MaterializedDatasetQualificationMain() {}

    public static void main(String[] args) throws Exception {
        var properties = ServerConfigurationLoader.load(args, "coordinator.yml");
        PangrovaCoordinatorMain.coordinatorValidator().validate(properties);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(properties);
        PangrovaCoordinatorMain.validateProductionInternalAuth(config);
        Path directory = Path.of(System.getProperty("pangrova.test.materialized-qualification")).toRealPath();
        Path inventory = directory.resolve("registered-worker.pb");
        var probe = Files.isRegularFile(inventory) ? JsonMapperFactory.shared().readValue(
                directory.resolve("preflight.json").toFile(), Preflight.class) : null;
        var bootstrap = probe != null
                ? isolatedExportProbe(config, Path.of(properties.getString(CoordinatorOptions.ADMISSION_STATE_DIRECTORY)),
                        inventory, probe)
                : PangrovaCoordinatorMain.configuredBootstrap(properties, config);
        Runtime.getRuntime().addShutdownHook(new Thread(bootstrap::shutdown, "coordinator-shutdown"));
        try {
            bootstrap.start();
            if (probe == null) {
                qualify(bootstrap, directory);
            } else if (probe.probe() != Probe.SINGLETON_TERMINAL) {
                qualifyMixed(bootstrap, directory, probe);
            }
            bootstrap.awaitShutdown();
        } finally {
            bootstrap.shutdown();
        }
    }

    /**
     * Disposable test JVM only. Pin private candidate dispatch to the original observed Worker.
     * There is no signed acceptance here. Neither public materialization nor physical serving is installed.
     */
    private static CoordinatorBootstrap isolatedExportProbe(CoordinatorBootstrapConfig config, Path state,
            Path registration, Preflight probe) throws Exception {
        var artifact = VerifiedDatasetDeployment.runningArtifact(PangrovaCoordinatorMain.class);
        String coordinator = Sha256Digests.sha256Hex(Files.readAllBytes(artifact));
        byte[] inventory = Files.readAllBytes(registration);
        var capabilities = org.pangrova.protocol.v2.CapabilityInventory.parseFrom(inventory);
        if (capabilities.equals(org.pangrova.protocol.v2.CapabilityInventory.getDefaultInstance())) {
            throw new IllegalStateException("Missing registered Worker inventory");
        }
        String digest = Sha256Digests.sha256Hex(inventory);
        if (!digest.equals(probe.inventory()) || !coordinator.equals(probe.coordinator())
                || probe.worker().isBlank() || !Sha256Digests.isSha256Hex(probe.nativeLibrary())
                || !Sha256Digests.isSha256Hex(probe.roles())) {
            throw new IllegalStateException("Mixed probe differs from its observed deployment");
        }
        String preflight = Sha256Digests.sha256Hex(Files.readAllBytes(registration.resolveSibling("preflight.json")));
        var candidate = new DatasetPhysicalServingPolicy.Qualification(coordinator, preflight, digest,
                Set.of(Set.of(ConnectorFormat.ICEBERG, ConnectorFormat.PAIMON, ConnectorFormat.LANCE)));
        var base = DatasetPhysicalServingPolicy.unavailable();
        var privateOnly = switch (probe.probe()) {
            case SINGLETON_TERMINAL -> base.withQualifiedSingletonTerminalExport(coordinator,
                    new DatasetPhysicalServingPolicy.Qualification(coordinator, preflight, digest,
                            Set.of(Set.of(ConnectorFormat.ICEBERG))));
            case TERMINAL -> base.withQualifiedTerminalExport(coordinator, candidate);
            case COMPUTE -> base.withQualifiedComputeExport(coordinator, candidate);
        };
        return new CoordinatorBootstrap(config, state, null, null, null,
                new CoordinatorQueryReleasePolicies(Optional.empty(), Optional.of(privateOnly)));
    }

    private static void qualifyMixed(CoordinatorBootstrap bootstrap, Path directory, Preflight probe)
            throws Exception {
        Path request = directory.resolve("mixed.json");
        waitFor(() -> Files.isRegularFile(request), "registered candidate workers");
        var input = JsonMapperFactory.shared().readValue(request.toFile(), MixedInput.class);
        var sources = List.of("lake.db.docs", "ice_archive.db.docs", "lance_physical.default.records");
        if (!input.snapshots().keySet().equals(Set.copyOf(sources)) || !probe.snapshots().equals(input.snapshots())) {
            throw new IllegalStateException("Expected all three independently retained sources");
        }
        var caller = new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", "lake", "schema", "db"),
                input.actor(), input.tenant(), Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var services = bootstrap.datasetQualificationServices();
        var observed = persistedReceipts(bootstrap);
        String dataset = DATASET + "_" + probe.probe().name().toLowerCase(java.util.Locale.ROOT);
        var name = Identifier.of("lake", "db", dataset);
        var key = TrainingDatasetStatementService.key(name, 1, caller);
        var query = bootstrap.getQueryManager();
        String union = sources.stream().map(source -> "SELECT id FROM " + source)
                .collect(java.util.stream.Collectors.joining(" UNION ALL "));
        boolean compute = probe.probe() == Probe.COMPUTE;
        String sql = compute ? "SELECT id FROM (" + union + ") AS combined GROUP BY id" : union;
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", input.snapshots(), "source_query", sql,
                "schema", Map.of("id", "BIGINT"), "lineage", sources,
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "MATERIALIZED"));
        var statement = new CreateTrainingDatasetStatement(name, 1, false, definition);
        admitted(query, caller, session -> services.statements().createMaterializedQualificationCandidate(statement, session));
        var published = awaitPublished(services.statements(), query, caller, key);
        var export = published.export().orElseThrow();
        long rows = published.published().orElseThrow().rowCount();
        String manifest = published.readManifestSha256().orElseThrow();
        if (rows != (compute ? 6 : 7) || observed.sourceHolds(key).size() != 3) {
            throw new IllegalStateException("Mixed export lost retained members or rows");
        }
        write(directory.resolve("published.json"), new MixedPublication(manifest, rows, export.jobId(), export.generation()));
        read(services, observed, caller, directory, "lake", "db", dataset, manifest, 0, rows, "full");
        read(services, observed, caller, directory, "lake", "db", dataset, manifest, 1, rows - 1, "range");
        Files.createFile(directory.resolve("complete"));
    }

    private static void qualify(CoordinatorBootstrap bootstrap, Path directory) throws Exception {
        Path request = directory.resolve("input.json");
        waitFor(() -> Files.isRegularFile(request), "source publication");
        var input = JsonMapperFactory.shared().readValue(request.toFile(), Input.class);
        var caller = new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", input.destination(), "schema", SCHEMA),
                input.actor(), input.tenant(), Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var services = bootstrap.datasetQualificationServices();
        var observed = persistedReceipts(bootstrap);
        var name = Identifier.of(input.destination(), SCHEMA, DATASET);
        var key = TrainingDatasetStatementService.key(name, 1, caller);
        var query = bootstrap.getQueryManager();
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(FIRST, Long.toString(input.firstSnapshot()),
                        SECOND, Long.toString(input.secondSnapshot())),
                "source_query", "SELECT id FROM " + FIRST + " UNION ALL SELECT id FROM " + SECOND,
                "schema", Map.of("id", "BIGINT"), "lineage", List.of(FIRST, SECOND),
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "MATERIALIZED"));
        var statement = new CreateTrainingDatasetStatement(name, 1, false, definition);
        admitted(query, caller, session -> services.statements().createMaterializedQualificationCandidate(statement, session));
        var published = awaitPublished(services.statements(), query, caller, key);
        long rows = published.published().orElseThrow().rowCount();
        if (rows != 4 || published.readManifestSha256().isEmpty()) {
            throw new IllegalStateException("Materialized generation did not freeze its four retained source rows");
        }
        String manifest = published.readManifestSha256().orElseThrow();
        if (OSS_DESTINATION.equals(input.destination())) {
            write(directory.resolve("published.json"), new Publication(manifest, rows));
            waitFor(() -> Files.isRegularFile(directory.resolve("publication.observed")), "exact provider observation");
        }
        read(services, observed, caller, directory, input.destination(), SCHEMA, DATASET, manifest, 0, rows, "full");
        read(services, observed, caller, directory, input.destination(), SCHEMA, DATASET, manifest, 1, 3, "range");
        read(services, observed, caller, directory, input.destination(), SCHEMA, DATASET, manifest, 0, rows, "close");
        if (observed.sourceHolds(key).size() != 2
                || observed.sourceHolds(key).stream()
                        .anyMatch(member -> member.state()
                            != org.pangrova.ai.control.enums.TrainingDatasetPinState.PINNED)) {
            throw new IllegalStateException("Published generation lost its retained input ownership");
        }
        Files.createFile(directory.resolve("complete"));
    }

    private static TrainingDatasetLifecycleStore.Version awaitPublished(TrainingDatasetStatementService statements,
            QueryManager query, QuerySession caller, TrainingDatasetLifecycleStore.Key key) throws Exception {
        Instant deadline = Instant.now().plus(TIMEOUT);
        do {
            var version = admitted(query, caller, session -> statements.publishMaterializedQualificationCandidate(key, session));
            if (version.state() == TrainingDatasetState.PUBLISHED) return version;
            if (version.state() == TrainingDatasetState.FAILED) {
                throw new IllegalStateException("Retained materialization failed");
            }
            TimeUnit.MILLISECONDS.sleep(500);
        } while (Instant.now().isBefore(deadline));
        throw new IllegalStateException("Timed out waiting for real Native generation publication");
    }

    /** Use the same durable query owner as normal internal metadata/read operations. */
    static <T> T admitted(QueryManager queries, QuerySession caller, Function<QuerySession, T> operation)
            throws Exception {
        String id = UUID.randomUUID().toString();
        var result = new AtomicReference<T>();
        var finished = queries.submitAdmittedRead(id, "RETAINED DATASET TEST FIXTURE",
                caller.withQueryId(id), (state, session) -> {
                    if (!state.hasJournalOwnership() || !state.tryTransition(QueryState.PLANNING)) {
                        throw new IllegalStateException("Fixture metadata operation lacks an ordinary query owner");
                    }
                    result.set(operation.apply(session));
                    state.markNoResult();
                    state.toFinisher().run();
                    return CompletableFuture.completedFuture(QueryDispatchOutcome.none());
                }).toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        if (!id.equals(finished.queryId()) || finished.state() != QueryState.FINISHED
                || finished.resultDisposition() != ResultDisposition.NONE || result.get() == null) {
            throw new IllegalStateException("Fixture metadata query did not finish");
        }
        return result.get();
    }

    private static TrainingDatasetLifecycleStore persistedReceipts(CoordinatorBootstrap bootstrap) {
        var database = java.util.Objects.requireNonNull(bootstrap.metadataDataSource(),
                "Materialized qualification requires its original PostgreSQL metadata store");
        // Use the same production database and store composition as the Coordinator.
        // This process fixture only observes source holds and terminal read receipts.
        var artifacts = new PostgresGenerationStores(new JdbcCurrentModelAuthority(),
                CoordinatorTableWriteAuthority.create());
        return DataCatalogStores.trainingDatasets(database, artifacts.builds(database), artifacts.authority(),
                new JdbcExecutionTransactionFence());
    }

    private static void read(QueryBootstrap.DatasetQualificationServices services,
            TrainingDatasetLifecycleStore observed, QuerySession caller,
            Path directory, String destination, String schema, String dataset, String manifest,
            long start, long stop, String kind)
            throws Exception {
        var range = new TrainingDatasetReadService.Range(destination, schema, dataset, 1, manifest, "all", 0,
                TrainingDatasetLifecycleStore.ORDER_VERSION, start, stop, List.of("id"));
        var page = services.reads().nextMaterializedQualificationPage(range, caller);
        if (page.pageStop() != stop) throw new IllegalStateException("Expected one bounded fixture page");
        var opened = services.reads().openMaterializedQualificationRange(range, caller).toCompletableFuture()
                .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        write(directory.resolve(kind + ".json"), opened);
        waitFor(() -> Files.isRegularFile(directory.resolve(kind + ".consumed")), kind + " Flight consumer");
        services.reads().close(caller.tenantId(), opened.readId(), caller.userIdentity().principal());
        waitFor(() -> observed.findRead(caller.tenantId(), opened.readId())
                .filter(lease -> lease.state() == TrainingDatasetReadState.DRAINED).isPresent(),
                kind + " exact physical drain");
        Files.createFile(directory.resolve(kind + ".drained"));
    }

    private static void waitFor(java.util.function.BooleanSupplier ready, String operation) throws InterruptedException {
        Instant deadline = Instant.now().plus(TIMEOUT);
        while (!ready.getAsBoolean()) {
            if (!Instant.now().isBefore(deadline)) throw new IllegalStateException("Timed out: " + operation);
            TimeUnit.MILLISECONDS.sleep(100);
        }
    }

    public static void write(Path path, Object record) throws Exception {
        Path staging = Files.createTempFile(path.getParent(), "fixture-", ".json");
        try {
            JsonMapperFactory.shared().writeValue(staging.toFile(), record);
            Files.move(staging, path, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(staging);
        }
    }
}
