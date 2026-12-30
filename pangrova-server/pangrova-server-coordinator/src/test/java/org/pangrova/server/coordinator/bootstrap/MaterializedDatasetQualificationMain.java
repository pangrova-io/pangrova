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

    public record DrainedRead(String readId, String manifest, String strategy, boolean privateVector,
            List<String> sources) {}

    public enum Probe { TERMINAL, COMPUTE, SINGLETON_TERMINAL, TYPED_SINGLETON, TYPED_SINGLETON_OSS_INPUT }

    public record Preflight(String coordinator, String roles, String nativeLibrary, String worker, String inventory,
            Map<String, String> snapshots, Probe probe) {}

    public record MixedInput(UserIdentity actor, String tenant, Map<String, String> snapshots) {}

    public record TypedInput(UserIdentity actor, String tenant, Map<String, String> snapshots,
            String sourceQuery, Map<String, String> schema, List<String> columns, long rows) {}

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
        var originalWriter = PangrovaCoordinatorMain.readIcebergWriter(args,
                VerifiedDatasetDeployment.runningArtifact(PangrovaCoordinatorMain.class));
        var bootstrap = probe != null
                ? isolatedExportProbe(config, Path.of(properties.getString(CoordinatorOptions.ADMISSION_STATE_DIRECTORY)),
                        inventory, probe, originalWriter)
                : PangrovaCoordinatorMain.configuredBootstrap(properties, config, Optional.empty(), originalWriter);
        if (probe != null) {
            // The private release policy is its only override. This process uses the exact
            // enrolled Meta identity, SQL session, journal and original-object routes of a
            // normal coordinator; a missing route must fail closed, never open a local store.
            PangrovaCoordinatorMain.configureMetaDeployment(properties, bootstrap);
        }
        if (probe != null && probe.probe() == Probe.TYPED_SINGLETON_OSS_INPUT) {
            // The normal separately signed ordinary generated-input reader is
            // the only remote artifact role admitted to this private typed probe.
            var reader = CoordinatorGeneratedValuesReadDeployment.load(args,
                    VerifiedDatasetDeployment.runningArtifact(PangrovaCoordinatorMain.class)).orElseThrow(() ->
                            new IllegalStateException("Private OSS generated input requires its signed ordinary reader"));
            if (reader.geometry().provider() != org.pangrova.common.enums.StorageType.OSS
                    || !reader.geometry().workerId().equals(probe.worker())
                    || !Sha256Digests.equalSha256(reader.proof().observedArtifacts().inventorySha256(),
                            probe.inventory())) {
                throw new IllegalStateException("Private OSS generated input differs from its original observed Worker");
            }
            bootstrap.configureGeneratedValuesRead(reader);
        }
        Runtime.getRuntime().addShutdownHook(new Thread(bootstrap::shutdown, "coordinator-shutdown"));
        try {
            bootstrap.start();
            if (probe == null) {
                qualify(bootstrap, directory);
            } else if (probe.probe() == Probe.TYPED_SINGLETON
                    || probe.probe() == Probe.TYPED_SINGLETON_OSS_INPUT) {
                qualifyTyped(bootstrap, directory, probe);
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
            Path registration, Preflight probe, Optional<IcebergOriginalSdkWriteDeployment> originalWriter) throws Exception {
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
            case TYPED_SINGLETON, TYPED_SINGLETON_OSS_INPUT -> base.withObservedTypedCandidate(
                    coordinator, digest, Set.of(ConnectorFormat.ICEBERG));
        };
        return new CoordinatorBootstrap(config, state, null, null, originalWriter.orElse(null),
                new CoordinatorQueryReleasePolicies(Optional.empty(), Optional.of(privateOnly)));
    }

    /** A private fixture supplies original frozen generated input; this process only observes real output. */
    private static void qualifyTyped(CoordinatorBootstrap bootstrap, Path directory, Preflight probe)
            throws Exception {
        qualifyTypedCase(bootstrap, directory.resolve("rows"), probe, false);
        qualifyTypedCase(bootstrap, directory.resolve("empty"), probe, true);
        Files.createFile(directory.resolve("complete"));
    }

    private static void qualifyTypedCase(CoordinatorBootstrap bootstrap, Path directory, Preflight probe, boolean empty)
            throws Exception {
        Path request = directory.resolve("typed.json");
        waitFor(() -> Files.isRegularFile(request), "registered typed candidate source");
        var input = JsonMapperFactory.shared().readValue(request.toFile(), TypedInput.class);
        if (input.snapshots().size() != 1 || !probe.snapshots().equals(input.snapshots())
                || input.rows() < 0 || input.rows() > 128 || empty != (input.rows() == 0) || input.columns().isEmpty()
                || !input.schema().keySet().equals(Set.copyOf(input.columns()))) {
            throw new IllegalStateException("Typed probe differs from its one bounded retained source");
        }
        String[] source = input.snapshots().keySet().iterator().next().split("\\.", -1);
        if (source.length != 3 || java.util.Arrays.stream(source).anyMatch(String::isBlank)) {
            throw new IllegalStateException("Invalid private typed source name");
        }
        var caller = new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", source[0], "schema", source[1]),
                input.actor(), input.tenant(), Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var services = bootstrap.datasetQualificationServices();
        var observed = services.statements();
        String dataset = DATASET + "_typed_" + (empty ? "empty" : "rows");
        var name = Identifier.of(source[0], source[1], dataset);
        var key = TrainingDatasetStatementService.key(name, 1, caller);
        var query = bootstrap.getQueryManager();
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", input.snapshots(), "source_query", input.sourceQuery(),
                "schema", input.schema(), "lineage", input.snapshots().keySet(),
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "MATERIALIZED"));
        var statement = new CreateTrainingDatasetStatement(name, 1, false, definition);
        admitted(query, caller, session -> services.statements().createTypedMaterializedQualificationCandidate(
                statement, session));
        var published = awaitPublished(services.statements(), query, caller, key);
        var export = published.export().orElseThrow();
        long rows = published.published().orElseThrow().rowCount();
        String manifest = published.readManifestSha256().orElseThrow();
        if (rows != input.rows() || observed.retainedSourceReceipts(key).size() != 1) {
            throw new IllegalStateException("Typed export lost the original retained source or rows");
        }
        write(directory.resolve("published.json"), new MixedPublication(manifest, rows, export.jobId(), export.generation()));
        if (rows == 0) {
            var description = admitted(query, caller,
                    session -> services.statements().describeEmptyTypedQualificationResult(key, session));
            write(directory.resolve("empty.json"), description.arrowSchema().orElseThrow());
            waitFor(() -> Files.isRegularFile(directory.resolve("empty.consumed")), "exact empty schema oracle");
        } else {
            read(services, observed, caller, directory, source[0], source[1], dataset, published, 0, rows, "full", input.columns());
            if (rows > 2) {
                var reversed = new java.util.ArrayList<>(input.columns());
                java.util.Collections.reverse(reversed);
                read(services, observed, caller, directory, source[0], source[1], dataset, published,
                        1, rows - 1, "range", List.copyOf(reversed));
            }
        }
        Files.createFile(directory.resolve("complete"));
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
        var observed = services.statements();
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
        if (rows != (compute ? 6 : 7) || observed.retainedSourceReceipts(key).size() != 3) {
            throw new IllegalStateException("Mixed export lost retained members or rows");
        }
        write(directory.resolve("published.json"), new MixedPublication(manifest, rows, export.jobId(), export.generation()));
        read(services, observed, caller, directory, "lake", "db", dataset, published, 0, rows, "full");
        read(services, observed, caller, directory, "lake", "db", dataset, published, 1, rows - 1, "range");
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
        var observed = services.statements();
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
            write(directory.resolve("published.json"), new MixedPublication(manifest, rows,
                    published.export().orElseThrow().jobId(), published.export().orElseThrow().generation()));
            waitFor(() -> Files.isRegularFile(directory.resolve("publication.observed")), "exact provider observation");
        }
        read(services, observed, caller, directory, input.destination(), SCHEMA, DATASET, published, 0, rows, "full");
        read(services, observed, caller, directory, input.destination(), SCHEMA, DATASET, published, 1, 3, "range");
        read(services, observed, caller, directory, input.destination(), SCHEMA, DATASET, published, 0, rows, "close");
        if (observed.retainedSourceReceipts(key).size() != 2
                || observed.retainedSourceReceipts(key).stream()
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

    private static void read(QueryBootstrap.DatasetQualificationServices services,
            TrainingDatasetStatementService observed, QuerySession caller,
            Path directory, String destination, String schema, String dataset, TrainingDatasetLifecycleStore.Version published,
            long start, long stop, String kind)
            throws Exception {
        read(services, observed, caller, directory, destination, schema, dataset, published, start, stop, kind,
                List.of("id"));
    }

    private static void read(QueryBootstrap.DatasetQualificationServices services,
            TrainingDatasetStatementService observed, QuerySession caller, Path directory, String destination,
            String schema, String dataset, TrainingDatasetLifecycleStore.Version published, long start, long stop,
            String kind, List<String> columns)
            throws Exception {
        var range = new TrainingDatasetReadService.Range(destination, schema, dataset, 1,
                published.readManifestSha256().orElseThrow(), "all", 0,
                TrainingDatasetLifecycleStore.ORDER_VERSION, start, stop, columns);
        var page = services.reads().nextMaterializedQualificationPage(range, caller);
        if (page.pageStop() != stop) throw new IllegalStateException("Expected one bounded fixture page");
        var opened = services.reads().openMaterializedQualificationRange(range, caller).toCompletableFuture()
                .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        write(directory.resolve(kind + ".json"), opened);
        waitFor(() -> Files.isRegularFile(directory.resolve(kind + ".consumed")), kind + " Flight consumer");
        services.reads().close(caller.tenantId(), opened.readId(), caller.userIdentity().principal());
        waitFor(() -> observed.retainedReadReceipt(caller.tenantId(), opened.readId())
                .filter(lease -> lease.state() == TrainingDatasetReadState.DRAINED).isPresent(),
                kind + " exact physical drain");
        var lease = observed.retainedReadReceipt(caller.tenantId(), opened.readId()).orElseThrow();
        var request = lease.request();
        if (lease.state() != TrainingDatasetReadState.DRAINED || !published.definition().key().equals(request.key())
                || !caller.userIdentity().principal().equals(request.principal())) {
            throw new IllegalStateException("Drained receipt changed dataset or reader");
        }
        var sources = observed.retainedSourceReceipts(request.key()).stream()
                .map(member -> member.hold().source().id()).toList();
        write(directory.resolve(kind + ".drained"), new DrainedRead(request.readId(), request.manifestSha256(),
                request.strategy().name(), published.definition().privateMaterializedVector(sources.size()), sources));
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
