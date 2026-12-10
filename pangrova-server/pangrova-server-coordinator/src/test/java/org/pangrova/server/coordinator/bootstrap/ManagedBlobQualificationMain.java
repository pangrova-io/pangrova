package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.coordinator.metadata.ManagedBlobRetainedQualification;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.connector.api.metadata.NativeOriginalInputLimits;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.dispatch.OriginalInputInsertAdmission;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryDispatchOutcome;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.table.api.identity.CatalogDeploymentIdentity;
import org.pangrova.types.RowField;
import org.pangrova.types.RowType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.VarbinaryType;
import org.pangrova.types.primitive.VarcharType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Test-only trusted Coordinator launcher; no new public SQL or HTTP qualification route. */
public final class ManagedBlobQualificationMain {
    public static final String DIRECTORY_PROPERTY = "pangrova.test.managed-blob-qualification";
    public static final String CATALOG = "blob_qualification";
    public static final String SCHEMA = "default";
    public static final String TABLE = "retained_media";
    public static final int MEDIA_BYTES = 128 * 1024;
    private static final Duration TIMEOUT = Duration.ofMinutes(3);
    private static final long MIB = 1024L * 1024;
    private static final NativeOriginalInputLimits LIMITS = new NativeOriginalInputLimits(4, MIB, 4 * MIB, 4);

    public record Input(UserIdentity actor, String tenant) {
        public Input {
            if (actor == null || tenant == null || tenant.isBlank()) {
                throw new IllegalArgumentException("Managed Blob fixture requires its authenticated tenant");
            }
        }
    }

    public record Receipt(String executionId, String fingerprint, String readOwner, long readBytes, String readSha256,
            List<ManagedBlobRetainedQualification.RangeRead> ranges) {}

    private ManagedBlobQualificationMain() {}

    public static void main(String[] args) throws Exception {
        var properties = ServerConfigurationLoader.load(args, "coordinator.yml");
        PangrovaCoordinatorMain.coordinatorValidator().validate(properties);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(properties);
        PangrovaCoordinatorMain.validateProductionInternalAuth(config);
        var bootstrap = PangrovaCoordinatorMain.configuredBootstrap(properties, config);
        Runtime.getRuntime().addShutdownHook(new Thread(bootstrap::shutdown, "coordinator-shutdown"));
        try {
            bootstrap.start();
            qualify(bootstrap, Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath());
            bootstrap.awaitShutdown();
        } finally {
            bootstrap.shutdown();
        }
    }

    private static void qualify(CoordinatorBootstrap bootstrap, Path directory) throws Exception {
        Path request = directory.resolve("input.json");
        await(() -> Files.isRegularFile(request), "catalog and versioned object store");
        var input = JsonMapperFactory.shared().readValue(request.toFile(), Input.class);
        var caller = new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", CATALOG, "schema", SCHEMA),
                input.actor(), input.tenant(), Optional.empty(), new OtelExecutionTraceContextFactory().capture());
        // Trusted fixture setup only. The private definition uses the actual connector/Native port,
        // the ordinary table-registration path and durable tenant metadata, not SQL bypass flags.
        createDefinition(bootstrap, caller);
        String queryId = UUID.randomUUID().toString();
        String sql = insertSql();
        var statement = new AntlrSqlParser().parse(sql);
        var admission = new OriginalInputInsertAdmission(queryId, input.tenant(),
                new QualifiedTableName(CATALOG, SCHEMA, TABLE), LIMITS);
        var queries = bootstrap.getQueryManager();
        var dispatcher = bootstrap.originalInputQualificationDispatcher();
        var submitted = queries.submitAdmittedWrite(queryId, sql, caller.withQueryId(queryId),
                (state, admitted) -> dispatcher.startOriginalInputInsert(state, statement, admitted, admission))
                .toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        if (!queryId.equals(submitted.queryId())) throw new IllegalStateException("Original write query differs");
        await(() -> queries.getQueryStateWithJournalFallback(queryId).map(state ->
                state == QueryState.FINISHED || state == QueryState.FAILED || state == QueryState.CANCELLED)
                .orElse(false), "actual Worker and source publication");
        if (queries.getQueryStateWithJournalFallback(queryId).orElseThrow() != QueryState.FINISHED) {
            throw new IllegalStateException("Original Blob write failed: " + queryId);
        }
        var journal = new JdbcWriteCommitJournal(bootstrap.metadataDataSource());
        var entry = journal.getEntry(queryId).orElseThrow();
        if (entry.state() != WriteCommitState.COMMITTED || entry.publication() == null
                || entry.publication().publishedVersion() != 1) {
            throw new IllegalStateException("Original Blob write has no actual committed publication");
        }
        Path staging = directory.resolve("receipt.staging");
        var read = readRetainedBlob(bootstrap, caller, entry.commitFingerprint());
        JsonMapperFactory.shared().writeValue(staging.toFile(), new Receipt(queryId, entry.commitFingerprint(),
                read.owner(), read.payload().bytes(), read.payload().sha256(), read.payload().ranges()));
        Files.move(staging, directory.resolve("receipt.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }

    private record RetainedRead(String owner, ManagedBlobRetainedQualification.Read payload) {}

    private static RetainedRead readRetainedBlob(CoordinatorBootstrap bootstrap, QuerySession caller,
            String fingerprint) throws Exception {
        int fieldId = acceptedFieldId(bootstrap, fingerprint);
        String id = UUID.randomUUID().toString();
        var result = new AtomicReference<RetainedRead>();
        String select = "SELECT payload FROM " + CATALOG + "." + SCHEMA + "." + TABLE;
        var submitted = bootstrap.getQueryManager().submitAdmittedRead(id, select, caller.withQueryId(id),
                (state, session) -> {
                    if (!state.hasJournalOwnership() || !state.tryTransition(QueryState.PLANNING)) {
                        throw new IllegalStateException("Retained Blob read requires its ordinary query owner");
                    }
                    result.set(readWithHold(bootstrap, session, select, fingerprint, fieldId));
                    state.markNoResult();
                    state.toFinisher().run();
                    return CompletableFuture.completedFuture(QueryDispatchOutcome.none());
                }).toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        if (!id.equals(submitted.queryId()) || submitted.state() != QueryState.FINISHED
                || submitted.resultDisposition() != ResultDisposition.NONE || result.get() == null) {
            throw new IllegalStateException("Retained Blob qualification did not finish");
        }
        return result.get();
    }

    private static RetainedRead readWithHold(CoordinatorBootstrap bootstrap, QuerySession session, String select,
            String fingerprint, int fieldId) {
        var name = new QualifiedTableName(CATALOG, SCHEMA, TABLE);
        var table = new SchemaTableName(SCHEMA, TABLE);
        var catalog = bootstrap.getMetadataBootstrap().catalogRegistry().getCatalog(CATALOG);
        var connector = SessionContextConverter.toConnectorSession(session, CATALOG, SCHEMA);
        var metadata = catalog.getMetadata(connector);
        var selected = metadata.bindRead(connector, metadata.getTableHandle(connector, table));
        var snapshot = metadata.retainedPublication(connector, selected).orElseThrow();
        if (snapshot.version() != 1 || !snapshot.membershipId().equals(fingerprint)) {
            throw new IllegalStateException("Retained fixture read differs from its original accepted publication");
        }
        var bound = session.withSourceSnapshots(Map.of(
                PlanningSnapshotSelectors.tableKey(CATALOG, SCHEMA, TABLE), snapshot.version()));
        var relation = bootstrap.originalInputQualificationDispatcher()
                .compileSelectedAuthorizedRelation(select, bound, Map.of(name, selected), Map.of());
        var permissions = relation.requireReadPermissions();
        if (permissions.size() != 1 || !permissions.get(0).table().equals(name)
                || !permissions.get(0).columns().contains("payload")
                || permissions.get(0).observedPolicy().rowFilter().isPresent()
                || permissions.get(0).observedPolicy().columnMasks().values().stream().anyMatch(Optional::isPresent)) {
            throw new IllegalStateException("Raw media fixture requires its exact untransformed SELECT authorization");
        }
        var identity = selected.schemaIdentity().map(field -> field.tableIdentity())
                .or(selected.handle()::tableIdentity).orElseThrow();
        var owner = new SnapshotPinOwner("managed-blob-qualification-" + session.queryId(), 0, "read");
        var pins = metadata.getRetainedSnapshotPinProvider(connector).orElseThrow();
        String version = Long.toString(snapshot.version());
        pins.pinRetainedSnapshot(CATALOG, SCHEMA, TABLE, version, owner, identity);
        ManagedBlobRetainedQualification.Read media;
        try {
            media = ManagedBlobRetainedQualification.read(
                    bootstrap.originalInputQualificationStorage(catalog.getDescriptor()), connector,
                    new SourceTableKey(session.tenantId(), table), owner, snapshot, fieldId);
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
        // Retain uncertain failures for lifecycle reconciliation. Release only after joined Worker
        // reads and the owning sink have both completed, never merely because a request ended.
        pins.unpinRetainedSnapshot(CATALOG, SCHEMA, TABLE, version, owner, identity);
        return new RetainedRead(owner.indexId(), media);
    }

    private static int acceptedFieldId(CoordinatorBootstrap bootstrap, String fingerprint) throws Exception {
        try (var connection = bootstrap.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT b.inventory_bytes FROM managed_lance_blob_stages b
                        JOIN managed_source_publications p USING(fingerprint)
                        WHERE b.fingerprint=? AND p.state='ACCEPTED'
                        """)) {
            query.setString(1, fingerprint);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Accepted Blob inventory is absent");
                var inventory = LanceBlobStageInventory.parseFrom(row.getBytes(1));
                if (inventory.getBlobFieldIdsCount() != 1 || inventory.getBlobFieldIds(0) < 0
                        || inventory.getVersion() != 1 || inventory.getRows() != 1
                        || row.next()) {
                    throw new IllegalStateException("Retained Blob fixture lacks the exact accepted SDK field");
                }
                return inventory.getBlobFieldIds(0);
            }
        }
    }

    private static void createDefinition(CoordinatorBootstrap bootstrap, QuerySession caller) throws Exception {
        String queryId = UUID.randomUUID().toString();
        var registry = bootstrap.getMetadataBootstrap().catalogRegistry();
        var result = bootstrap.getQueryManager().submitAdmittedWrite(queryId, "CREATE MANAGED BLOB TEST FIXTURE",
                caller.withQueryId(queryId), (state, session) -> {
                    if (!state.hasJournalOwnership() || !state.tryTransition(QueryState.PLANNING)) {
                        throw new IllegalStateException("Fixture definition requires the ordinary query owner");
                    }
                    var catalog = registry.getCatalog(CATALOG);
                    var connector = SessionContextConverter.toConnectorSession(session, CATALOG, SCHEMA);
                    var metadata = catalog.getMetadata(connector);
                    var row = new RowType(List.of(new RowField("data", VarbinaryType.INSTANCE),
                            new RowField("uri", VarcharType.UNBOUNDED)));
                    var definition = new ConnectorTableMetadata(new SchemaTableName(SCHEMA, TABLE),
                            List.of("id", "payload"), List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                                    new ConnectorTableMetadata.Column("payload", PangrovaType.STRUCT,
                                            OptionalInt.empty(), row)),
                            Map.of("lance.blob.managed", "true", "lance.blob.column.payload", "true"));
                    var registrations = registry.tableControl().registrations();
                    registrations.requireCreatableName(CATALOG, SCHEMA, TABLE);
                    var output = metadata.createOriginalInputTable(connector, definition, LIMITS);
                    if (output.nativeOriginalArrowInputAllocation().isEmpty()) {
                        throw new IllegalStateException("Actual connector did not freeze original input");
                    }
                    var deployment = catalog.getDescriptor();
                    registrations.registerCreatedFromConnector(metadata, connector, CATALOG, SCHEMA, TABLE,
                            session.userIdentity().principal(), new CatalogDeploymentIdentity(
                                    deployment.incarnationId(), deployment.revision()));
                    state.markNoResult();
                    state.toFinisher().run();
                    return CompletableFuture.completedFuture(QueryDispatchOutcome.none());
                }).toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        if (result.state() != QueryState.FINISHED || result.resultDisposition() != ResultDisposition.NONE) {
            throw new IllegalStateException("Private fixture definition did not complete");
        }
    }

    /** Real binary SQL literal above the released SDK's 64 KiB inline cutoff, under parser limits. */
    static String insertSql() {
        byte[] media = mediaBytes();
        return "INSERT INTO " + CATALOG + "." + SCHEMA + "." + TABLE
                + " SELECT CAST(1 AS BIGINT), ROW(data => X'" + HexFormat.of().formatHex(media)
                + "', uri => CAST(NULL AS VARCHAR))";
    }

    /** Ordinary synthetic media with nonuniform bytes, so every requested offset is observable. */
    public static byte[] mediaBytes() {
        byte[] media = new byte[MEDIA_BYTES];
        new java.util.Random(5963L).nextBytes(media);
        return media;
    }

    private static void await(java.util.function.BooleanSupplier ready, String operation) throws InterruptedException {
        Instant deadline = Instant.now().plus(TIMEOUT);
        while (!ready.getAsBoolean()) {
            if (!Instant.now().isBefore(deadline)) throw new IllegalStateException("Timed out: " + operation);
            TimeUnit.MILLISECONDS.sleep(100);
        }
    }
}
