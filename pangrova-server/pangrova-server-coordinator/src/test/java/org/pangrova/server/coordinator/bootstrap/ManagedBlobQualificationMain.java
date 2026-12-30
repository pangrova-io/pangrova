package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.coordinator.metadata.ManagedBlobRetainedQualification;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.metastore.client.LanceDeclarationClient.BlobAcceptance;
import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.dispatch.OriginalInputInsertAdmission;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.syntax.AntlrSqlParser;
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

    public record Input(UserIdentity actor, String tenant, boolean initialOssOnly) {
        public Input(UserIdentity actor, String tenant) { this(actor, tenant, false); }
        public Input {
            if (actor == null || tenant == null || tenant.isBlank()) {
                throw new IllegalArgumentException("Managed Blob fixture requires its authenticated tenant");
            }
        }
    }

    public record Receipt(String executionId, String fingerprint, String readOwner, long readBytes, String readSha256,
            List<ManagedBlobRetainedQualification.RangeRead> ranges, long partitionId) {}

    public record Generations(Receipt initial, Receipt appended, Receipt inherited, Receipt referenced) {}

    public record InitialOss(String executionId, String fingerprint) {}

    public record ExtentContinuation(String parentFingerprint, int parentVersion, boolean heldMedia) {
        public ExtentContinuation(String parentFingerprint, int parentVersion) {
            this(parentFingerprint, parentVersion, false);
        }
        public ExtentContinuation {
            org.pangrova.common.crypto.Sha256Digests.requireSha256(parentFingerprint, "fixture parent");
            if (parentVersion < 1 || parentVersion > 2 || (heldMedia && parentVersion != 2)) {
                throw new IllegalArgumentException("Fixture continuation requires original version 1 or 2");
            }
        }
    }

    /** Test scheduling evidence only; current authorization still comes from the real original owner. */
    public record GenesisDefinition(String catalogIncarnation, long catalogRevision, String tenant,
            String tableId, long generation, long revision, String datasetUri, String schemaSha256) {
        public GenesisDefinition {
            org.pangrova.common.crypto.Sha256Digests.requireSha256(schemaSha256, "fixture schema");
            if (catalogIncarnation == null || catalogRevision <= 0 || tenant == null || tableId == null
                    || generation <= 0 || revision <= 0 || datasetUri == null || !datasetUri.startsWith("oss://")) {
                throw new IllegalArgumentException("Fixture requires its exact allocated original OSS definition");
            }
        }
    }

    /** Emitted by the isolated SQL owner after its real, provider-qualified empty declaration was selected. */
    public record GenesisCut(GenesisDefinition definition, java.util.UUID uuid, String exactProviderScope,
            String cohort) {}

    public record OssHeldGenerations(InitialOss initial, InitialOss appended, InitialOss referenced) {}

    public static final long HELD_OSS_OFFSET = 17;
    public static final long HELD_OSS_BYTES = MEDIA_BYTES - 29L;

    private ManagedBlobQualificationMain() {}

    public static void main(String[] args) throws Exception {
        var properties = ServerConfigurationLoader.load(args, "coordinator.yml");
        PangrovaCoordinatorMain.coordinatorValidator().validate(properties);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(properties);
        PangrovaCoordinatorMain.validateProductionInternalAuth(config);
        var bootstrap = configuredFixtureBootstrap(args, properties, config);
        Runtime.getRuntime().addShutdownHook(new Thread(bootstrap::shutdown, "coordinator-shutdown"));
        try {
            bootstrap.start();
            qualify(bootstrap, Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath());
            bootstrap.awaitShutdown();
        } finally {
            bootstrap.shutdown();
        }
    }

    private static CoordinatorBootstrap configuredFixtureBootstrap(String[] args,
            org.pangrova.config.PangrovaConfiguration properties, CoordinatorBootstrapConfig config)
            throws Exception {
        // The prior runtime uses its independently verified pinned launcher. Current
        // fixture roles (including dataset-only historical reads) always use the actual
        // packaged Coordinator release loader. No signed role args means unavailable roles.
        var artifact = org.pangrova.server.bootstrap.VerifiedRoleDeployment.runningArtifact(PangrovaCoordinatorMain.class);
        var release = PangrovaCoordinatorMain.loadRelease(args, artifact);
        var bootstrap = PangrovaCoordinatorMain.configuredBootstrap(properties, config,
                Optional.empty(), Optional.empty(), release);
        CoordinatorBlobExtentDeployment.load(args, artifact).ifPresent(bootstrap::configureBlobExtent);
        return bootstrap;
    }

    private static void qualify(CoordinatorBootstrap bootstrap, Path directory)
            throws Exception {
        Path request = directory.resolve("input.json");
        await(() -> Files.isRegularFile(request), "catalog and versioned object store");
        var input = JsonMapperFactory.shared().readValue(request.toFile(), Input.class);
        var caller = new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", CATALOG, "schema", SCHEMA),
                input.actor(), input.tenant(), Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        if (Files.isRegularFile(directory.resolve("retained-reader"))) {
            observeRetainedSelection(bootstrap, directory, input, caller);
            return;
        }
        if (Files.isRegularFile(directory.resolve("extent-read-only"))) {
            return;
        }
        if (Files.isRegularFile(directory.resolve("extent-continuation.json"))) {
            continueExtentFixture(bootstrap, directory, input, caller);
            return;
        }
        if (Files.isRegularFile(directory.resolve("genesis-definition-only"))) {
            if (!input.initialOssOnly()) {
                throw new IllegalArgumentException("Original genesis setup must be metadata-only");
            }
            createDefinition(bootstrap, caller, true);
            var cut = originalGenesisCut(bootstrap,input);
            Path ready = directory.resolve("definition-ready.staging");
            JsonMapperFactory.shared().writeValue(ready.toFile(),cut);
            Files.move(ready, directory.resolve("definition-ready"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            return;
        }
        if (Files.isRegularFile(directory.resolve("genesis-resume.json"))) {
            requireOriginalGenesisDefinition(bootstrap, directory, input);
            var initial = submitWrite(bootstrap, caller, input.tenant(), 1, Optional.empty());
            Path staged = directory.resolve("receipt.staging");
            JsonMapperFactory.shared().writeValue(staged.toFile(),
                    new InitialOss(initial.queryId(), initial.commitFingerprint()));
            Files.move(staged, directory.resolve("receipt.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            return;
        }
        if (input.initialOssOnly()) {
            throw new IllegalStateException("An OSS write needs its allocated genesis or continuation");
        }
        createDefinition(bootstrap, caller, false);
        var initial = submitWrite(bootstrap, caller, input.tenant(), 1, Optional.empty());
        var appended = submitWrite(bootstrap, caller, input.tenant(), 2, Optional.empty());
        // Source row is actually selected by the official SDK, not guessed
        // from fragment names or reconstructed from a test-side raw URI.
        var mediaSource = receipt(bootstrap, caller, appended, 2, 1);
        var selected = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell(
                "payload", mediaSource.partitionId(), 0, 1, acceptedFieldId(bootstrap, caller, appended.commitFingerprint(), 2),
                0, MEDIA_BYTES);
        var referenced = submitWrite(bootstrap, caller, input.tenant(), 3, Optional.of(selected));
        // Reopen both earlier immutable versions *after* the retained-input publication.
        var historical = receipt(bootstrap, caller, initial, 1, 0);
        var next = receipt(bootstrap, caller, appended, 2, 1);
        var inherited = receipt(bootstrap, caller, appended, 2, 0);
        var copied = receipt(bootstrap, caller, referenced, 3, 2);
        Path staging = directory.resolve("receipt.staging");
        JsonMapperFactory.shared().writeValue(staging.toFile(), new Generations(historical, next, inherited, copied));
        Files.move(staging, directory.resolve("receipt.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }

    private static org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity awaitReplacementAdmission(
            Path ledger, org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity previous)
            throws InterruptedException {
        var once = new java.util.concurrent.atomic.AtomicReference<
                org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity>();
        await(() -> {
            try {
                var observed = org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger);
                if (previous.ownershipDomainId().equals(observed.ownershipDomainId())
                        && !previous.incarnationId().equals(observed.incarnationId())) {
                    once.set(observed);
                    return true;
                }
                return false;
            } catch (java.io.IOException unavailable) {
                return false;
            }
        }, "replacement Worker admission identity");
        return once.get();
    }

    private static void observeRetainedSelection(CoordinatorBootstrap bootstrap, Path directory,
            Input input, QuerySession caller) throws Exception {
        if (!input.initialOssOnly()) throw new IllegalStateException("Retained selection requires OSS");
        String reader = Files.readString(directory.resolve("retained-reader"));
        if (reader.isBlank()) throw new IllegalArgumentException("Retained OSS reader identity is absent");
        var second = JsonMapperFactory.shared().readValue(directory.resolve("receipt-2.json").toFile(),
                InitialOss.class);
        var ledger = directory.getParent().resolve("admission-" + reader);
        var before = org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger);
        Files.writeString(directory.resolve("reader-ready"), reader, java.nio.file.StandardOpenOption.CREATE_NEW);
        var current = awaitReplacementAdmission(ledger, before);
        var cohort = selectedOssCohort(bootstrap, caller, second.fingerprint(), 2, current);
        var staged = Files.writeString(directory.resolve("selected-cohort.staging"), cohort);
        Files.move(staged, directory.resolve("selected-cohort.txt"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }

    private static void requireOriginalGenesisDefinition(CoordinatorBootstrap bootstrap, Path directory, Input input)
            throws Exception {
        var expected = JsonMapperFactory.shared().readValue(
                directory.resolve("genesis-resume.json").toFile(), GenesisDefinition.class);
        if (!input.initialOssOnly()
                || !expected.tenant().equals(input.tenant())) {
            throw new IllegalArgumentException("Original genesis continuation requires its actual private definition");
        }
        if (!expected.equals(originalGenesisCut(bootstrap,input).definition())) {
            throw new IllegalStateException("Original genesis continuation differs from its exact empty head");
        }
    }

    private static GenesisCut originalGenesisCut(CoordinatorBootstrap bootstrap, Input input) {
        var original = selectedHead(bootstrap, input);
        var head = original.head();
        if (head.version()!=0 || head.rows()!=0 || head.revision()!=1 || head.parent().isPresent()
                || head.blobParent().isPresent()) throw new IllegalStateException("Expected the untouched original CREATE");
        var definition = new GenesisDefinition(original.catalog(), original.revision(), input.tenant(), head.physicalId(),
                head.generation(), head.revision(), head.uri(), HexFormat.of().formatHex(head.schema().toByteArray()));
        var key=new SourceTableKey(input.tenant(),new SchemaTableName(SCHEMA,TABLE));
        var exact=new org.pangrova.connector.api.metadata.OriginalBlobCreateScope(MetaLanceInsert.declaration(key,head),
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment(CATALOG,original.catalog(),original.revision()),
                head.storageScope());
        return new GenesisCut(definition,head.uuid(),head.storageScope(),"LANCE:OSS:BLOB_EXTENT_ABI49_V1:"
                +HexFormat.of().formatHex(org.pangrova.protocol.catalog.LanceBlobExtentProfile.sourceScope(exact)));
    }

    private record Selected(String catalog, long revision, org.pangrova.metastore.client.LanceDeclarationClient.Observed head) {}

    private static Selected selectedHead(CoordinatorBootstrap bootstrap, Input input) {
        var runtime = bootstrap.metaRuntime();
        var access = new CoordinatorMetaCatalogAuthority(runtime).read(input.actor());
        var descriptor = bootstrap.getMetadataBootstrap().catalogRegistry().getCatalog(CATALOG).getDescriptor();
        var catalog = access.catalog(CATALOG).filter(snapshot -> snapshot.matches(descriptor)).orElseThrow();
        if (!input.tenant().equals(access.tenant()) || !input.actor().principal().equals(access.principal())
                || !"lance".equals(descriptor.provider())) {
            throw new SecurityException("Blob qualification actor, tenant or catalog changed");
        }
        var target = new org.pangrova.metastore.client.LanceDeclarationClient.Name(access.tenant(), access.principal(),
                access.revision(), CATALOG, catalog.incarnationId(), catalog.revision(), SCHEMA, TABLE);
        var head = runtime.sourcePublicationAuthority().lanceDeclarations().read(runtime.sourceActor(access.deadline()),
                target, access.deadline(), access.workflow());
        if (!catalog.matches(bootstrap.getMetadataBootstrap().catalogRegistry().getCatalog(CATALOG).getDescriptor())
                || !head.storageScope().equals(org.pangrova.coordinator.metadata.OrdinaryPublicationStorage
                        .declarationScope(descriptor, head.uri()))) {
            throw new SecurityException("Blob qualification storage deployment changed");
        }
        access.requireLive();
        return new Selected(catalog.incarnationId(), catalog.revision(), head);
    }

    private static void continueExtentFixture(CoordinatorBootstrap bootstrap, Path directory, Input input,
            QuerySession caller) throws Exception {
        if (!input.initialOssOnly()) {
            throw new IllegalArgumentException("Extent continuation requires the original private OSS fixture");
        }
        var continuation = JsonMapperFactory.shared().readValue(
                directory.resolve("extent-continuation.json").toFile(), ExtentContinuation.class);
        var head = acceptance(bootstrap, caller, continuation.parentVersion(), Optional.empty(),
                Optional.of(continuation.parentFingerprint()));
        if (!head.currentHead() || !head.uri().startsWith("oss://")) {
            throw new IllegalStateException("Continuation has no original exact accepted OSS head");
        }
        Optional<org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell> media =
                continuation.heldMedia()
                        ? Optional.of(new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell(
                                "payload", 0, 0, 0,
                                head.fieldId(),
                                HELD_OSS_OFFSET, HELD_OSS_BYTES))
                        : Optional.empty();
        var next = submitWrite(bootstrap, caller, input.tenant(), continuation.parentVersion() + 1, media);
        Path staged = directory.resolve("receipt.staging");
        JsonMapperFactory.shared().writeValue(staged.toFile(),
                new InitialOss(next.queryId(), next.commitFingerprint()));
        Files.move(staged, directory.resolve("receipt.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }

    private static BlobAcceptance submitWrite(CoordinatorBootstrap bootstrap, QuerySession caller,
            String tenant, int version,
            Optional<org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell> media)
            throws Exception {
        String queryId = UUID.randomUUID().toString();
        String sql = media.isPresent() ? referenceSql(version) : insertSql(version - 1);
        var statement = new AntlrSqlParser().parse(sql);
        var target = new QualifiedTableName(CATALOG, SCHEMA, TABLE);
        var admission = media.map(cell -> new OriginalInputInsertAdmission(queryId, tenant, target,
                new NativeOriginalInputLimits(1, MIB, 4 * MIB, 4), cell))
                .orElseGet(() -> new OriginalInputInsertAdmission(queryId, tenant, target, LIMITS));
        var queries = bootstrap.getQueryManager();
        var dispatcher = bootstrap.originalInputQualificationDispatcher();
        try (var observation=OriginalBlobConfirmationObservation.watch(queryId)) {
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
        var accepted=acceptance(bootstrap, caller, version, Optional.of(queryId), Optional.empty());
        ManagedBlobConfirmationFixture.persist(Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath(),
                queryId,accepted,observation.original());
        return accepted;
        }
    }

    private static Receipt receipt(CoordinatorBootstrap bootstrap, QuerySession caller, BlobAcceptance entry,
            int version, int row) throws Exception {
        var read = readRetainedBlob(bootstrap, caller, entry.commitFingerprint(), version, row);
        return new Receipt(entry.queryId(), entry.commitFingerprint(), read.owner(), read.payload().bytes(),
                read.payload().sha256(), read.payload().ranges(), read.payload().partitionId());
    }

    private record RetainedRead(String owner, ManagedBlobRetainedQualification.Read payload) {}

    private static RetainedRead readRetainedBlob(CoordinatorBootstrap bootstrap, QuerySession caller,
            String fingerprint, int version, int row) throws Exception {
        int fieldId = acceptedFieldId(bootstrap, caller, fingerprint, version);
        String id = UUID.randomUUID().toString();
        var result = new AtomicReference<RetainedRead>();
        String select = "SELECT payload FROM " + CATALOG + "." + SCHEMA + "." + TABLE;
        var submitted = bootstrap.getQueryManager().submitAdmittedRead(id, select, caller.withQueryId(id),
                (state, session) -> {
                    if (!state.hasJournalOwnership() || !state.tryTransition(QueryState.PLANNING)) {
                        throw new IllegalStateException("Retained Blob read requires its ordinary query owner");
                    }
                    result.set(readWithHold(bootstrap, session, select, fingerprint, fieldId, version, row));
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

    private static String selectedOssCohort(CoordinatorBootstrap bootstrap, QuerySession session,
            String fingerprint, int version, org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity observed) {
        var catalog = bootstrap.getMetadataBootstrap().catalogRegistry().getCatalog(CATALOG);
        var connector = SessionContextConverter.toConnectorSession(session, CATALOG, SCHEMA);
        var metadata = catalog.getMetadata(connector);
        var table = new SchemaTableName(SCHEMA, TABLE);
        var selected = metadata.bindRead(connector, metadata.getTableHandle(connector, table)
                .withTimeTravelSnapshot(Integer.toString(version)));
        var snapshot = metadata.retainedPublication(connector, selected).orElseThrow();
        if (snapshot.version() != version || !snapshot.membershipId().equals(fingerprint)
                || !snapshot.tenant().equals(session.tenantId())) {
            throw new IllegalStateException("Selected OSS evidence differs from the original accepted publication");
        }
        var identity = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                observed.ownershipDomainId(), observed.incarnationId());
        var binding = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(catalog.getDescriptor());
        return org.pangrova.protocol.catalog.LanceOssSelectedReadQualification.cohort(snapshot, binding, identity);
    }

    private static RetainedRead readWithHold(CoordinatorBootstrap bootstrap, QuerySession session, String select,
            String fingerprint, int fieldId, int version, int row) {
        var name = new QualifiedTableName(CATALOG, SCHEMA, TABLE);
        var table = new SchemaTableName(SCHEMA, TABLE);
        var catalog = bootstrap.getMetadataBootstrap().catalogRegistry().getCatalog(CATALOG);
        var connector = SessionContextConverter.toConnectorSession(session, CATALOG, SCHEMA);
        var metadata = catalog.getMetadata(connector);
        var selected = metadata.bindRead(connector, metadata.getTableHandle(connector, table)
                .withTimeTravelSnapshot(Integer.toString(version)));
        var snapshot = metadata.retainedPublication(connector, selected).orElseThrow();
        if (snapshot.version() != version || !snapshot.membershipId().equals(fingerprint)) {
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
        String snapshotVersion = Long.toString(snapshot.version());
        pins.pinRetainedSnapshot(CATALOG, SCHEMA, TABLE, snapshotVersion, owner, identity);
        ManagedBlobRetainedQualification.Read media;
        try {
            media = ManagedBlobRetainedQualification.read(
                    bootstrap.originalInputQualificationStorage(catalog.getDescriptor()), connector,
                    new SourceTableKey(session.tenantId(), table), owner, snapshot, fieldId, row, version);
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
        // Retain uncertain failures for lifecycle reconciliation. Release only after joined Worker
        // reads and the owning sink have both completed, never merely because a request ended.
        pins.unpinRetainedSnapshot(CATALOG, SCHEMA, TABLE, snapshotVersion, owner, identity);
        return new RetainedRead(owner.indexId(), media);
    }

    private static int acceptedFieldId(CoordinatorBootstrap bootstrap, QuerySession caller,
            String fingerprint, int version) {
        return acceptance(bootstrap, caller, version, Optional.empty(), Optional.of(fingerprint)).fieldId();
    }

    private static BlobAcceptance acceptance(CoordinatorBootstrap bootstrap, QuerySession caller, int version,
            Optional<String> execution, Optional<String> fingerprint) {
        var runtime = bootstrap.metaRuntime();
        var access = new CoordinatorMetaCatalogAuthority(runtime).read(caller.userIdentity());
        var registry = bootstrap.getMetadataBootstrap().catalogRegistry();
        var descriptor = registry.getCatalog(CATALOG).getDescriptor();
        var catalog = access.catalog(CATALOG).filter(snapshot -> snapshot.matches(descriptor)).orElseThrow();
        if (!caller.tenantId().equals(access.tenant()) || !caller.userIdentity().principal().equals(access.principal())
                || !"lance".equals(descriptor.provider())) {
            throw new SecurityException("Original Blob actor, tenant or deployment changed");
        }
        var target = new org.pangrova.metastore.client.LanceDeclarationClient.Name(access.tenant(), access.principal(),
                access.revision(), CATALOG, catalog.incarnationId(), catalog.revision(), SCHEMA, TABLE);
        var receipt = runtime.sourcePublicationAuthority().lanceDeclarations().acceptedBlob(
                runtime.sourceActor(access.deadline()), target, version, execution, fingerprint,
                access.deadline(), access.workflow());
        if (!catalog.matches(registry.getCatalog(CATALOG).getDescriptor()) || receipt.rows() != version
                || receipt.version() != version || receipt.fieldId() < 0
                || !receipt.storageScope().equals(org.pangrova.coordinator.metadata.OrdinaryPublicationStorage
                        .declarationScope(descriptor, receipt.uri()))) {
            throw new IllegalStateException("Retained Blob fixture lacks the exact accepted SDK field");
        }
        access.requireLive();
        return receipt;
    }

    private static void createDefinition(CoordinatorBootstrap bootstrap, QuerySession caller,
            boolean initialOssOnly) throws Exception {
        String queryId = UUID.randomUUID().toString();
        var registry = bootstrap.getMetadataBootstrap().catalogRegistry();
        var result = bootstrap.getQueryManager().submitAdmittedWrite(queryId, "CREATE MANAGED BLOB TEST FIXTURE",
                caller.withQueryId(queryId), (state, session) -> {
                    if (!state.hasJournalOwnership() || !state.tryTransition(QueryState.PLANNING)) {
                        throw new IllegalStateException("Fixture definition requires the ordinary query owner");
                    }
                    var catalog = registry.getCatalog(CATALOG);
                    if (initialOssOnly) {
                        state.bindOriginalInputDefinition(
                                new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(
                                session.queryId(), session.tenantId(), new QualifiedTableName(CATALOG, SCHEMA, TABLE)));
                    }
                    var connector = SessionContextConverter.toConnectorSession(session, CATALOG, SCHEMA);
                    var metadata = catalog.getMetadata(connector);
                    var row = new RowType(List.of(new RowField("data", VarbinaryType.INSTANCE),
                            new RowField("uri", VarcharType.UNBOUNDED)));
                    var definition = new ConnectorTableMetadata(new SchemaTableName(SCHEMA, TABLE),
                            List.of("id", "payload"), List.of(
                                    new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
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

    private static String referenceSql(int id) {
        return "INSERT INTO " + CATALOG + "." + SCHEMA + "." + TABLE + " SELECT CAST(" + id
                + " AS BIGINT), ROW(data => CAST(NULL AS VARBINARY), uri => CAST(NULL AS VARCHAR))";
    }

    /** Real binary SQL literal above the released SDK's 64 KiB inline cutoff, under parser limits. */
    static String insertSql(int row) {
        byte[] media = mediaBytes(row);
        return "INSERT INTO " + CATALOG + "." + SCHEMA + "." + TABLE
                + " SELECT CAST(" + (row + 1) + " AS BIGINT), ROW(data => X'" + HexFormat.of().formatHex(media)
                + "', uri => CAST(NULL AS VARCHAR))";
    }

    /** Ordinary synthetic media with nonuniform bytes, so every requested offset is observable. */
    public static byte[] mediaBytes() {
        return mediaBytes(0);
    }

    public static byte[] mediaBytes(int row) {
        byte[] media = new byte[MEDIA_BYTES];
        new java.util.Random(5963L + row).nextBytes(media);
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
