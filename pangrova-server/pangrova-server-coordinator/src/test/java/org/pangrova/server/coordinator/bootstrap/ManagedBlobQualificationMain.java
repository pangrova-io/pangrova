package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.coordinator.metadata.ManagedBlobRetainedQualification;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.dispatch.OriginalInputInsertAdmission;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.query.api.commit.WriteCommitReceipt;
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

    public record Input(UserIdentity actor, String tenant, boolean initialOssOnly, boolean ossAppend,
            OssHeldReadFixture ossHeldRead, boolean stagePublicOss) {
        public Input(UserIdentity actor, String tenant, boolean initialOssOnly, boolean ossAppend,
                OssHeldReadFixture ossHeldRead) {
            this(actor, tenant, initialOssOnly, ossAppend, ossHeldRead, false);
        }

        public Input(UserIdentity actor, String tenant) { this(actor, tenant, false, false, null); }
        public Input(UserIdentity actor, String tenant, boolean initialOssOnly) {
            this(actor, tenant, initialOssOnly, false, null);
        }
        public Input(UserIdentity actor, String tenant, boolean initialOssOnly, boolean ossAppend) {
            this(actor, tenant, initialOssOnly, ossAppend, null);
        }
        public Input {
            if (actor == null || tenant == null || tenant.isBlank() || (ossAppend && !initialOssOnly)
                    || (ossHeldRead != null && !ossAppend) || (stagePublicOss && ossHeldRead == null)) {
                throw new IllegalArgumentException("Managed Blob fixture requires its authenticated tenant");
            }
        }
    }

    public record Receipt(String executionId, String fingerprint, String readOwner, long readBytes, String readSha256,
            List<ManagedBlobRetainedQualification.RangeRead> ranges, long partitionId) {}

    public record Generations(Receipt initial, Receipt appended, Receipt inherited, Receipt referenced) {}

    public record InitialOss(String executionId, String fingerprint) {}

    public record OssGenerations(InitialOss initial, InitialOss appended) {}

    public record OssHeldReadFixture(String workerId,
            org.pangrova.protocol.catalog.LanceOssBlobReadQualification qualification, int custodyPort,
            String workerCertificateSha256, String workerCertificate, String custodyCertificate,
            String custodyPrivateKey, String rootCa) {
        public OssHeldReadFixture {
            if (workerId == null || workerId.isBlank() || qualification == null || custodyPort <= 0
                    || custodyPort > 65535 || workerCertificate == null || custodyCertificate == null
                    || custodyPrivateKey == null || rootCa == null) {
                throw new IllegalArgumentException("Held-media fixture requires its fixed enrolled Worker");
            }
            org.pangrova.common.crypto.Sha256Digests.requireSha256(workerCertificateSha256, "actual fixture certificate");
        }
    }

    /** Explicit test-only restart of the same OSS owner at its exact accepted head. */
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
            qualify(bootstrap, config, Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath());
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

    private static void qualify(CoordinatorBootstrap bootstrap, CoordinatorBootstrapConfig config, Path directory)
            throws Exception {
        Path request = directory.resolve("input.json");
        await(() -> Files.isRegularFile(request), "catalog and versioned object store");
        var input = JsonMapperFactory.shared().readValue(request.toFile(), Input.class);
        boolean readOnly = Files.isRegularFile(directory.resolve("historical-public-read-only"));
        try (var custody = readOnly || input.ossHeldRead() == null
                ? null : startHeldCustody(bootstrap, config, input.ossHeldRead())) {
            qualify(bootstrap, directory, input);
        }
    }

    private static void qualify(CoordinatorBootstrap bootstrap, Path directory, Input input) throws Exception {
        var caller = new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", CATALOG, "schema", SCHEMA),
                input.actor(), input.tenant(), Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        if (Files.isRegularFile(directory.resolve("historical-public-read-only"))) {
            observeCurrentHistoricalPublicSelection(bootstrap, directory, input, caller);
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
            if (!input.initialOssOnly() || input.ossAppend() || input.ossHeldRead() != null) {
                throw new IllegalArgumentException("Original genesis setup must be metadata-only");
            }
            createDefinition(bootstrap, caller, true);
            Path ready = Files.writeString(directory.resolve("definition-ready.staging"), "original definition allocated");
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
        // Trusted fixture setup only. The private definition uses the actual connector/Native port,
        // the ordinary table-registration path and durable tenant metadata, not SQL bypass flags.
        createDefinition(bootstrap, caller, input.initialOssOnly());
        var initial = submitWrite(bootstrap, caller, input.tenant(), 1, Optional.empty());
        if (input.initialOssOnly()) {
            // Same-source original APPEND uses a new admitted Query and actual
            // V334 accepted parent; no retained-media or public read capability is enabled.
            var first = new InitialOss(initial.queryId(), initial.commitFingerprint());
            Path staging = directory.resolve("receipt.staging");
            if (input.ossAppend()) {
                var appended = submitWrite(bootstrap, caller, input.tenant(), 2, Optional.empty());
                var second = new InitialOss(appended.queryId(), appended.commitFingerprint());
                if (input.ossHeldRead() != null) {
                    var fixed = input.ossHeldRead();
                    var worker = bootstrap.getWorkerManager().getActiveWorkers().stream()
                            .filter(actual -> actual.workerId().equals(fixed.workerId())).findFirst().orElseThrow();
                    bootstrap.installOriginalOssBlobReadRelease(
                            new org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.OriginalOssBlobReader(
                                    worker, fixed.qualification()));
                    // Expected logical row 0: actual qualified SDK manifest and descriptor confirm physical identity.
                    var cell = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell(
                            "payload", 0, 0, 0, acceptedFieldId(bootstrap, second.fingerprint(), 2),
                            HELD_OSS_OFFSET, HELD_OSS_BYTES);
                    var referenced = submitWrite(bootstrap, caller, input.tenant(), 3, Optional.of(cell));
                    JsonMapperFactory.shared().writeValue(staging.toFile(), new OssHeldGenerations(first, second,
                            new InitialOss(referenced.queryId(), referenced.commitFingerprint())));
                } else {
                    JsonMapperFactory.shared().writeValue(staging.toFile(), new OssGenerations(first, second));
                }
            } else {
                JsonMapperFactory.shared().writeValue(staging.toFile(), first);
            }
            Path ledger = input.stagePublicOss()
                    ? directory.getParent().resolve("admission-" + input.ossHeldRead().workerId()) : null;
            var before = ledger == null ? null
                    : org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger);
            Files.move(staging, directory.resolve("receipt.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            if (ledger != null) {
                var accepted = JsonMapperFactory.shared().readValue(directory.resolve("receipt.json").toFile(),
                        OssHeldGenerations.class).appended();
                var observed = awaitReplacementAdmission(ledger, before);
                var selectedCohort = selectedOssCohort(bootstrap, caller, accepted.fingerprint(), 2, observed);
                var prepared = Files.writeString(directory.resolve("selected-cohort.staging"), selectedCohort);
                Files.move(prepared, directory.resolve("selected-cohort.txt"),
                        java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            }
            return;
        }
        var appended = submitWrite(bootstrap, caller, input.tenant(), 2, Optional.empty());
        // Source row is actually selected by the official SDK, not guessed
        // from fragment names or reconstructed from a test-side raw URI.
        var mediaSource = receipt(bootstrap, caller, appended, 2, 1);
        var selected = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell(
                "payload", mediaSource.partitionId(), 0, 1, acceptedFieldId(bootstrap, appended.commitFingerprint(), 2),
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

    /** Original local custody route starts only after the actual enrolled Worker is registered. */
    private static LocalHeldCustody startHeldCustody(CoordinatorBootstrap bootstrap, CoordinatorBootstrapConfig config,
            OssHeldReadFixture fixture) throws Exception {
        var actual = bootstrap.getWorkerManager().getActiveWorkers().stream()
                .filter(worker -> worker.workerId().equals(fixture.workerId())).findFirst().orElseThrow();
        fixture.qualification().requireInventory(actual.capabilityInventory());
        var identity = actual.workerExecutionIdentity();
        var peer = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(actual.workerId(),
                identity.admissionDomainId(), identity.incarnationId());
        var registry = new org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry(
                bootstrap.metadataDataSource());
        var custody = org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource.FileCustody.registered(
                Map.of(fixture.workerCertificateSha256(), peer), registry,
                Duration.ofMillis(config.workerSuspectThresholdMs()), bootstrap.ordinaryFileExchange());
        java.security.cert.X509Certificate certificate;
        try (var input = Files.newInputStream(Path.of(fixture.workerCertificate()))) {
            certificate = (java.security.cert.X509Certificate) java.security.cert.CertificateFactory
                    .getInstance("X.509").generateCertificate(input);
        }
        if (!identity.equals(custody.verifiedPeers().apply(certificate).orElseThrow())) {
            throw new IllegalStateException("Original fixture certificate did not resolve the actual current Worker");
        }
        var tls = org.pangrova.transport.http.tls.PemMutualTls.context(Path.of(fixture.custodyCertificate()),
                Path.of(fixture.custodyPrivateKey()), Path.of(fixture.rootCa()));
        var server = com.sun.net.httpserver.HttpsServer.create(
                new java.net.InetSocketAddress("127.0.0.1", fixture.custodyPort()), 8);
        server.setHttpsConfigurator(new com.sun.net.httpserver.HttpsConfigurator(tls) {
            @Override public void configure(com.sun.net.httpserver.HttpsParameters parameters) {
                var settings = tls.getDefaultSSLParameters();
                settings.setNeedClientAuth(true);
                parameters.setSSLParameters(settings);
            }
        });
        var authorization = ("Bearer " + config.internalAuthSecret()).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        server.createContext("/v1/task/file-custody", message -> {
            try (message) {
                String supplied = message.getRequestHeaders().getFirst("Authorization");
                if (!"POST".equals(message.getRequestMethod()) || supplied == null
                        || !java.security.MessageDigest.isEqual(authorization,
                                supplied.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
                    message.sendResponseHeaders(403, -1);
                    return;
                }
                var leaf = (java.security.cert.X509Certificate) ((com.sun.net.httpserver.HttpsExchange) message)
                        .getSSLSession().getPeerCertificates()[0];
                var observed = custody.receive(leaf, message.getRequestBody()).toByteArray();
                message.getResponseHeaders().set("Content-Type", "application/x-protobuf");
                message.sendResponseHeaders(200, observed.length);
                message.getResponseBody().write(observed);
            }
        });
        server.start();
        return new LocalHeldCustody(server);
    }

    private record LocalHeldCustody(com.sun.net.httpserver.HttpsServer server) implements AutoCloseable {
        @Override public void close() { server.stop(0); }
    }

    private static void observeCurrentHistoricalPublicSelection(CoordinatorBootstrap bootstrap, Path directory,
            Input input, QuerySession caller) throws Exception {
        if (!input.stagePublicOss() || !input.initialOssOnly() || !input.ossAppend()) {
            throw new IllegalArgumentException("Current historical observation requires its real prior OSS fixture");
        }
        String reader = Files.readString(directory.resolve("historical-public-read-only"));
        if (reader.isBlank()) throw new IllegalArgumentException("Historical OSS reader identity is absent");
        var generations = JsonMapperFactory.shared().readValue(directory.resolve("receipt.json").toFile(),
                OssHeldGenerations.class);
        var ledger = directory.getParent().resolve("admission-" + reader);
        var before = org.pangrova.common.lifecycle.ProcessIncarnationStore.readPublishedIdentity(ledger);
        var current = awaitReplacementAdmission(ledger, before);
        var cohort = selectedOssCohort(bootstrap, caller, generations.appended().fingerprint(), 2, current);
        var staged = Files.writeString(directory.resolve("selected-cohort.staging"), cohort);
        Files.move(staged, directory.resolve("selected-cohort.txt"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }

    private static void requireOriginalGenesisDefinition(CoordinatorBootstrap bootstrap, Path directory, Input input)
            throws Exception {
        var expected = JsonMapperFactory.shared().readValue(
                directory.resolve("genesis-resume.json").toFile(), GenesisDefinition.class);
        if (!input.initialOssOnly() || input.ossAppend() || input.ossHeldRead() != null
                || !expected.tenant().equals(input.tenant())) {
            throw new IllegalArgumentException("Original genesis continuation requires its actual private definition");
        }
        try (var db = bootstrap.metadataDataSource().getConnection(); var query = db.prepareStatement("""
                SELECT h.catalog_incarnation,d.revision,h.tenant_id,h.table_id,h.generation,h.revision,
                       h.dataset_uri,encode(h.schema_sha256,'hex'),h.visible_version,h.row_count,
                       (SELECT count(*) FROM managed_source_publications p
                        WHERE p.catalog_name=h.catalog_name AND p.catalog_incarnation=h.catalog_incarnation
                          AND p.tenant_id=h.tenant_id AND p.table_id=h.table_id AND p.generation=h.generation)
                  FROM managed_source_heads h JOIN catalog_definitions d
                    ON d.name=h.catalog_name AND d.incarnation_id=h.catalog_incarnation AND d.state='ACTIVE'
                 WHERE h.catalog_name=? AND h.schema_name=? AND h.table_name=? AND h.tenant_id=?
                """)) {
            query.setString(1, CATALOG);
            query.setString(2, SCHEMA);
            query.setString(3, TABLE);
            query.setString(4, input.tenant());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original genesis definition disappeared");
                var actual = new GenesisDefinition(row.getString(1), row.getLong(2), row.getString(3), row.getString(4),
                        row.getLong(5), row.getLong(6), row.getString(7), row.getString(8));
                if (!actual.equals(expected) || row.getLong(9) != 0 || row.getLong(10) != 0
                        || row.getLong(11) != 0 || row.next()) {
                    throw new IllegalStateException("Original genesis continuation differs from its exact empty head");
                }
            }
        }
    }

    private static void continueExtentFixture(CoordinatorBootstrap bootstrap, Path directory, Input input,
            QuerySession caller) throws Exception {
        if (!input.initialOssOnly() || input.ossAppend() || input.ossHeldRead() != null || input.stagePublicOss()) {
            throw new IllegalArgumentException("Extent continuation requires the original private OSS fixture");
        }
        var continuation = JsonMapperFactory.shared().readValue(
                directory.resolve("extent-continuation.json").toFile(), ExtentContinuation.class);
        try (var db = bootstrap.metadataDataSource().getConnection(); var query = db.prepareStatement("""
                SELECT p.published_version,p.row_count,p.dataset_uri
                  FROM managed_source_publications p JOIN managed_source_heads h
                    ON h.catalog_name=p.catalog_name AND h.catalog_incarnation=p.catalog_incarnation
                   AND h.tenant_id=p.tenant_id AND h.schema_name=p.schema_name AND h.table_name=p.table_name
                   AND h.table_id=p.table_id AND h.generation=p.generation AND h.dataset_uri=p.dataset_uri
                   AND h.schema_sha256=p.schema_sha256 AND h.visible_version=p.published_version
                   AND h.row_count=p.row_count
                 WHERE p.fingerprint=? AND p.state='ACCEPTED' AND p.tenant_id=? AND p.catalog_name=?
                   AND p.schema_name=? AND p.table_name=?
                """)) {
            query.setString(1, continuation.parentFingerprint());
            query.setString(2, input.tenant());
            query.setString(3, CATALOG);
            query.setString(4, SCHEMA);
            query.setString(5, TABLE);
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getInt(1) != continuation.parentVersion()
                        || row.getInt(2) != continuation.parentVersion() || !row.getString(3).startsWith("oss://")
                        || row.next()) {
                    throw new IllegalStateException("Continuation has no original exact accepted OSS head");
                }
            }
        }
        Optional<org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell> media =
                continuation.heldMedia()
                        ? Optional.of(new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.RetainedMediaCell(
                                "payload", 0, 0, 0,
                                acceptedFieldId(bootstrap, continuation.parentFingerprint(), continuation.parentVersion()),
                                HELD_OSS_OFFSET, HELD_OSS_BYTES))
                        : Optional.empty();
        var next = submitWrite(bootstrap, caller, input.tenant(), continuation.parentVersion() + 1, media);
        Path staged = directory.resolve("receipt.staging");
        JsonMapperFactory.shared().writeValue(staged.toFile(),
                new InitialOss(next.queryId(), next.commitFingerprint()));
        Files.move(staged, directory.resolve("receipt.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }

    private static WriteCommitReceipt submitWrite(CoordinatorBootstrap bootstrap, QuerySession caller,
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
        var entry = journal.getReceipt(queryId).orElseThrow();
        if (entry.state() != WriteCommitState.COMMITTED || entry.publication() == null
                || entry.publication().publishedVersion() != version) {
            throw new IllegalStateException("Original Blob write has no actual committed publication");
        }
        return entry;
    }

    private static Receipt receipt(CoordinatorBootstrap bootstrap, QuerySession caller, WriteCommitReceipt entry,
            int version, int row) throws Exception {
        var read = readRetainedBlob(bootstrap, caller, entry.commitFingerprint(), version, row);
        return new Receipt(entry.queryId(), entry.commitFingerprint(), read.owner(), read.payload().bytes(),
                read.payload().sha256(), read.payload().ranges(), read.payload().partitionId());
    }

    private record RetainedRead(String owner, ManagedBlobRetainedQualification.Read payload) {}

    private static RetainedRead readRetainedBlob(CoordinatorBootstrap bootstrap, QuerySession caller,
            String fingerprint, int version, int row) throws Exception {
        int fieldId = acceptedFieldId(bootstrap, fingerprint, version);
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

    private static int acceptedFieldId(CoordinatorBootstrap bootstrap, String fingerprint, int version)
            throws Exception {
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
                        || inventory.getVersion() != version || inventory.getRows() != version
                        || row.next()) {
                    throw new IllegalStateException("Retained Blob fixture lacks the exact accepted SDK field");
                }
                return inventory.getBlobFieldIds(0);
            }
        }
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
