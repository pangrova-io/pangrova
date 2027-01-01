package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.coordinator.metadata.ManagedBlobRetainedQualification;
import org.pangrova.metastore.client.LanceDeclarationClient.BlobAcceptance;
import org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits;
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

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
            List<ManagedBlobRetainedQualification.RangeRead> ranges, long partitionId, long acquiredRevision,long retiredRevision,long terminalMillis) {}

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
            createDefinition(bootstrap, caller);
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
        createDefinition(bootstrap, caller);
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
                                "payload", readRetainedBlob(bootstrap,caller,head.commitFingerprint(),
                                        continuation.parentVersion(),0).payload().partitionId(), 0, 0,
                                head.fieldId(),
                                HELD_OSS_OFFSET, HELD_OSS_BYTES))
                        : Optional.empty();
        var next = submitWrite(bootstrap, caller, input.tenant(), continuation.parentVersion() + 1, media);
        Path staged = directory.resolve("receipt.staging");
        JsonMapperFactory.shared().writeValue(staged.toFile(),
                new InitialOss(next.queryId(), next.commitFingerprint()));
        Files.move(staged, directory.resolve("receipt.json"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        if (continuation.parentVersion() == 2 && Files.isRegularFile(directory.resolve("observe-v3-readers"))) {
            observePublicV3(bootstrap,directory,input,next);
        }
    }

    public record PublicReadCut(UUID source,String fingerprint) {}
    public record PublicReadRelease(String query,long acquired,long retired,long terminal) {}
    public record PublicReadReleases(UUID source,String fingerprint,List<PublicReadRelease> originals) {}

    private static void observePublicV3(CoordinatorBootstrap bootstrap,Path directory,Input input,BlobAcceptance committed)
            throws Exception {
        Path start=directory.resolve("public-read-cut.json");
        await(()->Files.isRegularFile(start),"actual OSS public-read cohort");
        var requested=JsonMapperFactory.shared().readValue(start.toFile(),PublicReadCut.class);
        var head=selectedHead(bootstrap,input).head();
        if(head.version()!=3 || committed.version()!=3 || !requested.fingerprint().equals(committed.commitFingerprint())
                || !requested.source().equals(head.uuid()) || !head.uri().startsWith("oss://"))
            throw new IllegalStateException("OSS window cohort changed");
        try(var watch=OriginalSqlBlobQualificationObservation.watch(head.uuid(),committed.commitFingerprint(),
                input.tenant(),input.actor().principal())) {
            Files.writeString(directory.resolve("public-read-cut-ready"),"ready",java.nio.file.StandardOpenOption.CREATE_NEW);
            await(()->Files.isRegularFile(directory.resolve("public-read-cut-end")),"public clients to finish");
            var keys=watch.seal();
            var releases=new java.util.LinkedHashMap<String,PublicReadRelease>();
            await(()->{
                for(var key:keys) {
                    String query=key.pin().request().owner().anchor().executionId();
                    if(releases.containsKey(query))continue;
                    bootstrap.runningQuery().originalSqlBlob().release(key).ifPresent(p->
                        releases.put(query,new PublicReadRelease(query,p.acquiredRevision(),p.retiredAnchorRevision(),p.terminalTimestampMillis())));
                }
                return releases.size()==keys.size();
            },"all original public OSS SQL owners to reach retirement");
            var tmp=directory.resolve("public-read-result.staging");
            JsonMapperFactory.shared().writeValue(tmp.toFile(),new PublicReadReleases(head.uuid(),committed.commitFingerprint(),
                    List.copyOf(releases.values())));
            Files.move(tmp,directory.resolve("public-read-result.json"),java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        }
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
        var observed=new AtomicReference<org.pangrova.metastore.client.LanceDeclarationClient.ReleasedInput>();
        await(()->bootstrap.runningQuery().originalSqlBlob().release(read.held()).map(proof->{
            observed.set(proof);return true;
        }).orElse(false),"original SQL pin retirement");
        var release=observed.get();
        return new Receipt(entry.queryId(), entry.commitFingerprint(), read.owner(), read.payload().bytes(),
                read.payload().sha256(), read.payload().ranges(), read.payload().partitionId(),
                release.acquiredRevision(),release.retiredAnchorRevision(),release.terminalTimestampMillis());
    }

    private record RetainedRead(String owner, ManagedBlobRetainedQualification.Read payload,MetaOriginalSqlBlobRead.Held held) {}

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
                    result.set(readWithHold(bootstrap, state, session, fingerprint, fieldId, version, row));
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
        String id = UUID.randomUUID().toString();
        var cohort = new AtomicReference<String>();
        var name = new QualifiedTableName(CATALOG, SCHEMA, TABLE);
        String sql = "SELECT payload FROM " + name;
        var run = bootstrap.getQueryManager().submitAdmittedRead(id,sql,session.withQueryId(id),(state,admitted) -> {
            if (!state.hasJournalOwnership() || !state.tryTransition(QueryState.PLANNING))
                throw new IllegalStateException("Missing original selection owner");
            state.bindOriginalInputDefinition(new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(
                    id,admitted.tenantId(),name));
            var catalog = bootstrap.getMetadataBootstrap().catalogRegistry().getCatalog(CATALOG);
            var connector = SessionContextConverter.toConnectorSession(admitted, CATALOG, SCHEMA);
            var context = new org.pangrova.query.dispatch.StatementExecutionContext(state,id,admitted);
            var logical = new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow("payload",0,0,0);
            // This prepares evidence for an OSS Worker role that has NOT yet been enrolled. Acquire
            // the real original SQL pin; never issue Worker I/O or borrow an existing writer grant.
            var selected = bootstrap.runningQuery().originalSqlBlob().select(name,version,logical,context,connector,
                    bootstrap.originalInputQualificationDispatcher()).orElseThrow();
            var snapshot = selected.snapshot();
            if(snapshot.version()!=version || !snapshot.membershipId().equals(fingerprint)
                    || !snapshot.tenant().equals(admitted.tenantId())) throw new SecurityException("OSS source changed");
            var identity = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                    observed.ownershipDomainId(), observed.incarnationId());
            var binding = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(catalog.getDescriptor());
            selected.current().run();
            cohort.set(org.pangrova.protocol.catalog.LanceOssSelectedReadQualification.cohort(snapshot,binding,identity));
            selected.current().run();state.markNoResult();state.toFinisher().run();
            return CompletableFuture.completedFuture(QueryDispatchOutcome.none());
        }).toCompletableFuture().orTimeout(TIMEOUT.toSeconds(),TimeUnit.SECONDS).join();
        if(!id.equals(run.queryId()) || run.state()!=QueryState.FINISHED || run.resultDisposition()!=ResultDisposition.NONE)
            throw new IllegalStateException("Original OSS cohort selection did not finish");
        return java.util.Objects.requireNonNull(cohort.get(),"Original OSS selection was not observed");
    }

    private static RetainedRead readWithHold(CoordinatorBootstrap bootstrap,org.pangrova.query.lifecycle.QueryStateMachine state,
            QuerySession session,String fingerprint,int fieldId,int version,int row) {
        var name=new QualifiedTableName(CATALOG,SCHEMA,TABLE);
        state.bindOriginalInputDefinition(new org.pangrova.connector.api.metadata.OriginalInputDefinitionScope(session.queryId(),session.tenantId(),name));
        var context=new org.pangrova.query.dispatch.StatementExecutionContext(state,session.queryId(),session);
        var connector=SessionContextConverter.toConnectorSession(session,CATALOG,SCHEMA);
        var window=new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow("payload",row,0,0);
        var held=bootstrap.runningQuery().originalSqlBlob().open(name,version,window,context,connector,bootstrap.originalInputQualificationDispatcher())
                .orElseThrow(()->new IllegalStateException("Missing original SQL Blob reader"));
        if(held.field()!=fieldId || held.snapshot().version()!=version || !held.snapshot().membershipId().equals(fingerprint))
            throw new IllegalStateException("Retained fixture differs from actual original publication");
        try {
            var payload=ManagedBlobRetainedQualification.readOriginal(held.reader(),connector,fieldId,row,version);
            held.current().run();
            // The real query finisher/terminal-retirement CAS owns release, never a test unpin or the end of a request.
            return new RetainedRead(session.queryId(),payload,held);
        } catch(java.io.IOException error){throw new java.io.UncheckedIOException(error);}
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

    private static void createDefinition(CoordinatorBootstrap bootstrap, QuerySession caller) throws Exception {
        // Use the ordinary parser, MetaCreateTableTask and signed Native schema observation. The
        // declaration starts empty; no test-side connector registration, synthetic output or old DB.
        String queryId = UUID.randomUUID().toString();
        String sql = "CREATE TABLE " + CATALOG + "." + SCHEMA + "." + TABLE
                + " (id BIGINT, payload STRUCT(data VARBINARY, uri VARCHAR))"
                + " WITH ('lance.blob.managed'='true', 'lance.blob.column.payload'='true')";
        var queries = bootstrap.getQueryManager();
        var submitted = queries.submitQuery(queryId, sql, caller.withQueryId(queryId));
        if (!submitted.queryId().equals(queryId)) throw new IllegalStateException("Definition query identity changed");
        await(() -> queries.getQueryStateWithJournalFallback(queryId)
                .filter(s -> s == QueryState.FINISHED || s == QueryState.FAILED || s == QueryState.CANCELLED)
                .isPresent(), "original CREATE TABLE and Native declaration");
        if (queries.getQueryStateWithJournalFallback(queryId).orElseThrow() != QueryState.FINISHED)
            throw new IllegalStateException("Original managed Blob CREATE did not finish: " + queryId);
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
