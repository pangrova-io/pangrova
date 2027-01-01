package org.pangrova.coordinator.query.statement;

import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;
import org.pangrova.protocol.catalog.LanceOriginalSourceInventory;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceFinalizationCatalogExchange;
import org.pangrova.protocol.catalog.LanceFinalizationPlanContext;
import org.pangrova.protocol.catalog.LanceFinalizationObjectExchange;
import org.pangrova.protocol.catalog.enums.LanceCompactionStageOperation;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceIndexedFinalObjects;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationIssued;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceCompactionFinalAssignment;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalReply;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionError;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationSequenceTest {
    private static final String ROOT = "s3://bucket/warehouse/source.lance";
    private static final String SCHEMA = "b".repeat(64);
    private static final String SCOPE = "c".repeat(64);
    private static final String BASE = "a".repeat(64);
    private static final String INTENT = "d".repeat(64);
    private static final String REQUEST = "e".repeat(64);
    private static final long MIB = 1024 * 1024;
    private static final UUID RUN = new UUID(0, 21);

    @Test
    void recordedBTreeCannotEnterTheOrdinaryFinalizationReservationPath() {
        var fixture = new Fixture(false, false);
        var original = fixture.producer;
        var plan = original.admission().plan();
        var contributor = new LanceCompactionAuthority.StageSource.BTreeContributor(
                UUID.randomUUID(), 17, "a".repeat(64));
        var typed = new LanceOrdinaryRewriteGroup("a".repeat(64), plan.fingerprint(), 0, "b".repeat(64),
                "c".repeat(64), 1, 4096, 1, original.profile(), contributor);
        var scope = new CompactionPlan.Scope(original.request().tableSha256(), "d".repeat(64),
                java.util.OptionalInt.empty());
        var group = new CompactionPlan.Group(0, scope, typed.inventorySha256(), typed.inputReference(),
                1, 4096, original.profile().nativeBytes());
        var page = new CompactionPlanPage(CompactionPlanPage.Cursor.start(plan), List.of(group), Optional.empty());
        var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
        var result = exactRead("results/first", 1024, "e".repeat(64));
        var receipt = new CompactionStage.Receipt(attempt.identity(), "e".repeat(64),
                MaintenanceStageObjectAuthority.resultReference(result), 2, 4096);
        var authority = port(LanceCompactionAuthority.class, (ignored, method, args) -> {
            throw new AssertionError("Unqualified finalization must not reopen or reserve objects: " + method);
        });
        var settlement = new CompactionMaintenance.Settlement(page, List.of(receipt));
        assertThatThrownBy(() -> LanceQualifiedFinalization.originalCounts(
                authority, original.admission(), accept -> accept.accept(settlement), Optional.empty(), () -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("independently qualified finalizer");
        var changed = new LanceCompactionAuthority.StageSource.BTreeContributor(
                contributor.segment(), 18, contributor.membershipSha256());
        assertThatThrownBy(() -> LanceQualifiedFinalization.originalCounts(
                authority, original.admission(), accept -> accept.accept(settlement), Optional.of(changed), () -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("independently qualified finalizer");
        var qualified = port(LanceCompactionAuthority.class, (ignored, method, args) -> {
            assertThat(method.getName()).isEqualTo("reopenSettledStageObjects");
            assertThat(args[2]).isEqualTo(receipt);
            return new MaintenanceStageObjectAuthority.Settled(receipt, result,
                    List.of(exactRead("data/first.lance", 3072, "c".repeat(64))));
        });
        assertThat(LanceQualifiedFinalization.originalCounts(qualified, original.admission(),
                accept -> accept.accept(settlement), Optional.of(contributor), () -> {})).containsExactly(1, 1);
        assertThatThrownBy(() -> LanceQualifiedFinalization.originalCounts(qualified, original.admission(),
                accept -> {
                    accept.accept(settlement);
                    accept.accept(settlement);
                }, Optional.of(contributor), () -> {})).hasMessageContaining("independently qualified finalizer");
    }

    @Test
    void originalFinalMetadataObjectsAllowOnlyTheProducerToReserveTheExactPair() throws Exception {
        var fixture = new Fixture(false, false);
        var dispatch = fixture.producer;
        var operations = new ArrayList<String>();
        var objects = port(MaintenanceStageObjectAuthority.Session.class, (ignored, method, args) -> {
            operations.add(method.getName());
            return switch (method.getName()) {
                case "requireActive" -> null;
                case "reserveAll" -> List.of();
                default -> throw new AssertionError(method);
            };
        });
        var publication = new LanceCompactionAuthority.FinalPublication(
                dispatch.reservation(), Instant.ofEpochSecond(123), objects, List::of);
        var original = publication.identity();
        var m = new MaintenanceStageObjectAuthority.Output(original.manifestUri(), 10, BASE);
        var t = new MaintenanceStageObjectAuthority.Output(original.transactionUri(), 11, REQUEST);
        var observer = LanceCompactionFinalCommand.from(LanceFinalizationRole.OBSERVER, invocation(LanceFinalizationRole.OBSERVER));
        var producer = LanceCompactionFinalCommand.from(LanceFinalizationRole.PRODUCER, invocation(LanceFinalizationRole.PRODUCER));
        var wire = CompactionStageFrames.value(List.of(m, t));
        assertThatThrownBy(() -> LanceFinalizationOriginalObjects.execute(publication, LanceFinalizationRole.OBSERVER,
                new LanceFinalizationObjectExchange.Call(observer, LanceCompactionStageOperation.RESERVE, wire)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(operations).isEmpty();
        assertThatThrownBy(() -> LanceFinalizationOriginalObjects.execute(publication, LanceFinalizationRole.PRODUCER,
                new LanceFinalizationObjectExchange.Call(producer, LanceCompactionStageOperation.RESERVE,
                        CompactionStageFrames.value(List.of(m, m)))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(operations).containsExactly("requireActive");
        LanceFinalizationOriginalObjects.execute(publication, LanceFinalizationRole.PRODUCER,
                new LanceFinalizationObjectExchange.Call(producer, LanceCompactionStageOperation.RESERVE, wire));
        assertThat(operations).containsExactly("requireActive", "requireActive", "reserveAll");
    }

    @Test
    void indexedOriginalSlotsRequireTheAssignedProducerAndTypedReservation() throws Exception {
        var fixture = new Fixture(false, false);
        var source = indexedSource(fixture);
        var reserved = new ArrayList<LanceCompactionIndexCandidate.CompleteInventory>();
        var objects = port(LanceIndexedFinalObjects.class, (ignored, method, args) -> {
            return switch (method.getName()) {
                case "requireActive" -> null;
                case "reserveIndexedAll" -> {
                    reserved.add((LanceCompactionIndexCandidate.CompleteInventory) args[0]);
                    yield List.of();
                }
                default -> throw new AssertionError(method);
            };
        });
        var publication = new LanceCompactionAuthority.FinalPublication(
                fixture.producer.reservation(), Instant.ofEpochSecond(123), objects, List::of);
        var identity = publication.identity();
        var successor = UUID.randomUUID();
        var metadata = new LanceCompactionFinalJoin.Metadata(identity.manifestUri(), 10, BASE);
        var transaction = new LanceCompactionFinalJoin.Metadata(identity.transactionUri(), 10, REQUEST);
        var index = new LanceCompactionFinalJoin.RemappedIndex(successor, 17, List.of(
                new MaintenanceStageObjectAuthority.Output(ROOT + "/_indices/" + successor + "/pages.lance", 10, BASE)));
        var reserve = new LanceFinalizationObjectExchange.IndexedReserve(metadata, transaction, index);
        var observer = invocation(LanceFinalizationRole.OBSERVER);
        var mutate = new LanceFinalizationObjectExchange.Call(
                LanceCompactionFinalCommand.from(LanceFinalizationRole.OBSERVER, observer),
                LanceCompactionStageOperation.RESERVE, CompactionStageFrames.value(reserve));
        assertThatThrownBy(() -> LanceFinalizationOriginalObjects.execute(
                publication, LanceFinalizationRole.OBSERVER, mutate, source)).hasMessageContaining("original role");
        assertThat(reserved).isEmpty();
        var producer = invocation(LanceFinalizationRole.PRODUCER);
        var open = new LanceFinalizationObjectExchange.Call(
                LanceCompactionFinalCommand.from(LanceFinalizationRole.PRODUCER, producer),
                LanceCompactionStageOperation.RESERVE, CompactionStageFrames.value(reserve));
        LanceFinalizationOriginalObjects.execute(publication, LanceFinalizationRole.PRODUCER, open, source);
        assertThat(reserved).singleElement().satisfies(bound -> {
            assertThat(bound.outputs()).hasSize(3);
            assertThat(bound.index().successor()).isEqualTo(successor);
        });
    }

    private static LanceCompactionAuthority.StageSource indexedSource(Fixture fixture) throws Exception {
        var reference = fixture.snapshot.reference();
        var segment = UUID.randomUUID();
        var original = exactRead("_indices/" + segment + "/pages.lance", 40, BASE);
        var scope = new CatalogObjectMembership.Scope(SCOPE, ROOT);
        var required = new CatalogObjectMembership.Required(original.uri(), 40);
        var roster = CatalogObjectMembership.verifyExact(scope, List.of(required).iterator(),
                List.of(original).iterator()).digest(scope);
        var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(reference),
                exactRead(reference.manifestRelativePath(), 256, BASE), 1, roster);
        var request = fixture.producer.request();
        var retained = LanceCompactionAuthority.StageSource.complete(reference, request, closure, List.of(original));
        var wire = LanceOriginalSourceInventory.from(retained);
        return new LanceOriginalSourceInventory(wire.accepted(), wire.receipts(), wire.membershipSha256(),
                new LanceCompactionAuthority.StageSource.BTreeContributor(segment, 17, roster)).reopen(request);
    }

    private static CatalogObjectMembership.ExactReceipt exactRead(String relative, long bytes, String digest) {
        return new CatalogObjectMembership.ExactReceipt(ROOT + "/" + relative,
                new ExactObjectRevision(StorageType.S3, SCOPE, "warehouse/source.lance/" + relative,
                        "version", bytes), digest);
    }

    @Test
    void originalContextRestoresTheExactRoleOnlyAgainstTheSameLocalCatalogSnapshot() throws Exception {
        var fixture = new Fixture(false, false);
        for (var dispatch : List.of(fixture.producer, fixture.observer)) {
            var role = dispatch.lease().role();
            var registered = invocation(role);
            var issued = new SourcePrepareInvocation(registered.executionId(), registered.fingerprint(),
                    registered.invocationId(), registered.pageIndex(), registered.afterPath(),
                    dispatch.privateEndpoint().toString(), registered.requestSha256());
            var locator = LanceCompactionFinalCommand.from(role, issued);
            var catalog = LanceFinalizationCatalogExchange.Opened.from(locator, dispatch.request().tenant(),
                    dispatch.request().catalog(),
                    new LanceFinalizationCatalogExchange.RoleInput(dispatch.lease(), issued));
            var identity = LanceCompactionAuthority.FinalIdentity.from(dispatch.reservation(),
                    Instant.ofEpochSecond(123));
            var wire = new LanceFinalizationCatalogExchange.Resolved(catalog,
                    LanceFinalizationPlanContext.from(dispatch, identity));
            var decoded = CompactionStageFrames.encode(wire, LanceFinalizationCatalogExchange.MAX_CONTEXT_FRAME_BYTES)
                    .read(LanceFinalizationCatalogExchange.Resolved.class);
            var expected = decoded.reopen(locator);
            assertThat(expected.identity()).isEqualTo(identity);
            expected.requireLocalSource(fixture.snapshot);
            assertThat(expected.plan()).isEqualTo(dispatch.admission().plan());
            var row = fixture.snapshot.table();
            assertThat(expected.readPlan().tableRevision()).isEqualTo(row.revision());
            var differentGeneration = new SourceTableState(row.key(), row.tableId(), row.datasetUri(),
                    row.generation() + 1, row.revision(), row.version(), row.rows(), row.schemaSha256(), row.payload());
            assertThatThrownBy(() -> expected.requireLocalSource(
                    new SourceSnapshot(differentGeneration, fixture.snapshot.reference())))
                    .hasMessageContaining("original accepted source");
            assertThat(expected.role().assignment()).isEqualTo(dispatch.lease());
            if (role == LanceFinalizationRole.OBSERVER) {
                var plan = wire.plan();
                var wrongProducer = new LanceFinalizationPlanContext(plan.plan(), plan.key(), plan.security(),
                        plan.deadline(), plan.accepted(), plan.profile(), plan.identity(), plan.tableRevision(),
                        plan.receiptProtocol(), dispatch.lease());
                var invalid = new LanceFinalizationCatalogExchange.Resolved(catalog, wrongProducer);
                assertThatThrownBy(() -> invalid.reopen(locator)).hasMessageContaining("original Worker pair");
            }
            var wrongRole = role == LanceFinalizationRole.PRODUCER ? LanceFinalizationRole.OBSERVER : LanceFinalizationRole.PRODUCER;
            assertThatThrownBy(() -> decoded.reopen(LanceCompactionFinalCommand.from(wrongRole, invocation(wrongRole))))
                    .isInstanceOf(java.io.IOException.class);
        }
    }

    @Test
    void originalDispatchRetainsOnlyOneReceiptPageAndRechecksTheFenceOnRetry() {
        var fixture = new Fixture(false, false);
        var emptyPlan = fixture.producer.admission().plan();
        var page = new CompactionMaintenance.Settlement(
                new CompactionPlanPage(CompactionPlanPage.Cursor.start(emptyPlan), List.of(), Optional.empty()),
                List.of());
        var calls = new ArrayList<Long>();
        var stream = new LanceFinalizationDispatchScopes.ReceiptPages(ordinal -> {
            calls.add(ordinal);
            return ordinal == 0 ? Optional.of(page) : Optional.empty();
        });
        Runnable current = () -> {};
        assertThatThrownBy(() -> stream.read(1, current)).isInstanceOf(IllegalArgumentException.class);
        assertThat(stream.read(0, current)).contains(page);
        assertThat(stream.read(0, current)).contains(page);
        assertThatThrownBy(() -> stream.read(0, () -> { throw new IllegalStateException("superseded"); }))
                .hasMessage("superseded");
        assertThat(stream.read(1, current)).isEmpty();
        assertThat(stream.read(1, current)).isEmpty();
        assertThatThrownBy(() -> stream.read(0, current)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> stream.read(2, current)).isInstanceOf(IllegalArgumentException.class);
        assertThat(calls).containsExactly(0L, 1L);
    }

    @Test
    void receiptDispatchDoesNotDeliverOrRetryPageAfterLateFenceLoss() {
        var checks = new AtomicInteger();
        var stream = new LanceFinalizationDispatchScopes.ReceiptPages(ordinal -> Optional.empty());
        assertThatThrownBy(() -> stream.read(0, () -> {
            if (checks.incrementAndGet() == 2) throw new IllegalStateException("expired");
        })).hasMessage("expired");
        assertThatThrownBy(() -> stream.read(0, () -> {})).hasMessageContaining("cannot be resumed");
    }

    @Test
    void producerJoinsBeforeObservationAndTheCatalogOwnsTheObserverJoin() throws Exception {
        var f = new Fixture(false, false);
        assertThat(f.run()).isSameAs(f.snapshot);
        assertThat(f.events).containsExactly("issue:PRODUCER", "send:PRODUCER", "join:PRODUCER",
                "issue:OBSERVER", "reopen:OBSERVER", "send:OBSERVER", "retain:OBSERVER", "format", "adopt");
    }

    @Test
    void aPreviouslyJoinedProducerDoesNotGetAnotherExecution() throws Exception {
        var f = new Fixture(true, false);
        assertThat(f.run()).isSameAs(f.snapshot);
        assertThat(f.events).containsExactly("issue:PRODUCER", "issue:OBSERVER", "reopen:OBSERVER", "send:OBSERVER",
                "retain:OBSERVER", "format", "adopt");
    }

    @Test
    void retainedObserverProofSurvivesThePhysicalWorkerWithoutRedispatch() throws Exception {
        var f = new Fixture(true, false, true);
        assertThat(f.run()).isSameAs(f.snapshot);
        assertThat(f.events).containsExactly("issue:PRODUCER", "issue:OBSERVER", "reopen:OBSERVER", "format", "adopt");
    }

    @Test
    void reconstructedPublisherReopensTheExactAssignmentWithoutWorkerRegistrationOrDispatch() {
        var fixture = new Fixture(true, false, true);
        var producer = fixture.producer;
        var observer = fixture.observer;
        var original = new LanceCompactionFinalAssignment(producer.lease(),
                fixture.pair.producer().origin().resolve(LanceCompactionFinalCommand.PATH), observer.lease(),
                fixture.pair.observer().origin().resolve(LanceCompactionFinalCommand.PATH));
        var reads = new AtomicInteger();
        var recorded = new java.util.concurrent.atomic.AtomicReference<>(original);
        var catalog = port(LanceCompactionAuthority.class, (ignored, method, args) -> {
            assertThat(method.getName()).isEqualTo("finalAssignment");
            assertThat(args[0]).isEqualTo(producer.admission());
            assertThat(args[1]).isEqualTo(producer.reservation());
            assertThat(args[2]).isEqualTo(producer.request());
            assertThat(args[3]).isEqualTo(Optional.empty());
            reads.incrementAndGet();
            return Optional.of(recorded.get());
        });
        var readOnly = new LanceQualifiedFinalization(new LanceFinalizationPeerEnrollments(List.of(), () -> {
            throw new AssertionError("Original durable roles must not select or contact a live Worker");
        }), HttpClient.newHttpClient(), "test-auth", Clock.systemUTC(),
                port(LanceQualifiedFinalization.Journal.class, (ignored, method, args) -> { throw new AssertionError(method); }),
                port(TaskDispatcher.class, (ignored, method, args) -> { throw new AssertionError(method); }),
                Duration.ofSeconds(1), 1);
        var grants = new LanceQualifiedFinalization.Grants(original.producer().owner(),
                original.producer().controlEpoch(), original.producer().deadlineEpochMs(), MIB, MIB, 32 * MIB);
        assertThat(readOnly.originalAssignment(catalog, producer.admission(), producer.reservation(),
                producer.request(), grants, null, () -> {})).isEqualTo(original);
        assertThat(reads).hasValue(1);

        var contributor = new LanceCompactionAuthority.StageSource.BTreeContributor(new UUID(0, 7), 1, "a".repeat(64));
        var indexedProducer = new LanceCompactionFinalWorkerLease(grants.owner(), grants.controlEpoch(),
                grants.deadlineEpochMs(), producer.lease().producer(), producer.lease().observer(),
                LanceFinalizationRole.PRODUCER, MIB, 32 * MIB, contributor, 4096);
        var indexedObserver = new LanceCompactionFinalWorkerLease(grants.owner(), grants.controlEpoch(),
                grants.deadlineEpochMs(), observer.lease().producer(), observer.lease().observer(),
                LanceFinalizationRole.OBSERVER, MIB, 32 * MIB, contributor);
        var indexed = new LanceCompactionFinalAssignment(indexedProducer, original.producerEndpoint(),
                indexedObserver, original.observerEndpoint());
        recorded.set(indexed);
        var indexedGrants = new LanceQualifiedFinalization.Grants(grants.owner(), grants.controlEpoch(),
                grants.deadlineEpochMs(), MIB, MIB, 32 * MIB, 4096);
        assertThat(readOnly.originalAssignment(catalog, producer.admission(), producer.reservation(),
                producer.request(), indexedGrants, contributor, () -> {})).isEqualTo(indexed);
        var changed = new LanceQualifiedFinalization.Grants(grants.owner(), grants.controlEpoch(),
                grants.deadlineEpochMs(), MIB, MIB, 32 * MIB, 4097);
        assertThatThrownBy(() -> readOnly.originalAssignment(catalog, producer.admission(), producer.reservation(),
                producer.request(), changed, contributor, () -> {}))
                .hasMessageContaining("original indexed spill grant");
        assertThatThrownBy(() -> readOnly.originalAssignment(catalog, producer.admission(), producer.reservation(),
                producer.request(), grants, contributor, () -> {})).hasMessageContaining("no bounded producer spill");

    }

    @Test
    void aReplyNotFromTheOriginalRegisteredPeerCannotAdvanceTheRun() {
        var f = new Fixture(false, true);
        assertThatThrownBy(f::run).hasMessageContaining("Worker incarnation");
        assertThat(f.events).containsExactly("issue:PRODUCER", "send:PRODUCER");
    }

    @Test
    void privateTransportRejectsTheWrongIssuedEndpointBeforeContactingAnyWorker() {
        var f = new Fixture(false, false);
        var transport = new LanceFinalizationPrivateClient(HttpClient.newHttpClient(), "test-auth",
                (session, dispatch) -> { throw new AssertionError("No contact expected"); },
                Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        var incorrectEndpoint = invocation(LanceFinalizationRole.PRODUCER);
        assertThatThrownBy(() -> transport.execute(f.producer, incorrectEndpoint))
                .hasMessageContaining("exact originally issued endpoint");
        assertThatThrownBy(() -> new LanceFinalizationPrivateClient(
                HttpClient.newBuilder().followRedirects(HttpClient.Redirect.ALWAYS).build(), "test-auth",
                (session, dispatch) -> { throw new AssertionError("No contact expected"); }, Clock.systemUTC()))
                .hasMessageContaining("nonredirecting");
    }

    @Test
    void truncatedObserverResponseReopensOnlyTheOriginalReplyOverMutualTls() throws Exception {
        var fixture = new Fixture(false, false);
        var context = PemMutualTls.context(Path.of("src/test/resources/tls/localhost-cert.pem"),
                Path.of("src/test/resources/tls/localhost-key.pem"),
                Path.of("src/test/resources/tls/localhost-cert.pem"));
        var server = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(context) {
            @Override public void configure(HttpsParameters parameters) {
                var tls = context.getDefaultSSLParameters();
                tls.setNeedClientAuth(true);
                parameters.setSSLParameters(tls);
            }
        });
        var submitted = new AtomicInteger();
        var reopened = new AtomicInteger();
        var endpoint = URI.create("https://localhost:" + server.getAddress().getPort() + LanceCompactionFinalCommand.PATH);
        var dispatch = transportDispatch(fixture.observer, endpoint);
        var issuance = transportIssuance(LanceFinalizationRole.OBSERVER, endpoint);
        var exact = LanceCompactionFinalCommand.from(LanceFinalizationRole.OBSERVER, issuance);
        var proof = new LanceCompactionFinalJoin(exact.invocationId(), REQUEST, dispatch.lease().target(),
                new LanceCompactionFinalJoin.PhysicalReads(8, 8, 1, 0, 0), outcome(LanceFinalizationRole.OBSERVER));
        var frame = LanceCompactionFinalReply.encode(proof);
        server.createContext(LanceCompactionFinalCommand.PATH, exchange -> {
            try (exchange) {
                assertThat(LanceCompactionFinalCommand.decode(exchange.getRequestBody())).isEqualTo(exact);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                if (exchange.getRequestURI().getPath().endsWith(LanceCompactionFinalCommand.REPLY_SUFFIX)) {
                    reopened.incrementAndGet();
                    exchange.sendResponseHeaders(200, frame.size());
                    frame.writeTo(exchange.getResponseBody());
                } else {
                    submitted.incrementAndGet();
                    exchange.sendResponseHeaders(200, frame.size());
                    exchange.getResponseBody().write('{');
                    exchange.getResponseBody().flush();
                    // End the connection before the body promised by Content-Length arrives.
                }
            }
        });
        server.start();
        try {
            var client = new LanceFinalizationPrivateClient(HttpClient.newBuilder().sslContext(context).build(),
                    "test-auth", (tls, assigned) -> {
                        assertThat(tls.getPeerCertificates()).isNotEmpty();
                        return assigned.lease().target();
                    }, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
            assertThat(client.execute(dispatch, issuance).joined()).isEqualTo(proof);
            assertThat(submitted).hasValue(1);
            assertThat(reopened).hasValue(1);
        } finally {
            server.stop(0);
        }
    }

    private static FinalizationDispatch transportDispatch(FinalizationDispatch original, URI endpoint) {
        var prior = original.lease();
        var owner = new ExecutionAnchor(RUN.toString(), "coordinator", "incarnation", 5, Instant.EPOCH,
                Instant.ofEpochSecond(30));
        var lease = new LanceCompactionFinalWorkerLease(owner, 1, 10_000, prior.producer(), prior.observer(),
                prior.role(), prior.readBytes(), prior.memoryBytes());
        var producer = original.originalProducer().map(source -> new LanceCompactionFinalWorkerLease(
                owner, lease.controlEpoch(), lease.deadlineEpochMs(), source.producer(), source.observer(),
                LanceFinalizationRole.PRODUCER, source.readBytes(), source.memoryBytes()));
        return new FinalizationDispatch(original.admission(), original.reservation(), original.request(),
                original.profile(), lease, endpoint, producer);
    }

    private static SourcePrepareInvocation transportIssuance(LanceFinalizationRole role, URI endpoint) {
        var original = invocation(role);
        return new SourcePrepareInvocation(original.executionId(), original.fingerprint(), original.invocationId(),
                LanceCompactionFinalCommand.pageIndex(role), LanceCompactionFinalCommand.afterPath(role),
                endpoint.toASCIIString(), original.requestSha256());
    }

    private static final class Fixture {
        private final ArrayList<String> events = new ArrayList<>();
        private final SourceSnapshot snapshot = snapshot();
        private final LanceFinalizationWorkers.Pair pair =
                new LanceFinalizationWorkers.Pair(target("producer", 1), target("observer", 2));
        private final LanceFinalizationSequence sequence;
        private final FinalizationDispatch producer;
        private final FinalizationDispatch observer;

        private Fixture(boolean drained, boolean differentPeer) {
            this(drained, differentPeer, false);
        }

        private Fixture(boolean drained, boolean differentPeer, boolean durableObservation) {
            var request = request(snapshot);
            var profile = new LanceOrdinaryRewriteGroup.Profile(64, 8 * MIB, 8 * MIB, 4, 2, MIB, 0, 2, MIB, MIB,
                    64, 64, 8 * MIB, 0);
            var admission = new LanceCompactionAuthority.Admission(request.principal(),
                    new LanceOrdinaryPlanResult(INTENT, List.of()).admission(request), snapshot);
            var reservation = new SourcePublicationReservation(snapshot.table(), RUN.toString(), INTENT, manifest(INTENT),
                    Optional.of(snapshot.reference()), SCOPE);
            var owner = new ExecutionAnchor(RUN.toString(), "coordinator", "incarnation", 5, Instant.EPOCH,
                    Instant.ofEpochMilli(10));
            var write = new LanceCompactionFinalWorkerLease(owner, 1, 9, pair.producer().worker(),
                    pair.observer().worker(), LanceFinalizationRole.PRODUCER, MIB, 32 * MIB);
            var read = new LanceCompactionFinalWorkerLease(owner, 1, 9, pair.producer().worker(),
                    pair.observer().worker(), LanceFinalizationRole.OBSERVER, MIB, 32 * MIB);
            producer = new FinalizationDispatch(admission, reservation, request, profile, write,
                    pair.producer().origin().resolve("/internal"), Optional.empty());
            observer = new FinalizationDispatch(admission, reservation, request, profile, read,
                    pair.observer().origin().resolve("/internal"), Optional.of(write));
            var authority = port(LanceCompactionAuthority.class, (ignored, method, args) -> switch (method.getName()) {
                case "issueFinalization" -> {
                    var role = ((FinalizationDispatch) args[0]).lease().role();
                    events.add("issue:" + role);
                    yield new FinalizationIssued(invocation(role), drained && role == LanceFinalizationRole.PRODUCER
                            ? Optional.of(INTENT) : Optional.empty());
                }
                case "joinFinalization" -> {
                    var role = ((FinalizationDispatch) args[0]).lease().role();
                    var drain = (LanceCompactionAuthority.FinalizationDrain) args[4];
                    drain.requireOriginal(invocation(role), ((FinalizationDispatch) args[0]).lease());
                    events.add("join:" + role);
                    yield new FinalizationIssued(invocation(role), Optional.of(INTENT));
                }
                case "reopenFinalObservation" -> {
                    events.add("reopen:OBSERVER");
                    yield durableObservation ? Optional.of(transportProof(observer, invocation(LanceFinalizationRole.OBSERVER)))
                            : Optional.empty();
                }
                case "retainFinalObservation" -> {
                    events.add("retain:OBSERVER");
                    yield null;
                }
                case "adoptFinalization" -> {
                    events.add("adopt");
                    yield snapshot;
                }
                default -> throw new AssertionError(method);
            });
            var format = port(LanceCompactionCatalogFormat.class, (ignored, method, args) -> {
                assertThat(method.getName()).isEqualTo("finalizationReplacement");
                events.add("format");
                return snapshot.table();
            });
            sequence = new LanceFinalizationSequence(authority, format, (binding, issued) -> {
                var role = binding.lease().role();
                events.add("send:" + role);
                var assigned = binding.lease().target();
                var peer = differentPeer ? pair.observer().worker() : assigned;
                var joined = new LanceCompactionFinalJoin(issued.invocationId(), REQUEST, assigned,
                        new LanceCompactionFinalJoin.PhysicalReads(10, 10, 1, 0, 0), outcome(role));
                var reply = new LanceFinalizationSequence.AuthenticatedReply(peer.workerId(), peer.identity(), joined);
                var lease = binding.lease();
                var ownerIdentity = lease.owner();
                var locator = LanceCompactionFinalCommand.from(role, issued);
                var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(ownerIdentity.executionId())
                        .setTaskId(locator.taskId()).setControlEpoch(lease.controlEpoch()).setPlanEpoch(1)
                        .setFencingToken(1).setWorkerExecutionIdentity(assigned.identity().toProto())
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(ownerIdentity.ownerId())
                                .setOwnerIncarnation(ownerIdentity.ownerIncarnation())
                                .setFencingToken(ownerIdentity.fencingToken())).build();
                var seal = locator.seal(attempt, lease);
                var release = TaskReport.newBuilder().setAttempt(attempt).setState(TaskState.TASK_STATE_CANCELLED)
                        .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED)
                        .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                        .setError(ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_CANCELLED)
                                .setCode(LanceCompactionFinalCommand.JOINED_CODE)
                                .setFailedComponent("lance-finalization")
                                .setMessage("Original finalization owner released")).build();
                return reply.withDrain(new LanceCompactionAuthority.FinalizationDrain(seal, release));
            });
        }

        private SourceSnapshot run() throws Exception {
            var settlements = port(CompactionMaintenance.SettlementSource.class,
                    (ignored, method, args) -> { throw new AssertionError(method); });
            return sequence.execute(pair, producer, observer, settlements, () -> {});
        }
    }

    private static LanceCompactionFinalJoin transportProof(FinalizationDispatch dispatch,
            SourcePrepareInvocation issued) {
        return new LanceCompactionFinalJoin(issued.invocationId(), REQUEST, dispatch.lease().target(),
                new LanceCompactionFinalJoin.PhysicalReads(10, 10, 1, 0, 0), outcome(dispatch.lease().role()));
    }

    private static LanceCompactionFinalJoin.Outcome outcome(LanceFinalizationRole role) {
        if (role == LanceFinalizationRole.PRODUCER) {
            return new LanceCompactionFinalJoin.Frozen(
                    new LanceCompactionFinalJoin.Metadata(ROOT + "/" + manifest(INTENT), 16, INTENT),
                    new LanceCompactionFinalJoin.Metadata(ROOT + "/_transactions/4-" + RUN + ".txn", 16, INTENT));
        }
        return new LanceCompactionFinalJoin.Observation(
                new LanceCompactionVerifiedClosure.Observed(5, 21, 1, BASE, SCHEMA, INTENT, INTENT, List.of(),
                        List.of(new CatalogObjectMembership.Required(ROOT + "/data/output.lance", 4))));
    }

    private static SourcePrepareInvocation invocation(LanceFinalizationRole role) {
        return new SourcePrepareInvocation(RUN.toString(), INTENT, (role == LanceFinalizationRole.PRODUCER ? "a" : "b").repeat(32),
                LanceCompactionFinalCommand.pageIndex(role), LanceCompactionFinalCommand.afterPath(role),
                "https://registered.invalid:8443/internal", hex(REQUEST));
    }

    private static SourceSnapshot snapshot() {
        var key = new SourceTableKey("tenant", new SchemaTableName("schema", "table"));
        var source = new AcceptedSourceSnapshot(new SourceCatalogDeployment("source", "instance", 1), "tenant",
                "table-id", 1, ROOT, 4, manifest(BASE), hex(BASE), hex(SCHEMA), 256, "V2", BASE, 1, SCOPE);
        return new SourceSnapshot(new SourceTableState(key, "table-id", ROOT, 1, 5, 4, 21,
                hex(SCHEMA), new byte[]{1}), source);
    }

    private static CompactionPlanningRequest request(SourceSnapshot source) {
        var binding = CatalogExecutionBinding.newBuilder().setCatalogName("source").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider("lance").setConfigurationFingerprint(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(hex(SCOPE)))).build();
        var version = LanceCompactionAuthority.version("table-id", 4, 5);
        return new CompactionPlanningRequest(new ConnectorMaintenanceRun(new UUID(0, 22), RUN, "owner", 1,
                version.token()), source.table().key(), new TableIdentity("LANCE", "table-id", ROOT, SCHEMA),
                new CompactionPlan.Budget(1, 4096, 64, 8 * MIB, 32 * MIB, 8, 8 * MIB), binding,
                SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("reader").build(), 10);
    }

    private static String manifest(String intent) { return "_pangrova/prepared/" + intent + ".manifest"; }
    private static byte[] hex(String value) { return HexFormat.of().parseHex(value); }

    private static LanceFinalizationWorkers.Target target(String name, long value) {
        return new LanceFinalizationWorkers.Target(new LanceCompactionFinalWorkerLease.Target(name,
                new WorkerExecutionIdentity(new UUID(1, value).toString(), new UUID(2, value).toString())),
                URI.create("https://" + name + ".invalid:8443"));
    }

    private static <T> T port(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
