package org.pangrova.testing.integration.catalog;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.fs.local.LocalFileIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.batch.api.page.Page;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.paimon.PaimonIssuedPageSink;
import org.pangrova.connector.paimon.PaimonMetadata;
import org.pangrova.connector.paimon.PaimonSplitRegistry;
import org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller;
import org.pangrova.coordinator.query.execution.dispatch.dag.runtime.StagePartitionDispatcher;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.task.TaskPhysicalWriteInventory;
import org.pangrova.coordinator.task.TaskJournalEventContext;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.policy.JdbcCurrentDirectRoleReader;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.server.coordinator.bootstrap.PaimonAuthoritativeCatalogFactory;
import org.pangrova.server.coordinator.bootstrap.PaimonAuthoritativeCatalogFactory.Catalog;
import org.pangrova.server.coordinator.bootstrap.PaimonAuthoritativeCatalogFactory.Planned;
import org.pangrova.testing.integration.e2e.write.IssuedSdkWorkerTestDriver;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.function.ActualNativeCatalogue;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real JVM Worker Arrow SDK receipt, original V156 issuance and existing authoritative Paimon CAS, on OSS TLS. */
@Isolated
class PaimonIssuedWorkerIntegrationTest {
    private static final String HASH = "a".repeat(64);
    private static final String WORKER = "worker-1";
    @TempDir Path directory;

    @Test
    @Timeout(240)
    void originalWorkerAcknowledgementIsAdoptedAndHistoricalRowsStayExact() throws Exception {
        exercise(MigratedPostgres.create(), directory);
    }

    @Test
    @Timeout(240)
    void actualDispatcherRecordsOriginalAllocationBeforeTransportEntry() throws Exception {
        exercise(MigratedPostgres.create(), directory, true);
    }

    static void exercise(DataSource db, Path scratch) throws Exception {
        exercise(db, scratch, false);
    }

    private static void exercise(DataSource db, Path scratch, boolean dispatch) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        try (var ca = new TestTlsAuthority(scratch);
             var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                     ca.root(), ca.issue("paimon-worker", "localhost", false)), bytes -> {
                         var crc = new CRC64();
                         crc.update(bytes, 0, bytes.length);
                         return crc.getValue();
                     })) {
            Path trust = scratch.resolve("worker-trust.jks");
            TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
            var properties = List.of("javax.net.ssl.trustStore", "javax.net.ssl.trustStorePassword",
                    "javax.net.ssl.trustStoreType");
            var originals = properties.stream().map(System::getProperty).toArray(String[]::new);
            try {
                System.setProperty(properties.get(0), trust.toString());
                System.setProperty(properties.get(1), "test-fixture");
                System.setProperty(properties.get(2), "JKS");
                verify(db, scratch, wire, dispatch);
            } finally {
                for (int i = 0; i < properties.size(); i++) {
                    if (originals[i] == null) System.clearProperty(properties.get(i));
                    else System.setProperty(properties.get(i), originals[i]);
                }
            }
        }
    }

    private static void verify(DataSource db, Path scratch, OssVersionedObjectFixture wire, boolean dispatch) throws Exception {
        var properties = Map.of("warehouse", "oss://session-test/wh",
                "native.storage.oss.endpoint", wire.endpoint(), "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.access-key", "fixture", "native.storage.oss.secret-key", "fixture");
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
        var declaration = new SourceCatalogDeclaration(deployment, "paimon", properties, Set.of("tenant"));
        var catalog = discover(db).open(deployment);
        var definition = new ConnectorTableMetadata(new SchemaTableName("db", "docs"), List.of("id"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
                Map.of("file.format", "parquet", "manifest.merge-min-count", "1000"));
        var created = catalog.create("tenant", definition);
        var table = created.root().tableUuid();
        var location = ObjectLocation.forRoot(PaimonRetainedPublication.REVISION_PROFILE, StorageType.OSS,
                created.root().scope().tableRoot(), wire.endpoint(), "cn-hangzhou",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
        Path drafts = Files.createDirectory(scratch.resolve("drafts"));
        var retained = new JdbcPaimonRetainedPublications(db);
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024));
             var metadataCatalog = new FileSystemCatalog(new LocalFileIO(),
                     new org.apache.paimon.fs.Path(scratch.resolve("metadata").toString()));
             var registry = new PaimonSplitRegistry()) {
            var metadata = new PaimonMetadata(metadataCatalog, "lake", registry);
            var firstPlan = catalog.planAppend("tenant", table);
            var firstOwner = owner(db);
            var issuer = new Issuer(db, journal, catalog, dispatch);
            var winner = issuer.issue(firstPlan, firstOwner, 0);
            var loser = issuer.issue(firstPlan, firstOwner, 1);
            byte[] selected = produce(winner, firstPlan, metadata, Optional.empty(), List.of(), location, drafts, 101);
            byte[] losing = produce(loser, firstPlan, metadata, Optional.empty(), List.of(), location, drafts, 999);
            assertThat(PaimonWorkerWriteReceipt.decode(losing).object().uri()).isEqualTo(loser.allocation().uri());
            finish(journal, firstOwner, winner, "FINISHED");
            finish(journal, firstOwner, loser, "FINISHED");
            var ignored = verifyNoReceiptAttempts(db, journal, issuer, firstPlan, firstOwner, metadata,
                    location, drafts, wire);
            int before = wire.requests().size();
            // A distinct legitimate pending owner cannot adopt the original receipt of another task execution.
            var staleOwner = owner(db);
            record(db, firstPlan, staleOwner, List.of(selected));
            assertThatThrownBy(() -> catalog.appendIssued(staleOwner, table, drafts))
                    .hasStackTraceContaining("original Worker winners differ");
            assertThat(wire.requests()).hasSize(before);
            assertNotAdopted(db, winner);
            record(db, firstPlan, firstOwner, List.of(selected));
            assertThatThrownBy(() -> catalog.append(firstOwner, table,
                    List.of(TypedRow.builder().putRaw("id", 777L).build()).iterator(), drafts))
                    .hasMessageContaining("must be adopted");
            assertThat(wire.requests()).hasSize(before);
            var first = catalog.appendIssued(firstOwner, table, drafts);
            assertThat(first.snapshot()).isEqualTo(1);
            assertAdopted(db, winner, PaimonWorkerWriteReceipt.decode(selected));
            assertNotAdopted(db, loser);
            assertNotAdopted(db, ignored.toArray(Issued[]::new));
            var pin = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "first-worker-retained");
            catalog.pin(first, pin);
            var firstRequest = retained.acceptedRequest(first, pin);
            var firstMembers = retained.members(first, pin, 0, 256);
            assertThat(firstMembers).hasSize((int) first.memberCount());

            verifySecondGeneration(db, declaration, location, drafts, journal, metadata,
                    new SelectedFirst(first, pin, firstRequest, firstMembers,
                            PaimonWorkerWriteReceipt.decode(selected).object()), wire, dispatch);
            assertThat(wire.requests()).noneMatch(req -> "DELETE".equals(req.method()));
            try (var remaining = Files.list(drafts)) {
                assertThat(remaining).isEmpty();
            }
        }
    }

    private static List<Issued> verifyNoReceiptAttempts(DataSource db, JdbcQueryStateJournal journal,
            Issuer issuer, Planned plan, ExecutionAnchor owner, PaimonMetadata metadata,
            ObjectLocation location, Path drafts, OssVersionedObjectFixture wire) throws Exception {
        var cancelled = issuer.issue(plan, owner, 2);
        var empty = issuer.issue(plan, owner, 3);
        var bounded = issuer.issue(plan, owner, 4);
        int before = wire.requests().size();
        try (var sink = open(cancelled, plan, Optional.empty(), List.of(), location, drafts)) {
            sink.appendPage(new Page(List.of("id"), List.of(TypedRow.builder().putRaw("id", 777L).build())));
            sink.abort();
        }
        finish(journal, owner, cancelled, "CANCELLED");
        try (var sink = open(empty, plan, Optional.empty(), List.of(), location, drafts)) {
            assertThat(sink.finishWithMetadata()).isEmpty();
        }
        finish(journal, owner, empty, "FINISHED");
        assertThatThrownBy(() -> {
            try (var sink = open(bounded, plan, Optional.empty(), List.of(), location, drafts, 1)) {
                sink.appendPage(new Page(List.of("id"), List.of(TypedRow.builder().putRaw("id", 8L).build())));
                sink.finishWithMetadata();
            }
        }).hasStackTraceContaining("byte budget");
        finish(journal, owner, bounded, "FAILED");
        assertThat(wire.requests()).hasSize(before);

        // The actual versioned SDK received a successful physical write but omitted its original version
        // acknowledgement. The ordinary uncertain outcome cannot become a finish receipt or a repeat PUT.
        var uncertain = issuer.issue(plan, owner, 5);
        wire.omitPutVersion(true);
        try {
            assertThatThrownBy(() -> produce(uncertain, plan, metadata, Optional.empty(), List.of(), location,
                    drafts, 888L)).isInstanceOf(RuntimeException.class);
        } finally {
            wire.omitPutVersion(false);
        }
        finish(journal, owner, uncertain, "FAILED");
        var requests = wire.requests().subList(before, wire.requests().size());
        assertThat(requests.stream().filter(r -> "PUT".equals(r.method())).toList()).hasSize(1);
        assertThat(requests).noneMatch(r -> "DELETE".equals(r.method()));
        assertNotAdopted(db, cancelled, empty, bounded, uncertain);
        return List.of(cancelled, empty, bounded, uncertain);
    }

    private record SelectedFirst(PaimonRetainedPublication publication, SnapshotPinOwner owner,
            PaimonAcceptedRequest request, List<CatalogObjectMembership.Receipt> members,
            CatalogObjectMembership.ExactReceipt object) {
        private SelectedFirst {
            members = List.copyOf(members);
        }
    }

    private static void verifySecondGeneration(DataSource db, SourceCatalogDeclaration declaration,
            ObjectLocation location, Path drafts, JdbcQueryStateJournal journal, PaimonMetadata metadata,
            SelectedFirst selected, OssVersionedObjectFixture wire, boolean dispatch) throws Exception {
        var first = selected.publication();
        var pin = selected.owner();
        var firstRequest = selected.request();
        var firstMembers = selected.members();
        var original = selected.object();
        // Next Worker uses the real prior accepted SDK schema, manifest closure and historical versions.
        // Replacing its current-key view must not affect that original input or retained reads.
        try (var provider = ObjectStoreProviders.open(StorageType.OSS,
                PaimonIssuedWorkerIntegrationTest.class.getClassLoader())) {
            var storage = provider.accessor(location.profile());
            var relative = location.requireRevisionPath(StorageType.OSS, original.revision());
            var bytes = new byte[Math.toIntExact(original.revision().sizeBytes())];
            var newer = storage.put(location, relative, new ByteArrayInputStream(bytes), bytes.length,
                    "application/octet-stream");
            assertThat(newer.immutableVersionId()).isNotEqualTo(original.revision().versionId());
        }
        var restarted = discover(db).open(declaration.deployment());
        var table = first.root().tableUuid();
        var secondPlan = restarted.planAppend("tenant", table);
        assertThat(secondPlan.snapshot()).isEqualTo(1);
        assertThat(secondPlan.revision()).isEqualTo(first.revision());
        var secondOwner = owner(db);
        var second = new Issuer(db, journal, restarted, dispatch).issue(secondPlan, secondOwner, 0);
        byte[] next = produce(second, secondPlan, metadata, Optional.of(firstRequest),
                firstMembers, location, drafts, 202);
        finish(journal, secondOwner, second, "FINISHED");
        // After all issued participants are terminal, the actual journal local-facts retirement archives
        // their immutable statements. Original ACK adoption must still resolve this exact V156 event.
        journal.purgeQuery(secondOwner.executionId());
        assertArchived(db, second);
        record(db, secondPlan, secondOwner, List.of(next));
        var published = restarted.appendIssued(secondOwner, table, drafts);
        assertThat(published.snapshot()).isEqualTo(2);
        assertAdopted(db, second, PaimonWorkerWriteReceipt.decode(next));
        int beforeReplay = wire.requests().size();
        assertThat(restarted.replay(secondOwner, table)).isEqualTo(published);
        assertThat(wire.requests()).hasSize(beforeReplay);
        var nextPin = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "second-worker-retained");
        restarted.pin(published, nextPin);
        var historicalRows = new ArrayList<Long>();
        restarted.read(first.reference(), pin, row -> historicalRows.add(row.getLong("id")));
        assertThat(historicalRows).containsExactly(101L);
        var currentRows = new ArrayList<Long>();
        restarted.read(published.reference(), nextPin, row -> currentRows.add(row.getLong("id")));
        assertThat(currentRows).containsExactlyInAnyOrder(101L, 202L);
        restarted.revoke(first, pin);
        restarted.revoke(published, nextPin);
    }

    private static PaimonAuthoritativeCatalogFactory discover(DataSource db) {
        return PaimonAuthoritativeCatalogFactory.discover(db, ignored -> {
            throw new AssertionError("Literal test catalog needs no secret resolution");
        }, new JdbcCurrentModelAuthority(new JdbcCurrentDirectRoleReader()),
                PaimonIssuedWorkerIntegrationTest.class.getClassLoader()).orElseThrow();
    }

    private record Issued(UUID event, TaskRequest request, PaimonIssuedWrite allocation,
            PaimonOutputTableHandle handle, PaimonIssuedPageSink.Permit permit) {}

    private record Issuer(DataSource db, JdbcQueryStateJournal journal, Catalog catalog, boolean dispatch) {
        private static final org.pangrova.protocol.execution.identity.WorkerExecutionIdentity IDENTITY =
                new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");

        Issued issue(Planned plan, ExecutionAnchor owner, int part) throws Exception {
            var binding = WriteOutputBinding.parseFrom(plan.outputWire());
            var output = binding.getConnector().getOutputHandle();
            var handle = (PaimonOutputTableHandle) new PaimonOutputHandleCodec().deserialize(output.getCodecVersion(),
                    output.getPayload().toByteArray());
            String task = "paimon-issued-" + part;
            var builder = CanonicalTaskRequestTestFixture.builder(task, owner.executionId(), 1, part,
                    TaskKind.TASK_KIND_WRITE, new byte[]{1, 2, 3});
            builder.setAttempt(builder.getAttempt().toBuilder().setExecutionOwner(
                    ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                            .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken())));
            builder.setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"));
            builder.setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                    .setTargetTable("lake.db.docs").setWriteMode("INSERT").setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                    .setOutputBinding(binding)));
            if (dispatch) return throughDispatcher(builder.build(), plan, handle);
            var request = builder.setAttempt(builder.getAttempt().toBuilder()
                    .setWorkerExecutionIdentity(IDENTITY.toProto())).build();
            // Independent projection/SDK regression, with no invented capability inventory.
            var allocation = catalog.allocateWorker(plan, request);
            // A distinct, earlier/later normal dispatch deadline changes its original NETWORK seal.
            var otherRequest = request.toBuilder().setDeadlineEpochMs(request.getDeadlineEpochMs() - 1).build();
            assertThatThrownBy(() -> TaskPhysicalWriteInventory.projectSdk(otherRequest, allocation))
                    .hasMessageContaining("exact issued task");
            var physical = TaskPhysicalWriteInventory.projectSdk(request, allocation);
            var context = TaskJournalEventContext.create(request.getAttempt(), 0, System.currentTimeMillis());
            var issuance = new TaskIssuance("localhost", 8081, owner.ownerIncarnation(), owner.fencingToken(),
                    allocation.seal().toByteArray(), physical);
            journal.appendTaskIssuancesSync(List.of(new TaskStateEvent(context, owner.executionId(), task, WORKER,
                    "SCHEDULED", 1, 0, issuance)));
            return new Issued(context.eventId(), request, allocation, handle, new PaimonIssuedPageSink.Permit(allocation));
        }

        private Issued throughDispatcher(TaskRequest request, Planned plan, PaimonOutputTableHandle handle)
                throws Exception {
            // This test deliberately uses only the original current Native exporter, never a synthetic inventory.
            var worker = new WorkerInfo(WORKER, "localhost", 8081, 8080, 0,
                    org.pangrova.scheduler.api.enums.HealthState.ACTIVE, org.pangrova.common.enums.MemoryPressure.NONE,
                    0, 0, 1024L * 1024 * 1024, Instant.now(), 1, null, 2, null, List.of(), null,
                    CapabilityInventory.parseFrom(ActualNativeCatalogue.bytes()), IDENTITY);
            var original = new AtomicReference<PaimonIssuedWrite>();
            var persisted = new AtomicReference<TaskStateEvent>();
            var tracker = new CoordinatorTaskTracker();
            TaskDispatcher transport = new TaskDispatcher() {
                @Override public DispatchResult dispatch(SubmitTaskRequest ignored, WorkerInfo target) {
                    throw new AssertionError("Expected the existing bound asynchronous transport");
                }

                @Override public CompletableFuture<DispatchResult> dispatchBoundAsync(
                        SubmitTaskRequest bound, WorkerInfo target) {
                    var fact = persisted.get();
                    assertThat(fact).isNotNull();
                    assertThat(original.get().matchesCanonicalSeal(fact.issuance().admissionSeal())).isTrue();
                    assertThat(bound.taskRequest().getAttempt().getWorkerExecutionIdentity())
                            .isEqualTo(target.workerExecutionIdentity().toProto());
                    assertBeforeTransport(db, fact, original.get());
                    return CompletableFuture.completedFuture(new DispatchResult(target.host(),
                            bound.taskRequest().getAttempt().getTaskId(), null));
                }
            };
            var dispatcher = new StagePartitionDispatcher(transport, new DispatchCanceller(transport, tracker),
                    java.util.function.UnaryOperator.identity(), facts -> {
                        assertThat(facts).hasSize(1);
                        journal.appendTaskIssuancesSync(facts);
                        persisted.set(facts.get(0));
                    });
            var dispatched = dispatcher.dispatchSdkWrite(SubmitTaskRequest.from(request), worker, bound -> {
                var allocation = catalog.allocateWorker(plan, bound.taskRequest());
                assertThat(original.compareAndSet(null, allocation)).isTrue();
                return allocation;
            });
            assertThat(dispatched.acknowledgement().join().taskId()).isEqualTo(original.get().taskId());
            return new Issued(persisted.get().context().eventId(), dispatched.request().taskRequest(),
                    original.get(), handle, new PaimonIssuedPageSink.Permit(original.get()));
        }
    }

    private static void assertBeforeTransport(DataSource db, TaskStateEvent fact, PaimonIssuedWrite original) {
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT admission_seal,physical_write_allocation->>'allocationSha256' AS allocation,
                    physical_write_allocation->>'objectLocation' AS location
                FROM physical_write_issuance_inventory WHERE event_id=? AND NOT retired
                """)) {
            query.setObject(1, fact.context().eventId());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(original.matchesCanonicalSeal(rows.getBytes("admission_seal"))).isTrue();
                assertThat(rows.getString("allocation")).isEqualTo(original.allocationSha256());
                assertThat(rows.getString("location")).isEqualTo(original.uri());
                assertThat(rows.next()).isFalse();
            }
        } catch (java.sql.SQLException failure) {
            throw new IllegalStateException("Cannot confirm the committed original issuance before transport", failure);
        }
    }

    private static void finish(JdbcQueryStateJournal journal, ExecutionAnchor owner, Issued issued, String state) {
        journal.appendTaskEventSync(new TaskStateEvent(JournalEventContext.create(System.currentTimeMillis(),
                owner.ownerId()), owner.executionId(), issued.allocation().taskId(), WORKER, state, 1, 1, null,
                new TaskStateEvent.ReportAuthority(owner.ownerIncarnation(), owner.fencingToken())));
    }

    private static PaimonIssuedPageSink open(Issued issued, Planned plan, Optional<PaimonAcceptedRequest> parent,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, Path drafts) {
        return open(issued, plan, parent, members, location, drafts, 16L * 1024 * 1024);
    }

    private static PaimonIssuedPageSink open(Issued issued, Planned plan, Optional<PaimonAcceptedRequest> parent,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation location, Path drafts, long limit) {
        try {
            return PaimonIssuedPageSink.open(issued.permit(), issued.handle(), plan.seed(), parent, members.iterator(),
                    location, () -> ObjectStoreProviders.open(StorageType.OSS,
                            PaimonIssuedWorkerIntegrationTest.class.getClassLoader()), drafts, limit);
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot open exact Paimon Worker", failure);
        }
    }

    private static byte[] produce(Issued issued, Planned plan, PaimonMetadata metadata,
            Optional<PaimonAcceptedRequest> parent, List<CatalogObjectMembership.Receipt> members,
            ObjectLocation location, Path drafts, long value) throws Exception {
        byte[] receipt = IssuedSdkWorkerTestDriver.produce(issued.request(), issued.handle(), metadata,
                () -> open(issued, plan, parent, members, location, drafts), value);
        assertThatThrownBy(() -> open(issued, plan, parent, members, location, drafts))
                .hasStackTraceContaining("already opened");
        return receipt;
    }

    private static ExecutionAnchor owner(DataSource db) {
        return new JdbcExecutionAnchorStore(db).tryAcquire(UUID.randomUUID().toString(), "node", "process",
                Duration.ofMinutes(10)).orElseThrow();
    }

    private static void record(DataSource db, Planned plan, ExecutionAnchor owner, List<byte[]> fragments) {
        var table = new QualifiedTableName("lake", "db", "docs");
        var auth = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                        new WriteDeclarationSnapshot(table, HASH, HASH, false), List.of()))));
        long base = plan.snapshot() == 0 ? -1 : plan.snapshot();
        String id = owner.executionId();
        var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(id, "tenant", "lake",
                "db.docs", "INSERT", base, plan.outputWire(), "alice", auth, null), fragments);
        new JdbcWriteCommitJournal(db).recordIntent(new WriteCommitEntry(id, "lake", "db.docs",
                WriteCommitState.PENDING, System.currentTimeMillis(), fragments, "INSERT", fingerprint, "tenant",
                "alice", auth, base, plan.outputWire(), fingerprint, owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), null, null, null));
    }

    private static void assertArchived(DataSource db, Issued issued) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT retired,admission_seal FROM physical_write_issuance_inventory WHERE event_id=?")) {
            query.setObject(1, issued.event());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBoolean("retired")).isTrue();
                assertThat(issued.allocation().matchesCanonicalSeal(row.getBytes("admission_seal"))).isTrue();
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static void assertAdopted(DataSource db, Issued issued, PaimonWorkerWriteReceipt receipt) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT s.state,s.object_version,s.uri,s.bytes,s.sha256,m.object_version AS accepted_version
                FROM paimon_reserved_append_objects s
                JOIN paimon_catalog_members m ON m.fingerprint=s.fingerprint AND m.uri=s.uri
                WHERE issued_event=?
                """)) {
            query.setObject(1, issued.event());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString("state")).isEqualTo("VERIFIED");
                assertThat(row.getString("object_version")).isEqualTo(receipt.object().revision().versionId())
                        .isEqualTo(row.getString("accepted_version"));
                assertThat(row.getString("uri")).isEqualTo(receipt.object().uri());
                assertThat(row.getLong("bytes")).isEqualTo(receipt.object().revision().sizeBytes());
                assertThat(java.util.HexFormat.of().formatHex(row.getBytes("sha256")))
                        .isEqualTo(receipt.object().sha256());
                assertThat(row.next()).isFalse();
            }
        }
    }

    private static void assertNotAdopted(DataSource db, Issued... attempts) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT count(*) FROM paimon_reserved_append_objects WHERE issued_event=?")) {
            for (var attempt : attempts) {
                query.setObject(1, attempt.event());
                try (var row = query.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getLong(1)).isZero();
                }
            }
        }
    }
}
