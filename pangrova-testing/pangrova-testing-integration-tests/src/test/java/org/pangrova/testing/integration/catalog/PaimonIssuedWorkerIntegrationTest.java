package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.pangrova.protocol.source.ExactSourceReadContract;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.glassfish.jersey.jackson.JacksonFeature;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.servlet.ServletContainer;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorExceptionMapper;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogDeploymentResource;
import org.pangrova.transport.http.EmbeddedHttpServerFactory;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.batch.api.page.Page;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.paimon.PaimonIssuedPageSink;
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
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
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
import org.pangrova.types.value.TypedRow;

import javax.net.ssl.SSLContext;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real JVM Worker Arrow SDK receipt, original V156 issuance and existing authoritative Paimon CAS, on OSS TLS. */
@Isolated
public class PaimonIssuedWorkerIntegrationTest {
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
        exercise(db, scratch, dispatch, false);
    }

    @Test
    @Timeout(240)
    void fixedOriginalWorkerStreamsBothBucketsAndReopensCommittedGenerations() throws Exception {
        exerciseFixed(MigratedPostgres.create(), directory);
    }

    @Test
    @Timeout(240)
    void fixedIssuedCohortJournalsAllPhysicalAllocationsBeforeFirstTransport() throws Exception {
        exerciseFixedDispatched(MigratedPostgres.create(), directory);
    }

    static void exerciseFixedDispatched(DataSource db, Path scratch) throws Exception {
        exercise(db, scratch, true, true);
    }

    static void exerciseFixed(DataSource db, Path scratch) throws Exception {
        exercise(db, scratch, false, true);
    }

    @Test
    @Timeout(240)
    void s3FixedOriginalWorkerReopensBothGenerations() throws Exception {
        exerciseFixedS3(MigratedPostgres.create(), directory);
    }

    static void exerciseFixedS3(DataSource db, Path scratch) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        S3SdkWireFixture.exercise(scratch, "session-test", fixture -> {
            var properties = Map.of("warehouse", "s3://session-test/wh",
                    "native.storage.s3.endpoint", fixture.wire().endpoint(), "native.storage.s3.region", "us-west-1",
                    "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
                    "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "fixture");
            verifyFixedStorage(db, scratch, properties, () -> fixture.wire().requests().size(), false, 2);
        });
    }

    @ParameterizedTest
    @CsvSource({"S3,2", "OSS,2", "S3,3", "OSS,3"})
    @Timeout(360)
    void fixedRetainedAppendCompactsThroughIndependentWorker(StorageType provider, int filesPerGroup) throws Exception {
        var db = MigratedPostgres.createCoLocatedWithShuffle("fixed-worker");
        exerciseFixedCompaction(db, directory, provider, filesPerGroup);
    }

    static void exerciseFixedCompaction(DataSource db, Path scratch, StorageType provider, int filesPerGroup)
            throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        switch (provider) {
            case S3 -> S3SdkWireFixture.exercise(scratch, "session-test", fixture -> {
                var storage = new S3FormatSdkWireIntegrationTest.OfficialS3(fixture);
                var trust = scratch.resolve("s3-fixed-worker-trust.jks");
                fixture.wire().writeTrustStore(trust, "test-fixture".toCharArray());
                verifyFixedCompaction(db, scratch, storage, fixture.wire().endpoint(), "us-west-1", trust,
                        () -> fixture.wire().requests().size(), filesPerGroup);
            });
            case OSS -> OssSdkWireFixture.exerciseDefaultTrust(scratch, "fixed-compact-wire", fixture -> {
                var storage = new PaimonOssSdkWireTest.OfficialOss(fixture);
                verifyFixedCompaction(db, scratch, storage, fixture.wire().endpoint(), "cn-hangzhou", fixture.root(),
                        () -> fixture.wire().requests().size(), filesPerGroup);
            });
            default -> throw new IllegalArgumentException("Unsupported fixed compaction fixture storage");
        }
    }

    private static void verifyFixedCompaction(DataSource db, Path scratch, PaimonSdkStorageProbe storage,
            String endpoint, String region, Path trust, java.util.function.IntSupplier providerRequests,
            int filesPerGroup) throws Exception {
        String scheme = storage.storageType().name().toLowerCase(java.util.Locale.ROOT);
        String prefix = "native.storage." + scheme + ".";
        var properties = Map.of("warehouse", scheme + "://session-test/wh",
                prefix + "endpoint", endpoint, prefix + "region", region, prefix + "path-style-access", "true",
                prefix + "tls-enabled", "true", prefix + "access-key", "fixture", prefix + "secret-key", "fixture");
        var fixed = verifyFixedStorage(db, scratch, properties, providerRequests, false, filesPerGroup - 1);
        var source = fixed.publication();
        var root = source.root();
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, storage.storageType(),
                root.scope().tableRoot(), endpoint, region,
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"), Map.of("path-style-access", "true"));
        var key = new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table()));
        var selected = new JdbcPaimonServingCatalog(db, root.deployment()).select(key, java.util.OptionalLong.empty())
                .orElseThrow();
        assertThat(selected.publication()).isEqualTo(source);
        PaimonScalarPinAssertions.verifyHistoricalOwner(db, source);
        var schema = org.apache.paimon.schema.TableSchema.fromJson(selected.seed().json());
        var options = new org.apache.paimon.CoreOptions(org.apache.paimon.options.Options.fromMap(schema.options()));
        assertThat(options.bucket()).isEqualTo(2);
        long workingSet = Math.multiplyExact((long) filesPerGroup, options.targetFileSize(false));
        var budget = new CompactionPlan.Budget(1, 65_536, filesPerGroup, 16_000_000,
                workingSet, 8, 16_000_000);
        var table = new JdbcTableControlStore(db).find(root.deployment().catalog(), root.schema(), root.table())
                .orElseThrow();
        var leases = new JdbcDistributedLease(db);
        String leaseKey = "table-maintenance:" + table.tableId();
        var lease = leases.tryAcquire(leaseKey, "stage-owner", Duration.ofMinutes(5)).orElseThrow();
        PaimonRetainedPublication compact;
        try {
            var drafts = Files.createDirectory(scratch.resolve("compact-drafts"));
            var input = new PaimonSdkSessionTests.PublishedCompactionInput(fixed.declaration(), table, source,
                    storage, location, drafts, trust, budget, 2, filesPerGroup);
            compact = PaimonSdkSessionTests.compactPublished(db, input, lease).publication();
        } finally {
            leases.release(leaseKey, lease.holderId(), lease.epoch());
        }
        var catalog = discover(db).open(root.deployment());
        assertThat(compact.snapshot()).isEqualTo(source.snapshot() + 1);
        var expected = new ArrayList<>(java.util.stream.LongStream.range(0, 16).boxed().toList());
        var repeated = java.util.stream.LongStream.range(16, 32).boxed().toList();
        for (int task = 1; task < filesPerGroup; task++) expected.addAll(repeated);
        for (var version : List.of(source, compact)) {
            var pin = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "fixed-compact-read");
            catalog.pin(version, pin);
            try {
                var actual = new ArrayList<Long>();
                catalog.read(version.reference(), pin, row -> actual.add(row.getLong("id")));
                assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            } finally {
                catalog.revoke(version, pin);
            }
        }
    }

    private static void exercise(DataSource db, Path scratch, boolean dispatch, boolean fixed) throws Exception {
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
            SSLContext originalContext = SSLContext.getDefault();
            try {
                System.setProperty(properties.get(0), trust.toString());
                System.setProperty(properties.get(1), "test-fixture");
                System.setProperty(properties.get(2), "JKS");
                SSLContext.setDefault(TestHttpsEndpoint.trustContext(ca.root()));
                verify(db, scratch, wire, dispatch, fixed);
            } finally {
                SSLContext.setDefault(originalContext);
                for (int i = 0; i < properties.size(); i++) {
                    if (originals[i] == null) System.clearProperty(properties.get(i));
                    else System.setProperty(properties.get(i), originals[i]);
                }
            }
        }
    }

    private static void verify(DataSource db, Path scratch, OssVersionedObjectFixture wire,
            boolean dispatch, boolean fixed) throws Exception {
        var properties = Map.of("warehouse", "oss://session-test/wh",
                "native.storage.oss.endpoint", wire.endpoint(), "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.access-key", "fixture", "native.storage.oss.secret-key", "fixture");
        if (fixed) {
            verifyFixedStorage(db, scratch, properties, () -> wire.requests().size(), dispatch, 2);
            return;
        }
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
        var declaration = new SourceCatalogDeclaration(deployment, "paimon", properties, Set.of("tenant"));
        var catalog = discover(db).open(deployment);
        String sql = "CREATE TABLE lake.db.docs (id BIGINT) "
                + "WITH ('file.format' = 'parquet', 'manifest.merge-min-count' = '1000')";
        PaimonInitialRegistrationFixture.grantCreate(db);
        var created = PaimonInitialRegistrationFixture.create(db, catalog, "tenant", sql);
        var table = created.root().tableUuid();
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, StorageType.OSS,
                created.root().scope().tableRoot(), wire.endpoint(), "cn-hangzhou",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
        Path drafts = Files.createDirectory(scratch.resolve("drafts"));
        var retained = new JdbcPaimonRetainedPublications(db);
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024));
             var endpoint = new OriginalCatalogEndpoint(db)) {
            verifyEmptyAppendCohort(db, catalog, table, journal, endpoint, drafts,
                    () -> wire.requests().size(), dispatch);
            var firstPlan = catalog.planAppend("tenant", table);
            var firstOwner = owner(db);
            var issuer = new Issuer(db, journal, catalog, dispatch);
            var winner = issuer.issue(firstPlan, firstOwner, 0);
            var loser = issuer.issue(firstPlan, firstOwner, 1);
            try (var ordinary = endpoint.ordinaryRuntime()) {
                assertThatThrownBy(() -> ordinary.bindTask(winner.allocation().taskId(), winner.request()))
                        .hasMessageContaining("not qualified");
            }
            byte[] selected = produceRuntime(winner, endpoint, retained, drafts, 101, true);
            byte[] losing = produceRuntime(loser, endpoint, retained, drafts, 999, false);
            assertThat(PaimonWorkerWriteReceipt.decode(losing).object().uri()).isEqualTo(loser.allocation().uri());
            finish(journal, firstOwner, winner, "FINISHED");
            finish(journal, firstOwner, loser, "FINISHED");
            assertThatThrownBy(() -> retained.requireOriginal(winner.admission()))
                    .hasMessageContaining("active original task issuance");
            var ignored = verifyNoReceiptAttempts(db, journal, issuer, firstPlan, firstOwner, endpoint,
                    location, drafts, wire);
            var electedEmpty = issuer.issue(firstPlan, firstOwner, 7);
            byte[] zero = emptyAppendReceipt(electedEmpty, endpoint, retained, drafts);
            finish(journal, firstOwner, electedEmpty, "FINISHED");
            int before = wire.requests().size();
            // A distinct legitimate pending owner cannot adopt the original receipt of another task execution.
            var staleOwner = owner(db);
            record(db, firstPlan, staleOwner, List.of(selected));
            assertThatThrownBy(() -> catalog.appendIssued(staleOwner, table, drafts))
                    .hasStackTraceContaining("original Worker winners differ");
            assertThat(wire.requests()).hasSize(before);
            assertNotAdopted(db, winner);
            // Bootstrap has no retained parent, so terminal original V156 receipts can archive normally.
            journal.purgeQuery(firstOwner.executionId());
            assertArchived(db, winner);
            record(db, firstPlan, firstOwner, List.of(selected, zero));
            assertThatThrownBy(() -> catalog.append(firstOwner, table,
                    List.of(TypedRow.builder().putRaw("id", 777L).build()).iterator(), drafts))
                    .hasMessageContaining("must be adopted");
            assertThat(wire.requests()).hasSize(before);
            var first = catalog.appendIssued(firstOwner, table, drafts);
            assertThat(first.snapshot()).isEqualTo(1);
            assertAdopted(db, winner, PaimonWorkerWriteReceipt.decode(selected));
            assertNotAdopted(db, loser);
            assertNotAdopted(db, ignored.toArray(Issued[]::new));
            assertNotAdopted(db, electedEmpty);
            var pin = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "first-worker-retained");
            catalog.pin(first, pin);
            var firstRequest = retained.acceptedRequest(first, pin);
            var firstMembers = retained.members(first, pin, 0, 256);
            assertThat(firstMembers).hasSize((int) first.memberCount());

            verifySecondGeneration(db, declaration, location, drafts, journal, endpoint,
                    new SelectedFirst(first, pin, firstRequest, firstMembers,
                            PaimonWorkerWriteReceipt.decode(selected).object()), wire, dispatch);
            verifyEmptyAppendCohort(db, catalog, table, journal, endpoint, drafts,
                    () -> wire.requests().size(), dispatch);
            assertThat(wire.requests()).noneMatch(req -> "DELETE".equals(req.method()));
            try (var remaining = Files.list(drafts)) {
                assertThat(remaining).isEmpty();
            }
        }
    }

    private static byte[] emptyAppendReceipt(Issued issued, OriginalCatalogEndpoint endpoint,
            JdbcPaimonRetainedPublications retained, Path drafts) throws Exception {
        try (var runtime = endpoint.runtime(retained, drafts)) {
            byte[] wire = IssuedSdkWorkerTestDriver.produceBatches(issued.request(), issued.handle(), runtime, () -> {});
            var receipt = org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt.decode(wire);
            assertThat(receipt.seal()).isEqualTo(issued.allocation().seal());
            assertThat(receipt.parentRevision()).isEqualTo(issued.allocation().parentRevision());
            assertThat(receipt.fixed()).isEqualTo(issued.accepted() instanceof OriginalSdkWriteAdmission.PaimonFixed);
            return wire;
        }
    }

    private static void verifyEmptyAppendCohort(DataSource db, Catalog catalog, UUID table,
            JdbcQueryStateJournal journal, OriginalCatalogEndpoint endpoint, Path drafts,
            java.util.function.IntSupplier providerRequests, boolean dispatch) throws Exception {
        var plan = catalog.planAppend("tenant", table);
        var owner = owner(db);
        var retained = new JdbcPaimonRetainedPublications(db);
        var issuer = new Issuer(db, journal, catalog, dispatch);
        var workers = dispatch ? issuer.issueCohort(plan, owner, 2)
                : List.of(issuer.issue(plan, owner, 0), issuer.issue(plan, owner, 1));
        var fragments = new ArrayList<byte[]>();
        for (var issued : workers) {
            fragments.add(emptyAppendReceipt(issued, endpoint, retained, drafts));
            finish(journal, owner, issued, "FINISHED");
        }
        record(db, plan, owner, fragments);
        int before = providerRequests.getAsInt();
        catalog.finishEmptyAppend(owner, table);
        assertThat(providerRequests.getAsInt()).isEqualTo(before);
        var terminal = new JdbcWriteCommitJournal(db).getEntry(owner.executionId()).orElseThrow();
        assertThat(terminal.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(terminal.publication()).isNull();
        var current = catalog.planAppend("tenant", table);
        assertThat(current.snapshot()).isEqualTo(plan.snapshot());
        assertNotAdopted(db, workers.toArray(Issued[]::new));
    }

    private static List<Issued> verifyNoReceiptAttempts(DataSource db, JdbcQueryStateJournal journal,
            Issuer issuer, Planned plan, ExecutionAnchor owner, OriginalCatalogEndpoint endpoint,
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
            var receipt = org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt.decode(sink.finishWithMetadata());
            assertThat(receipt.seal()).isEqualTo(empty.allocation().seal());
        }
        finish(journal, owner, empty, "FINISHED");
        assertThatThrownBy(() -> {
            try (var sink = open(bounded, plan, Optional.empty(), List.of(), location, drafts, 1)) {
                sink.appendPage(new Page(List.of("id"), List.of(TypedRow.builder().putRaw("id", 8L).build())));
                sink.finishWithMetadata();
            }
        }).hasStackTraceContaining("byte budget");
        finish(journal, owner, bounded, "FAILED");
        var stopped = issuer.issue(plan, owner, 6);
        try (var runtime = endpoint.runtime(new JdbcPaimonRetainedPublications(db), drafts)) {
            // Binding is not permission to open a new sink after ordinary cancellation becomes durable.
            assertThatThrownBy(() -> IssuedSdkWorkerTestDriver.produce(stopped.request(), stopped.handle(),
                    runtime, 8L, () -> finish(journal, owner, stopped, "CANCELLED")))
                    .hasStackTraceContaining("active original task issuance");
        }
        assertThat(wire.requests()).hasSize(before);

        // The actual versioned SDK received a successful physical write but omitted its original version
        // acknowledgement. The ordinary uncertain outcome cannot become a finish receipt or a repeat PUT.
        var uncertain = issuer.issue(plan, owner, 5);
        wire.omitPutVersion(true);
        try {
            assertThatThrownBy(() -> produce(uncertain, plan, Optional.empty(), List.of(), location,
                    drafts, 888L)).isInstanceOf(RuntimeException.class);
        } finally {
            wire.omitPutVersion(false);
        }
        finish(journal, owner, uncertain, "FAILED");
        var requests = wire.requests().subList(before, wire.requests().size());
        assertThat(requests.stream().filter(r -> "PUT".equals(r.method())).toList()).hasSize(1);
        assertThat(requests).noneMatch(r -> "DELETE".equals(r.method()));
        assertNotAdopted(db, cancelled, empty, bounded, stopped, uncertain);
        return List.of(cancelled, empty, bounded, stopped, uncertain);
    }

    private record SelectedFirst(PaimonRetainedPublication publication, SnapshotPinOwner owner,
            PaimonAcceptedRequest request, List<CatalogObjectMembership.Receipt> members,
            CatalogObjectMembership.ExactReceipt object) {
        private SelectedFirst {
            members = List.copyOf(members);
        }
    }

    private static void verifySecondGeneration(DataSource db, SourceCatalogDeclaration declaration,
            ObjectLocation location, Path drafts, JdbcQueryStateJournal journal, OriginalCatalogEndpoint endpoint,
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
        var issuer = new Issuer(db, journal, restarted, dispatch);
        verifyNeverEnteredRoot(db, journal, issuer, secondPlan, first);
        verifyMissingTaskRoot(db, journal, issuer, secondPlan, selected, location, drafts, wire, endpoint);
        var second = issuer.issue(secondPlan, secondOwner, 0);
        var retained = new JdbcPaimonRetainedPublications(db);
        var taskParent = retained.taskParent(second.admission());
        var taskMembers = retained.taskMembers(second.admission(), 0, 256);
        assertThat(taskParent).isEqualTo(firstRequest);
        assertThat(taskParent.hashCode()).isEqualTo(firstRequest.hashCode());
        assertThat(taskParent.original().requestWire()).containsExactly(firstRequest.original().requestWire());
        assertThat(taskMembers).containsExactlyElementsOf(firstMembers);
        byte[] next = produceRuntime(second, endpoint, retained, drafts, 202, false);
        finish(journal, secondOwner, second, "FINISHED");
        // Logical finish and even a genuine JVM writer exit are not a full Native task-drain receipt.
        assertHeld(db, second, false);
        assertThatThrownBy(() -> retained.taskParent(second.admission())).hasMessageContaining("active original task");
        assertUndrainedCannotArchive(db, second);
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
        return PaimonAuthoritativeCatalogFactory.create(db, ignored -> {
            throw new AssertionError("Literal test catalog needs no secret resolution");
        }, new JdbcCurrentModelAuthority(),
                BundledPaimonTestFormat.load(PaimonIssuedWorkerIntegrationTest.class.getClassLoader()),
                new org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory()
                        .create(Optional.of(db)).control()).orElseThrow();
    }

    @ParameterizedTest
    @CsvSource({"S3", "OSS"})
    @Timeout(360)
    void fixedPrimaryKeyOriginalWorkerInsertsAcrossAcceptedGenerations(StorageType provider) throws Exception {
        exercisePrimaryKey(MigratedPostgres.createCoLocatedWithShuffle("fixed-primary-key"), directory, provider);
    }

    static void exercisePrimaryKey(DataSource db, Path scratch, StorageType provider) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        new org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore(db).addGrant(
                org.pangrova.security.api.policy.PrivilegeGrant.of(
                        "writer", Privilege.DELETE, "TABLE", "lake", "db", "docs", null));
        new org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore(db).addGrant(
                org.pangrova.security.api.policy.PrivilegeGrant.of(
                        "writer", Privilege.UPDATE, "TABLE", "lake", "db", "docs", null));
        if (provider == StorageType.S3) {
            S3SdkWireFixture.exercise(scratch, "session-test", fixture -> {
                var properties = Map.of("warehouse", "s3://session-test/wh",
                        "native.storage.s3.endpoint", fixture.wire().endpoint(), "native.storage.s3.region", "us-west-1",
                        "native.storage.s3.path-style-access", "true", "native.storage.s3.tls-enabled", "true",
                        "native.storage.s3.access-key", "fixture", "native.storage.s3.secret-key", "fixture");
                primaryKeyGenerations(db, scratch, properties, () -> fixture.wire().requests().size());
            });
        } else {
            OssSdkWireFixture.exerciseDefaultTrust(scratch, "pk-ordinary-wire", fixture -> {
                var properties = Map.of("warehouse", "oss://session-test/wh",
                        "native.storage.oss.endpoint", fixture.wire().endpoint(), "native.storage.oss.region", "cn-hangzhou",
                        "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true",
                        "native.storage.oss.access-key", "fixture", "native.storage.oss.secret-key", "fixture");
                primaryKeyGenerations(db, scratch, properties, () -> fixture.wire().requests().size());
            });
        }
    }

    private static void primaryKeyGenerations(DataSource db, Path scratch, Map<String, String> properties,
            java.util.function.IntSupplier providerRequests) throws Exception {
        var serving = new java.util.HashMap<>(properties);
        serving.put("metastore", "pangrova");
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                serving, "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
        var authority = discover(db);
        var catalog = authority.open(deployment);
        PaimonInitialRegistrationFixture.grantCreate(db);
        var drafts = Files.createDirectory(scratch.resolve("primary-drafts"));
        var binding = org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor);
        var originalRole = new org.pangrova.server.coordinator.bootstrap.PaimonOriginalSdkWriteDeployment(
                (actual, tenant) -> binding.equals(actual) && "tenant".equals(tenant), drafts);
        var original = originalRole.open(authority, db, new JdbcExecutionAnchorStore(db)::current);
        String sql = "CREATE TABLE lake.db.docs (id BIGINT, payload BIGINT, PRIMARY KEY (id) NOT ENFORCED) WITH "
                + "('file.format'='parquet','manifest.merge-min-count'='1000','bucket'='2')";
        try (var statement = new PaimonInitialRegistrationFixture(db, "tenant", sql, true)) {
            assertThat(original.qualifies(descriptor, "tenant")).isTrue();
            original.create(descriptor, statement.context());
        }
        var table = new JdbcPaimonServingCatalog(db, deployment)
                .initial(new SourceTableKey("tenant", new SchemaTableName("db", "docs"))).orElseThrow().root().tableUuid();
        var registry = new org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry(db);
        var worker = registerOriginalReaderWorker(registry);
        var task = new java.util.concurrent.atomic.AtomicReference<TaskRequest>();
        var reads = originalRole.readExchange(original, id -> {
            var selected = task.get();
            return selected != null && selected.getAttempt().getTaskId().equals(id)
                    ? SubmitTaskRequest.from(selected) : null;
        }, id -> WORKER);
        var uninstalledLance = new org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange(
                id -> null, new org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker(), ignored -> {
                    throw new AssertionError("Original Paimon task cannot borrow another format authority");
                });
        var publications = new ArrayList<PaimonRetainedPublication>();
        var owners = new ArrayList<ExecutionAnchor>();
        var pins = new ArrayList<SnapshotPinOwner>();
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16,
                Math.toIntExact(Duration.ofDays(1).toHours()), 1024));
                var endpoint = new OriginalCatalogEndpoint(db);
                var ca = new TestTlsAuthority(scratch);
                var control = new OrdinaryFileCustodyTestTransport(ca, registry, worker, uninstalledLance,
                        Optional.of(reads));
                var emptyRead = PaimonOriginalEmptyReadFixture.capture(db, descriptor)) {
            byte[] priorWire = null;
            // Last two inserts transfer the lease after and before durable SDK prepare respectively.
            for (int round = -1; round <= 8; round++) {
                boolean emptyAppend = round == -1 || round == 6;
                boolean delete = round == 2 || round == 3;
                boolean merge = round == 4 || round == 5;
                boolean empty = emptyAppend || round == 3 || round == 5;
                String mode = merge ? "MERGE" : delete ? "DELETE" : "INSERT";
                var plan = servingMutation(db, descriptor, catalog, table, mode);
                var owner = owner(db);
                if (!empty && round <= 6) {
                    owners.add(owner);
                }
                var issuer = new Issuer(db, journal, catalog, false, (anchor, planned, handle, output) ->
                        original.prepare(anchor, "tenant", descriptor, handle, output));
                var issued = issuer.issue(plan, owner, 0);
                task.set(issued.request());
                var fixed = (OriginalSdkWriteAdmission.PaimonFixed) issued.accepted();
                assertThat(fixed.allocation().requiresExclusiveWriter()).isTrue();
                long start = round * 8L;
                final int generationForRows = round;
                long[][] rows = java.util.stream.LongStream.range(delete ? 4L : start, delete ? 12L : start + 16L)
                        .mapToObj(id -> new long[] {id, id * 10 + (delete ? (id >= 8 ? 1 : 0) : generationForRows)})
                        .toArray(long[][]::new);
                byte[] wire;
                try (var runtime = endpoint.runtime(control.reporter().paimonOriginalReadAccess().orElseThrow(), drafts)) {
                    if (empty) {
                        wire = IssuedSdkWorkerTestDriver.produceKeyPayload(issued.request(), issued.handle(), runtime);
                    } else if (merge) {
                        wire = IssuedSdkWorkerTestDriver.produceKeyPayload(issued.request(), issued.handle(),
                                runtime, new long[][] {{0, 0, 0}, {1, 10, 0}},
                                new long[][] {{2, 222, 1}, {30, 10, 2}, {40, 400, 2}});
                    } else {
                        wire = delete ? IssuedSdkWorkerTestDriver.produceKeyPayload(issued.request(), issued.handle(),
                                runtime, rows) : IssuedSdkWorkerTestDriver.produceKeyPayload(issued.request(),
                                issued.handle(), runtime, rows, rows);
                    }
                }
                original.verifySelectedWriteReceipt(descriptor, "tenant", issued.handle(), issued.request(),
                        new org.pangrova.protocol.rest.data.WriteResultDescriptor(wire, List.of()));
                if (priorWire != null) {
                    var stale = new org.pangrova.protocol.rest.data.WriteResultDescriptor(priorWire, List.of());
                    assertThatThrownBy(() -> original.verifySelectedWriteReceipt(descriptor, "tenant",
                            issued.handle(), issued.request(), stale)).isInstanceOf(IllegalArgumentException.class);
                }
                priorWire = wire;
                var receipt = emptyAppend ? null
                        : org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt.decode(wire);
                if (emptyAppend) {
                    var zero = org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt.decode(wire);
                    assertThat(zero.fixed()).isTrue();
                    assertThat(zero.seal()).isEqualTo(issued.allocation().seal());
                } else {
                    receipt.requireAllocation(fixed.allocation());
                    assertThat(receipt.mode()).isEqualTo(merge
                        ? PaimonFixedWriteMode.PRIMARY_KEY_MERGE
                        : delete ? PaimonFixedWriteMode.PRIMARY_KEY_DELETE
                        : PaimonFixedWriteMode.PRIMARY_KEY_INSERT);
                    assertThat(receipt.results().stream().mapToLong(b -> b.primaryKeyEffect().inputRows()).sum())
                            .isEqualTo(empty ? 0L : merge ? 5L : delete ? 8L : 32L);
                    assertThat(receipt.results().stream().mapToLong(b -> b.primaryKeyEffect().logicalRows()).sum())
                            .isEqualTo(empty ? 0L : merge ? 5L : delete ? 8L : 16L);
                    final int generation = round;
                    assertThat(receipt.results()).allMatch(b -> generation == 0
                            ? b.primaryKeyEffect().priorMaxSequence() == -1 : b.primaryKeyEffect().priorMaxSequence() >= 0);
                }
                finish(journal, owner, issued, "FINISHED");
                record(db, plan, owner, List.of(wire), issued.handle().writeMode());
                var intent = new JdbcWriteCommitJournal(db).getEntry(owner.executionId()).orElseThrow();
                int beforeCommit = providerRequests.getAsInt();
                if (emptyAppend) {
                    recoverEmptyAppend(db, original, descriptor, catalog, table, providerRequests,
                            owner, issued, intent, round < 0 ? 0L : 4L);
                    continue;
                }
                if (round > 6) {
                    if (round == 7) {
                        interruptPublication(db, () -> original.commit(owner, descriptor, issued.handle(), intent));
                    }
                    var anchors = new JdbcExecutionAnchorStore(db);
                    var unrelated = anchors.tryAcquire(UUID.randomUUID().toString(), "unrelated",
                            UUID.randomUUID().toString(), Duration.ofMinutes(2)).orElseThrow();
                    try {
                        var misrouted = originalRole.open(discover(db), db,
                                ignored -> anchors.current(unrelated.executionId()));
                        int beforeLookup = providerRequests.getAsInt();
                        assertThat(misrouted.recover(descriptor, issued.handle(), intent, unrelated.fencingToken()))
                                .isEqualTo(org.pangrova.coordinator.enums.WriteRecoveryOutcome.DEFERRED);
                        assertThat(providerRequests.getAsInt()).isEqualTo(beforeLookup);
                    } finally {
                        assertThat(anchors.release(unrelated)).isTrue();
                    }
                    recoverNonemptyAppend(db, originalRole.open(discover(db), db, anchors::current),
                            descriptor, catalog, table,
                            providerRequests, owner, issued, intent, plan, round == 7);
                    continue;
                }
                var committed = original.commit(owner, descriptor, issued.handle(), intent);
                assertThat(committed.rowsWritten()).isEqualTo(empty ? 0L : merge ? 5L : delete ? 8L : 16L);
                if (empty) {
                    assertThat(committed.affectedRows()).isEqualTo(0L);
                } else if (delete) {
                    assertThat(committed.affectedRows()).isEqualTo(8L);
                } else {
                    assertThat(committed.affectedRows()).isNull();
                }
                assertThat(original.recover(descriptor, issued.handle(), intent, owner.fencingToken()))
                        .isEqualTo(org.pangrova.coordinator.enums.WriteRecoveryOutcome.COMMITTED);
                if (empty) {
                    assertThat(receipt.emptyMutation()).isTrue();
                    assertThat(providerRequests.getAsInt()).isEqualTo(beforeCommit);
                    var terminal = new JdbcWriteCommitJournal(db).getEntry(owner.executionId()).orElseThrow();
                    assertThat(terminal.state()).isEqualTo(WriteCommitState.COMMITTED);
                    assertThat(terminal.publication()).isNull();
                    assertThat(catalog.planAppend("tenant", table).snapshot()).isEqualTo(merge ? 4L : 3L);
                    continue;
                }
                var published = catalog.replay(owner, table);
                assertThat(published.snapshot()).isEqualTo(merge ? 4L : round + 1L);
                if (round == 0) emptyRead.verifyAfterFirstAppend();
                publications.add(published);
                catalog = discover(db).open(deployment);
                assertThat(catalog.replay(owner, table)).isEqualTo(published);
                var pin = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "fixed-primary-key-" + round);
                catalog.pin(published, pin);
                pins.add(pin);
            }
        }
        int requests = providerRequests.getAsInt();
        for (int i = 0; i < publications.size(); i++) {
            assertThat(catalog.appendIssued(owners.get(i), table, drafts)).isEqualTo(publications.get(i));
        }
        assertThat(providerRequests.getAsInt()).isEqualTo(requests);
        for (int i = 0; i < publications.size(); i++) {
            var values = new java.util.TreeMap<Long, Long>();
            catalog.read(publications.get(i).reference(), pins.get(i), row ->
                    values.put(row.getLong("id"), row.getLong("payload")));
            var expected = new java.util.TreeMap<Long, Long>();
            for (long id = 0; id < (i == 0 ? 16L : 24L); id++) {
                if (i >= 2 && id >= 4L && id < 12L) continue;
                expected.put(id, id * 10 + (i > 0 && id >= 8L ? 1 : 0));
            }
            if (i == 3) {
                expected.remove(0L);
                expected.remove(1L);
                expected.put(2L, 222L);
                expected.put(30L, 10L);
                expected.put(40L, 400L);
            }
            assertThat(values).containsExactlyEntriesOf(expected);
            catalog.revoke(publications.get(i), pins.get(i));
        }
        try (var remaining = Files.list(drafts)) {
            assertThat(remaining).isEmpty();
        }
    }

    /** Reject the first catalog CAS, after the independent SDK preparation transaction has committed. */
    private static void interruptPublication(DataSource db, Runnable publish) throws Exception {
        try (var connection = db.getConnection(); var sql = connection.createStatement()) {
            sql.execute("CREATE FUNCTION reject_publication() RETURNS trigger LANGUAGE plpgsql AS $$ "
                    + "BEGIN RAISE EXCEPTION 'fixture interrupted publication'; END; $$");
            sql.execute("CREATE TRIGGER reject_publication BEFORE INSERT ON paimon_catalog_publications "
                    + "FOR EACH ROW EXECUTE FUNCTION reject_publication()");
            try {
                assertThatThrownBy(publish::run).hasStackTraceContaining("fixture interrupted publication");
            } finally {
                sql.execute("DROP TRIGGER reject_publication ON paimon_catalog_publications");
                sql.execute("DROP FUNCTION reject_publication()");
            }
        }
    }

    private static void recoverNonemptyAppend(DataSource db,
            org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime restarted, CatalogDescriptor descriptor,
            Catalog catalog, UUID table, java.util.function.IntSupplier providerRequests, ExecutionAnchor owner,
            Issued issued, WriteCommitEntry intent, Planned plan, boolean sealed) throws Exception {
        var journal = new JdbcWriteCommitJournal(db);
        assertThat(journal.getEntry(owner.executionId()).orElseThrow().state()).isEqualTo(WriteCommitState.PENDING);
        byte[] request = preparedWire(db, intent);
        if (sealed) assertThat(request).isNotEmpty();
        else assertThat(request).isNull();
        var anchors = new JdbcExecutionAnchorStore(db);
        assertThat(anchors.yield(owner)).isTrue();
        var recovery = anchors.claimExpired("recovery", UUID.randomUUID().toString(), Duration.ofMinutes(2), 16)
                .stream().filter(value -> value.executionId().equals(owner.executionId())).findFirst().orElseThrow();
        assertThat(recovery.fencingToken()).isGreaterThan(owner.fencingToken());
        int before = providerRequests.getAsInt();
        assertThat(restarted.recover(descriptor, issued.handle(), intent, owner.fencingToken()))
                .isEqualTo(org.pangrova.coordinator.enums.WriteRecoveryOutcome.DEFERRED);
        if (sealed) {
            var other = pending(plan, owner, intent.fragments(), "INSERT", "different-principal");
            assertThatThrownBy(() -> restarted.recover(descriptor, issued.handle(), other, recovery.fencingToken()))
                    .isInstanceOf(SecurityException.class).hasMessageContaining("sealed write intent");
        }
        assertThat(journal.getEntry(owner.executionId()).orElseThrow().state()).isEqualTo(WriteCommitState.PENDING);
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThat(restarted.recover(descriptor, issued.handle(), intent, recovery.fencingToken()))
                    .isEqualTo(sealed ? org.pangrova.coordinator.enums.WriteRecoveryOutcome.COMMITTED
                            : org.pangrova.coordinator.enums.WriteRecoveryOutcome.DEFERRED);
        }
        var terminal = journal.getEntry(owner.executionId()).orElseThrow();
        assertThat(terminal.state()).isEqualTo(sealed ? WriteCommitState.COMMITTED : WriteCommitState.PENDING);
        assertThat(terminal.commitFingerprint()).isEqualTo(intent.commitFingerprint());
        assertThat(terminal.executionFencingToken()).isEqualTo(owner.fencingToken());
        assertThat(preparedWire(db, intent)).isEqualTo(request);
        if (sealed) {
            assertThat(terminal.publication().publishedVersion()).isEqualTo(plan.snapshot() + 1);
            assertThat(catalog.replay(recovery, table).snapshot()).isEqualTo(plan.snapshot() + 1);
        } else {
            assertThat(terminal.publication()).isNull();
        }
        assertThat(providerRequests.getAsInt()).isEqualTo(before);
        assertThat(catalog.planAppend("tenant", table).snapshot()).isEqualTo(plan.snapshot() + (sealed ? 1 : 0));
    }

    private static byte[] preparedWire(DataSource db, WriteCommitEntry intent) throws Exception {
        try (var connection = db.getConnection(); var read = connection.prepareStatement(
                "SELECT p.request_wire FROM paimon_catalog_preparations p "
                        + "JOIN paimon_catalog_membership_seals USING(fingerprint) WHERE fingerprint=?")) {
            read.setString(1, intent.commitFingerprint());
            try (var row = read.executeQuery()) {
                return row.next() ? row.getBytes(1) : null;
            }
        }
    }

    private static void recoverEmptyAppend(DataSource db,
            org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime original, CatalogDescriptor descriptor,
            Catalog catalog, UUID table, java.util.function.IntSupplier providerRequests, ExecutionAnchor owner,
            Issued issued, WriteCommitEntry intent, long expectedSnapshot) throws Exception {
        int before = providerRequests.getAsInt();
        var anchors = new JdbcExecutionAnchorStore(db);
        assertThat(anchors.yield(owner)).isTrue();
        var recovery = anchors.claimExpired("recovery", UUID.randomUUID().toString(), Duration.ofMinutes(2), 16)
                .stream().filter(value -> value.executionId().equals(owner.executionId())).findFirst().orElseThrow();
        assertThat(recovery.fencingToken()).isGreaterThan(owner.fencingToken());
        assertThat(original.recover(descriptor, issued.handle(), intent, recovery.fencingToken()))
                .isEqualTo(org.pangrova.coordinator.enums.WriteRecoveryOutcome.COMMITTED);
        assertThat(original.recover(descriptor, issued.handle(), intent, recovery.fencingToken()))
                .isEqualTo(org.pangrova.coordinator.enums.WriteRecoveryOutcome.COMMITTED);
        assertThat(providerRequests.getAsInt()).isEqualTo(before);
        var terminal = new JdbcWriteCommitJournal(db).getEntry(owner.executionId()).orElseThrow();
        assertThat(terminal.state()).isEqualTo(WriteCommitState.COMMITTED);
        assertThat(terminal.publication()).isNull();
        assertThat(catalog.planAppend("tenant", table).snapshot()).isEqualTo(expectedSnapshot);
        assertNotAdopted(db, issued);
    }

    private static org.pangrova.coordination.api.membership.WorkerRegistrationIdentity registerOriginalReaderWorker(
            org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry registry) {
        var worker = new org.pangrova.coordination.api.membership.WorkerRegistrationIdentity(WORKER,
                Issuer.IDENTITY.admissionDomainId(), Issuer.IDENTITY.incarnationId());
        long now = System.currentTimeMillis();
        registry.register(new org.pangrova.coordination.api.membership.WorkerSnapshot(WORKER, "localhost",
                8081, 8082, 2, null, List.of(), "NONE", 0, 0, 1024L * 1024 * 1024,
                now, now, 8083, null, java.util.Base64.getEncoder().encodeToString(ActualNativeCatalogue.bytes()),
                worker.admissionDomainId(), worker.incarnationId()));
        return worker;
    }

    private record FixedPublished(PaimonRetainedPublication publication, SourceCatalogDeclaration declaration) {}

    private static FixedPublished verifyFixedStorage(DataSource db, Path scratch, Map<String, String> properties,
            java.util.function.IntSupplier providerRequests, boolean dispatch, int successorTasks)
            throws Exception {
        var serving = new java.util.HashMap<>(properties);
        serving.put("metastore", "pangrova");
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                serving, "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
        var catalog = discover(db).open(deployment);
        PaimonInitialRegistrationFixture.grantCreate(db);
        var created = PaimonInitialRegistrationFixture.create(db, catalog, "tenant",
                "CREATE TABLE lake.db.docs (id BIGINT) WITH "
                        + "('file.format'='parquet','manifest.merge-min-count'='1000','bucket'='2','bucket-key'='id')");
        var drafts = Files.createDirectory(scratch.resolve("fixed-drafts"));
        PaimonRetainedPublication latest;
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16,
                Math.toIntExact(Duration.ofDays(1).toHours()), 1024));
                var endpoint = new OriginalCatalogEndpoint(db)) {
            latest = fixedGenerations(db, created.root().tableUuid(), catalog, journal, endpoint, drafts,
                    providerRequests, dispatch, descriptor, successorTasks);
        }
        try (var remaining = Files.list(drafts)) {
            assertThat(remaining).isEmpty();
        }
        return new FixedPublished(latest, new SourceCatalogDeclaration(deployment, "paimon", descriptor.properties(),
                descriptor.allowedTenants()));
    }

    /** Actual SQL registration, durable original issuance, real Arrow page sessions, exact SDK publication/reads. */
    private static PaimonRetainedPublication fixedGenerations(DataSource db, UUID table, Catalog catalog,
            JdbcQueryStateJournal journal,
            OriginalCatalogEndpoint endpoint, Path drafts,
            java.util.function.IntSupplier providerRequests, boolean dispatch, CatalogDescriptor descriptor,
            int successorTasks) throws Exception {
        var retained = new JdbcPaimonRetainedPublications(db);
        var owners = new ArrayList<ExecutionAnchor>();
        var versions = new ArrayList<PaimonRetainedPublication>();
        var pins = new ArrayList<SnapshotPinOwner>();
        verifyEmptyAppendCohort(db, catalog, table, journal, endpoint, drafts, providerRequests, dispatch);
        for (int round = 0; round < 2; round++) {
            // The first empty head has no serving table. Once published, ordinary connector planning
            // must supply the very same handle through journaling, issuance, SDK writes and retained reopen.
            var plan = round == 0 ? catalog.planAppend("tenant", table) : servingAppend(db, descriptor, catalog, table);
            var owner = owner(db);
            // Bootstrap uses one physical task. Multiple successor tasks may write overlapping
            // buckets. A bucket identifies data layout, not the unique winner of an APPEND.
            var issuer = new Issuer(db, journal, catalog, dispatch);
            int partitions = round == 0 ? 1 : successorTasks;
            var fragments = new ArrayList<byte[]>();
            var cohort = dispatch ? issuer.issueCohort(plan, owner, partitions + 1) : List.<Issued>of();
            for (int part = 0; part < partitions; part++) {
                var issued = dispatch ? cohort.get(part) : issuer.issue(plan, owner, part);
                // Multiple successor tasks deliberately repeat IDs: APPEND must preserve duplicates.
                // Neither the winner set nor SDK data files can be deduped by bucket.
                fragments.add(fixedReceipt(issued, endpoint, retained, drafts, round * 16L, 16));
                finish(journal, owner, issued, "FINISHED");
            }
            var empty = dispatch ? cohort.get(partitions) : issuer.issue(plan, owner, partitions);
            fragments.add(emptyAppendReceipt(empty, endpoint, retained, drafts));
            finish(journal, owner, empty, "FINISHED");
            record(db, plan, owner, fragments);
            var published = catalog.appendIssued(owner, table, drafts);
            assertNotAdopted(db, empty);
            assertThat(published.snapshot()).isEqualTo(round + 1L);
            owners.add(owner);
            assertThat(catalog.replay(owner, table)).isEqualTo(published);
            var pin = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "fixed-original-" + round);
            catalog.pin(published, pin);
            versions.add(published);
            pins.add(pin);
            catalog = discover(db).open(plan.root().deployment());
        }
        verifyEmptyAppendCohort(db, catalog, table, journal, endpoint, drafts, providerRequests, dispatch);
        // Re-enter after a coordinator restart and a later publication. Do not create SDK drafts
        // or ask storage what is current: the original durable decision is the only result.
        int requestsBeforeReplay = providerRequests.getAsInt();
        for (int i = 0; i < versions.size(); i++) {
            assertThat(catalog.appendIssued(owners.get(i), table, drafts)).isEqualTo(versions.get(i));
        }
        assertThat(providerRequests.getAsInt()).isEqualTo(requestsBeforeReplay);
        for (int i = 0; i < versions.size(); i++) {
            var values = new ArrayList<Long>();
            catalog.read(versions.get(i).reference(), pins.get(i), row -> values.add(row.getLong("id")));
            var expected = new ArrayList<>(java.util.stream.LongStream.range(0, 16).boxed().toList());
            if (i > 0) {
                var appended = java.util.stream.LongStream.range(16, 32).boxed().toList();
                for (int task = 0; task < successorTasks; task++) expected.addAll(appended);
            }
            assertThat(values).containsExactlyInAnyOrderElementsOf(expected);
            catalog.revoke(versions.get(i), pins.get(i));
        }
        return versions.get(versions.size() - 1);
    }

    private static Planned servingAppend(DataSource db, CatalogDescriptor descriptor, Catalog catalog, UUID table) {
        return servingMutation(db, descriptor, catalog, table, "INSERT");
    }

    private static Planned servingMutation(DataSource db, CatalogDescriptor descriptor, Catalog catalog, UUID table,
            String mode) {
        var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        var models = new JdbcCurrentModelAuthority();
        var controls = new org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority(
                new org.pangrova.metadata.security.MetadataTableControlPolicyProjections());
        var host = new org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog(db, deployment,
                ignored -> { throw new AssertionError("Planning cannot dispatch"); },
                new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence(),
                models, controls);
        var factory = new org.pangrova.connector.paimon.PaimonConnectorFactory();
        var connector = factory.create(descriptor.name(), descriptor.properties(),
                new org.pangrova.connector.api.plugin.ConnectorContext() {
                    @Override public Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog>
                            managedSourceCatalog() { return Optional.of(host); }
                    @Override public Optional<org.pangrova.connector.api.metadata.NativeDatasetControlPlane>
                            nativeDatasetControlPlane() { return Optional.empty(); }
                });
        try {
            var session = new org.pangrova.worker.connector.session.TaskConnectorSession("tenant", "alice", Set.of(),
                    org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setTaskId("plan-original")
                            .setQueryOrJobId(UUID.randomUUID().toString()).build(), descriptor.name(), Map.of());
            var metadata = connector.getMetadata(session);
            var name = new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "docs");
            var target = metadata.getTableHandle(session, name);
            assertThat(target).isNotNull();
            assertThat(metadata.getTableCapabilities(session, target).supportsWrite()).isFalse();
            var handle = switch (mode) {
                case "DELETE" -> metadata.beginDelete(session, target);
                case "MERGE" -> metadata.beginMerge(session, target);
                default -> metadata.beginInsert(session, target);
            };
            var wire = org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory.create(
                    new org.pangrova.metadata.connector.ConnectorCatalogHandle(descriptor, connector), handle);
            var plan = catalog.bindAppend("tenant", table, wire);
            assertThat(plan.outputWire()).containsExactly(wire.toByteArray());
            assertThat(plan.snapshot()).isEqualTo(handle.writeBaseSnapshotId().orElse(0));
            return plan;
        } finally {
            connector.shutdown();
        }
    }

    private static byte[] fixedReceipt(Issued issued, OriginalCatalogEndpoint endpoint,
            JdbcPaimonRetainedPublications retained, Path drafts, long start, int count) throws Exception {
        var fixed = (OriginalSdkWriteAdmission.PaimonFixed) issued.accepted();
        assertThat(fixed.allocation().uris()).hasSize(4);
        long middle = start + count / 2;
        Long[] first = java.util.stream.LongStream.range(start, middle).boxed().toArray(Long[]::new);
        Long[] second = java.util.stream.LongStream.range(middle, start + count).boxed().toArray(Long[]::new);
        try (var runtime = endpoint.runtime(retained, drafts)) {
            byte[] result = IssuedSdkWorkerTestDriver.produceBatches(issued.request(), issued.handle(), runtime,
                    () -> {}, first, second);
            var receipt = org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt.decode(result);
            receipt.requireAllocation(fixed.allocation());
            assertThat(receipt.results()).extracting(
                    org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt.Bucket::bucket).containsExactly(0, 1);
            return result;
        }
    }

    private record Issued(UUID event, TaskRequest request, OriginalSdkWriteAdmission.PaimonAppend accepted,
            PaimonOutputTableHandle handle, PaimonIssuedPageSink.Permit permit) {
        PaimonIssuedWrite allocation() { return accepted.original(); }
        OriginalSdkWriteAdmission.Paimon admission() { return (OriginalSdkWriteAdmission.Paimon) accepted; }
    }

    /** An older private producer's independent retained pin cannot replace the original task's durable root. */
    private static void verifyMissingTaskRoot(DataSource db, JdbcQueryStateJournal journal, Issuer issuer,
            Planned plan, SelectedFirst retained, ObjectLocation location, Path drafts,
            OssVersionedObjectFixture wire, OriginalCatalogEndpoint endpoint) throws Exception {
        var owner = owner(db);
        var missing = issuer.issueWithoutTaskRoot(plan, owner);
        assertThatThrownBy(() -> new JdbcPaimonRetainedPublications(db).taskParent(missing.admission()))
                .hasMessageContaining("active original task");
        int beforeRuntime = wire.requests().size();
        try (var runtime = endpoint.runtime(new JdbcPaimonRetainedPublications(db), drafts)) {
            assertThatThrownBy(() -> runtime.bindTask(missing.allocation().taskId(), missing.request()))
                    .hasMessageContaining("active original task root");
            assertThatThrownBy(() -> runtime.resolve(missing.allocation().taskId()))
                    .hasMessageContaining("not found");
        }
        assertThat(wire.requests()).hasSize(beforeRuntime);
        // The actual parent remains protected by the existing independent V180 test pin. The legacy
        // private fixture produces genuine SDK bytes, but may not claim that another owner's pin was its task root.
        byte[] receipt = produce(missing, plan, Optional.of(retained.request()),
                retained.members(), location, drafts, 303);
        finish(journal, owner, missing, "FINISHED");
        record(db, plan, owner, List.of(receipt));
        int before = wire.requests().size();
        assertThatThrownBy(() -> issuer.catalog().appendIssued(owner, plan.root().tableUuid(), drafts))
                .hasMessageContaining("no exact retained parent root");
        assertThat(wire.requests()).hasSize(before);
        assertNotAdopted(db, missing);
    }

    /** The actual Worker admission registry proves a never-entered owner exited; no Native receipt is fabricated. */
    private static void verifyNeverEnteredRoot(DataSource db, JdbcQueryStateJournal journal, Issuer issuer,
            Planned plan, PaimonRetainedPublication parent) throws Exception {
        var owner = owner(db);
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var issued = issuer.issueNeverEntered(plan, owner, manager.workerExecutionIdentity());
            var retained = new JdbcPaimonRetainedPublications(db);
            assertThat(retained.taskParent(issued.admission()).accepted()).isEqualTo(parent);
            assertHeld(db, issued, false);
            assertUndrainedCannotArchive(db, issued);
            var report = manager.sealAdmission(issued.allocation().seal()).orElseThrow();
            var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report);
            assertThat(compact.getExecutionDrainState()).isEqualTo(
                    org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER);
            String attempt = Sha256Digests.sha256Hex(issued.request().getAttempt().toByteArray());
            journal.retainJoinedTaskDrain(owner.executionId(), issued.allocation().taskId(), owner.ownerIncarnation(),
                    owner.fencingToken(), attempt, compact.toByteArray());
            assertHeld(db, issued, true);
            assertThatThrownBy(() -> retained.taskMembers(issued.admission(), 0, 256))
                    .hasMessageContaining("active original task");
            assertThat(new JdbcExecutionAnchorStore(db).releaseLocallyDrainedQuery(owner)).isTrue();
            try (var c = db.getConnection(); var query = c.prepareStatement(
                    "SELECT execution_drained_at IS NOT NULL FROM managed_source_task_read_roots WHERE issuance_event_id=?")) {
                query.setObject(1, issued.event());
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getBoolean(1)).isTrue();
                    assertThat(rows.next()).isFalse();
                }
            }
            journal.purgeQuery(owner.executionId());
            assertArchived(db, issued);
        }
    }

    private static void assertHeld(DataSource db, Issued issued, boolean drained) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT source_format, paimon_fingerprint, drained_at IS NOT NULL, execution_drained_at IS NULL,
                       lance_fingerprint IS NULL
                FROM managed_source_task_read_roots WHERE issuance_event_id=?
                """)) {
            query.setObject(1, issued.event());
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("PAIMON");
                assertThat(rows.getString(2)).isEqualTo(issued.admission().selection().parent().orElseThrow().fingerprint());
                assertThat(rows.getBoolean(3)).isEqualTo(drained);
                assertThat(rows.getBoolean(4)).isTrue();
                assertThat(rows.getBoolean(5)).isTrue();
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void assertUndrainedCannotArchive(DataSource db, Issued issued) {
        assertThatThrownBy(() -> {
            try (var c = db.getConnection(); var remove = c.prepareStatement(
                    "DELETE FROM task_state_journal WHERE event_id=?")) {
                remove.setObject(1, issued.event());
                remove.executeUpdate();
            }
        }).hasMessageContaining("physical drain");
    }

    @FunctionalInterface
    private interface OriginalPlan {
        org.pangrova.execution.authority.OriginalSdkWritePlan apply(ExecutionAnchor owner, Planned plan,
                PaimonOutputTableHandle handle, WriteOutputBinding output);
    }

    private record Issuer(DataSource db, JdbcQueryStateJournal journal, Catalog catalog, boolean dispatch,
            OriginalPlan originalPlan) {
        Issuer(DataSource db, JdbcQueryStateJournal journal, Catalog catalog, boolean dispatch) {
            this(db, journal, catalog, dispatch, (owner, plan, handle, output) -> catalog.dispatchPlan(owner, plan));
        }

        private static final org.pangrova.protocol.execution.identity.WorkerExecutionIdentity IDENTITY =
                new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");

        Issued issue(Planned plan, ExecutionAnchor owner, int part) throws Exception {
            return issue(plan, owner, part, dispatch, IDENTITY, true);
        }

        Issued issueNeverEntered(Planned plan, ExecutionAnchor owner,
                org.pangrova.protocol.execution.identity.WorkerExecutionIdentity identity) throws Exception {
            return issue(plan, owner, 0, false, identity, true);
        }

        Issued issueWithoutTaskRoot(Planned plan, ExecutionAnchor owner) throws Exception {
            return issue(plan, owner, 0, false, IDENTITY, false);
        }

        private Issued issue(Planned plan, ExecutionAnchor owner, int part, boolean useDispatch,
                org.pangrova.protocol.execution.identity.WorkerExecutionIdentity identity, boolean retainRoot)
                throws Exception {
            var seed = seed(plan, owner, part);
            var output = seed.request().getExecutionOptions().getWrite().getOutputBinding().getConnector()
                    .getOutputHandle();
            var handle = seed.handle();
            if (useDispatch) return throughDispatcher(List.of(seed), plan, owner).get(0);
            var request = seed.request().toBuilder().setAttempt(seed.request().getAttempt().toBuilder()
                    .setWorkerExecutionIdentity(identity.toProto())).build();
            String task = request.getAttempt().getTaskId();
            // Independent projection/SDK regression, with no invented capability inventory.
            var dispatchPlan = originalPlan.apply(owner, plan, handle,
                    request.getExecutionOptions().getWrite().getOutputBinding());
            var write = request.getExecutionOptions().getWrite();
            var config = new org.pangrova.protocol.rest.config.WriteConfig(write.getTargetTable(),
                    write.getWriteMode(), java.util.List.of(), "parquet", 0,
                    java.util.Base64.getEncoder().encodeToString(plan.outputWire()));
            dispatchPlan.requireWrite(config);
            assertThatThrownBy(() -> dispatchPlan.requireWrite(null)).hasMessageContaining("SQL write config");
            var differentOwner = request.getAttempt().getExecutionOwner().toBuilder()
                    .setFencingToken(owner.fencingToken() + 1);
            var changedOwner = request.toBuilder().setAttempt(request.getAttempt().toBuilder()
                    .setExecutionOwner(differentOwner)).build();
            assertThatThrownBy(() -> dispatchPlan.allocate(changedOwner))
                    .hasMessageContaining("planned owner or output");
            var changed = request.toBuilder().setExecutionOptions(request.getExecutionOptions().toBuilder()
                    .setWrite(write.toBuilder().clearOutputBinding())).build();
            assertThatThrownBy(() -> dispatchPlan.allocate(changed)).hasMessageContaining("planned owner or output");
            var admission = (OriginalSdkWriteAdmission.PaimonAppend) dispatchPlan.allocate(request);
            var allocation = admission.original();
            assertThat(handle.authoritativeAppend()).contains(admission.selection());
            var codec = new PaimonOutputHandleCodec();
            assertThat(output.getCodecVersion()).isEqualTo(7);
            assertThat(codec.serialize(handle)).containsExactly(output.getPayload().toByteArray());
            assertThatThrownBy(() -> codec.deserialize(5, output.getPayload().toByteArray()))
                    .hasMessageContaining("Unsupported Paimon output handle version");
            assertThatThrownBy(() -> handle.withBaseSnapshotId(handle.baseSnapshotId() + 1))
                    .hasMessageContaining("cannot change its exact parent");
            // A distinct, earlier/later normal dispatch deadline changes its original NETWORK seal.
            var otherRequest = request.toBuilder().setDeadlineEpochMs(request.getDeadlineEpochMs() - 1).build();
            assertThatThrownBy(() -> TaskPhysicalWriteInventory.projectSdk(otherRequest, allocation))
                    .hasMessageContaining("exact issued task");
            var physical = TaskPhysicalWriteInventory.projectSdk(request, admission.allocation());
            var context = TaskJournalEventContext.create(request.getAttempt(), 0, System.currentTimeMillis());
            var reads = retainRoot ? TaskPhysicalWriteInventory.projectSdkReadRoots(request, admission, null) : null;
            var drain = new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(request.getAttempt().toByteArray()), false);
            var issuance = new TaskIssuance("localhost", 8081, owner.ownerIncarnation(), owner.fencingToken(),
                    allocation.seal().toByteArray(), physical, reads, drain);
            journal.appendTaskIssuancesSync(List.of(new TaskStateEvent(context, owner.executionId(), task, WORKER,
                    "SCHEDULED", 1, 0, issuance)));
            return new Issued(context.eventId(), request, admission, handle, new PaimonIssuedPageSink.Permit(allocation));
        }

        private record PlannedTask(TaskRequest request, PaimonOutputTableHandle handle) {}

        private static PlannedTask seed(Planned plan, ExecutionAnchor owner, int part) throws Exception {
            var binding = WriteOutputBinding.parseFrom(plan.outputWire());
            var output = binding.getConnector().getOutputHandle();
            var handle = (PaimonOutputTableHandle) new PaimonOutputHandleCodec().deserialize(output.getCodecVersion(),
                    output.getPayload().toByteArray());
            return new PlannedTask(seedRequest(binding, plan, owner, part), handle);
        }

        private List<Issued> issueCohort(Planned plan, ExecutionAnchor owner, int count) throws Exception {
            var seeds = new ArrayList<PlannedTask>();
            for (int i = 0; i < count; i++) seeds.add(seed(plan, owner, i));
            return throughDispatcher(seeds, plan, owner);
        }

        private List<Issued> throughDispatcher(List<PlannedTask> seeds, Planned plan, ExecutionAnchor owner)
                throws Exception {
            // This test deliberately uses only the original current Native exporter, never a synthetic inventory.
            var worker = new WorkerInfo(WORKER, "localhost", 8081, 8080, 0, org.pangrova.scheduler.api.enums.HealthState.ACTIVE, org.pangrova.common.enums.MemoryPressure.NONE, 0, 0, 1024L * 1024 * 1024, Instant.now(), 1, null, 2, null, List.of(), null, ActualNativeCatalogue.inventory(), 0, IDENTITY);
            var originals = new java.util.HashMap<String, OriginalSdkWriteAdmission.PaimonAppend>();
            var persisted = new java.util.HashMap<String, TaskStateEvent>();
            var tracker = new CoordinatorTaskTracker();
            TaskDispatcher transport = new TaskDispatcher() {
                @Override public DispatchResult dispatch(SubmitTaskRequest ignored, WorkerInfo target) {
                    throw new AssertionError("Expected the existing bound asynchronous transport");
                }

                @Override public CompletableFuture<DispatchResult> dispatchBoundAsync(
                        SubmitTaskRequest bound, WorkerInfo target) {
                    assertThat(persisted).hasSize(seeds.size());
                    // At the very first send, every original in the cohort is already in PostgreSQL.
                    persisted.forEach((task, fact) ->
                            assertBeforeTransport(db, fact, originals.get(task).allocation()));
                    var task = bound.taskRequest().getAttempt().getTaskId();
                    var original = originals.get(task);
                    assertThat(bound.taskRequest().getAttempt().getWorkerExecutionIdentity())
                            .isEqualTo(target.workerExecutionIdentity().toProto());
                    if (original.selection().parent().isPresent()) {
                        // The store resolves the accepted publication inside the exact request envelope;
                        // comparing the envelope itself would never match the handle's publication.
                        assertThat(original.parent(new JdbcPaimonRetainedPublications(db)).accepted())
                                .isEqualTo(original.selection().parent().orElseThrow());
                    }
                    return CompletableFuture.completedFuture(new DispatchResult(target.host(), task, null));
                }
            };
            var dispatcher = new StagePartitionDispatcher(transport, new DispatchCanceller(transport, tracker),
                    java.util.function.UnaryOperator.identity(), facts -> {
                        assertThat(facts).hasSize(seeds.size());
                        assertThat(persisted).isEmpty();
                        journal.appendTaskIssuancesSync(facts);
                        facts.forEach(fact -> persisted.put(fact.taskId(), fact));
                    });
            var candidates = seeds.stream().map(seed -> new StagePartitionDispatcher.Candidate(
                    SubmitTaskRequest.from(seed.request()), worker)).toList();
            var first = seeds.get(0);
            var selected = originalPlan.apply(owner, plan, first.handle(),
                    first.request().getExecutionOptions().getWrite().getOutputBinding());
            var dispatched = dispatcher.dispatchSdkWriteCohort(candidates, bound -> {
                var admission = (OriginalSdkWriteAdmission.PaimonAppend) selected.allocate(bound.taskRequest());
                assertThat(originals.put(admission.original().taskId(), admission)).isNull();
                return admission;
            });
            var issued = new ArrayList<Issued>();
            for (int i = 0; i < seeds.size(); i++) {
                var emission = dispatched.get(i);
                var task = emission.request().taskRequest().getAttempt().getTaskId();
                var original = originals.get(task);
                assertThat(emission.acknowledgement().join().taskId()).isEqualTo(task);
                issued.add(new Issued(persisted.get(task).context().eventId(), emission.request().taskRequest(),
                        original, seeds.get(i).handle(), new PaimonIssuedPageSink.Permit(original.original())));
            }
            return List.copyOf(issued);
        }

    }

    static TaskRequest seedRequest(WriteOutputBinding binding, Planned plan, ExecutionAnchor owner, int part) {
        var request = CanonicalTaskRequestTestFixture.builder("paimon-issued-" + part, owner.executionId(), 1, part,
                TaskKind.TASK_KIND_WRITE, new byte[]{1, 2, 3});
        request.setAttempt(request.getAttempt().toBuilder().setExecutionOwner(
                ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken())));
        request.setSecurity(SecurityContext.newBuilder().setTenantId(plan.root().tenant()).setPrincipal("alice"));
        var output = binding.getConnector().getOutputHandle();
        var handle = (PaimonOutputTableHandle) new PaimonOutputHandleCodec()
                .deserialize(output.getCodecVersion(), output.getPayload().toByteArray());
        request.setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                .setTargetTable("lake.db.docs").setWriteMode(handle.writeMode()).setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setOutputBinding(binding)));
        return request.build();
    }

    private static void assertBeforeTransport(DataSource db, TaskStateEvent fact,
            org.pangrova.protocol.catalog.OriginalSdkWriteIssuance original) {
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
        finish(journal, owner, issued.allocation().taskId(), state);
    }

    static void finish(JdbcQueryStateJournal journal, ExecutionAnchor owner, String task, String state) {
        journal.appendTaskEventSync(new TaskStateEvent(JournalEventContext.create(System.currentTimeMillis(),
                owner.ownerId()), owner.executionId(), task, WORKER, state, 1, 1, null,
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
                    location, () -> ObjectStoreProviders.open(location.profile().type(),
                            PaimonIssuedWorkerIntegrationTest.class.getClassLoader()), drafts, limit);
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot open exact Paimon Worker", failure);
        }
    }

    private static byte[] produce(Issued issued, Planned plan,
            Optional<PaimonAcceptedRequest> parent, List<CatalogObjectMembership.Receipt> members,
            ObjectLocation location, Path drafts, long value) throws Exception {
        byte[] receipt = IssuedSdkWorkerTestDriver.produce(issued.request(), issued.handle(),
                () -> open(issued, plan, parent, members, location, drafts), value);
        assertThatThrownBy(() -> open(issued, plan, parent, members, location, drafts))
                .hasStackTraceContaining("already opened");
        return receipt;
    }

    private static byte[] produceRuntime(Issued issued, OriginalCatalogEndpoint endpoint,
            JdbcPaimonRetainedPublications retained, Path drafts, long value, boolean checkDrain) throws Exception {
        try (var runtime = endpoint.runtime(retained, drafts)) {
            return IssuedSdkWorkerTestDriver.produce(issued.request(), issued.handle(), runtime, value, () -> {
                var task = issued.allocation().taskId();
                assertThat(runtime.resolve(task).outputHandle()).isEqualTo(issued.handle());
                assertThat(runtime.cachedCatalogRevisionCount()).isZero();
                if (checkDrain) {
                    assertThatThrownBy(runtime::close).hasMessageContaining("active private declaration leases");
                    assertThatThrownBy(() -> runtime.bindTask(task, issued.request())).hasMessageContaining("closed");
                    assertThat(runtime.resolve(task).outputHandle()).isEqualTo(issued.handle());
                }
            });
        }
    }

    /** Existing authenticated deployment endpoint over the real repository; not a new task transport. */
    static final class OriginalCatalogEndpoint implements AutoCloseable {
        private static final String INTERNAL_AUTH = "paimon-original-catalog-fixture";
        private final CatalogRegistry catalogs;
        private final AuthenticationManager authentication;
        private final Server server;

        OriginalCatalogEndpoint(DataSource db) throws Exception {
            catalogs = new CatalogRegistry(org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores(),
                    new PostgresCatalogDeploymentRepository(db));
            authentication = new AuthenticationManager(List.of());
            var config = new ResourceConfig();
            config.register(new AuthenticationFilter(authentication, INTERNAL_AUTH));
            config.register(new CatalogDeploymentResource(new CatalogMetadata(catalogs, null, null, null)));
            config.register(CoordinatorExceptionMapper.class);
            config.register(JacksonFeature.class);
            var handler = new ServletContextHandler(ServletContextHandler.NO_SESSIONS);
            handler.setContextPath("/");
            handler.addServlet(new ServletHolder(new ServletContainer(config)), "/*");
            server = EmbeddedHttpServerFactory.create(new java.net.InetSocketAddress("127.0.0.1", 0), handler, 16);
            try {
                server.start();
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        WorkerCatalogRuntime ordinaryRuntime() {
            return WorkerCatalogRuntime.discover("http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(server),
                    INTERNAL_AUTH, getClass().getClassLoader());
        }

        WorkerCatalogRuntime runtime(org.pangrova.protocol.catalog.PaimonTaskReadAccess retained, Path drafts) {
            return WorkerCatalogRuntime.discoverIssuedPaimon(
                    "http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(server), INTERNAL_AUTH,
                    getClass().getClassLoader(), retained, drafts, 16L * 1024 * 1024);
        }

        WorkerCatalogRuntime scopedRuntime(Path plugins, JdbcPaimonRetainedPublications retained, Path drafts) {
            return org.pangrova.worker.catalog.PaimonIssuedWorkerFixture.discover(
                    "http://127.0.0.1:" + EmbeddedHttpServerFactory.getPort(server), INTERNAL_AUTH,
                    getClass().getClassLoader(), plugins, retained, drafts, 16L * 1024 * 1024);
        }

        @Override public void close() throws Exception {
            try {
                server.stop();
            } finally {
                try {
                    authentication.close();
                } finally {
                    catalogs.shutdown();
                }
            }
        }
    }

    static ExecutionAnchor owner(DataSource db) {
        return new JdbcExecutionAnchorStore(db).tryAcquire(UUID.randomUUID().toString(), "node", "process",
                Duration.ofMinutes(10)).orElseThrow();
    }

    static void record(DataSource db, Planned plan, ExecutionAnchor owner, List<byte[]> fragments) {
        record(db, plan, owner, fragments, "INSERT");
    }

    static void record(DataSource db, Planned plan, ExecutionAnchor owner, List<byte[]> fragments, String mode) {
        new JdbcWriteCommitJournal(db).recordIntent(pending(plan, owner, fragments, mode, "alice"));
    }

    private static WriteCommitEntry pending(Planned plan, ExecutionAnchor owner, List<byte[]> fragments,
            String mode, String principal) {
        var table = new QualifiedTableName("lake", "db", "docs");
        var privileges = "MERGE".equals(mode) ? List.of(Privilege.INSERT, Privilege.DELETE, Privilege.UPDATE)
                : List.of("DELETE".equals(mode) ? Privilege.DELETE : Privilege.INSERT);
        var auth = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                privileges.stream().map(privilege -> new DeferredAuthorizationScope.TablePermission(table, Set.of(),
                        privilege, AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())).toList(),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                        new WriteDeclarationSnapshot(table, HASH, HASH, false), List.of()))));
        long base = plan.snapshot() == 0 ? -1 : plan.snapshot();
        String id = owner.executionId();
        var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(id, plan.root().tenant(), "lake",
                "db.docs", mode, base, plan.outputWire(), principal, auth, null), fragments);
        return new WriteCommitEntry(id, "lake", "db.docs",
                WriteCommitState.PENDING, System.currentTimeMillis(), fragments, mode, fingerprint, plan.root().tenant(),
                principal, auth, base, plan.outputWire(), fingerprint, owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), null, null, null);
    }

    public record Published(PaimonRetainedPublication publication, String key) {
        /** Compare SQL metadata with the original SDK request, rather than the current logical table row count. */
        public org.apache.paimon.Snapshot acceptedSdkSnapshot(DataSource db) {
            return acceptedSdkSnapshot(db, publication);
        }

        public static org.apache.paimon.Snapshot acceptedSdkSnapshot(DataSource db,
                PaimonRetainedPublication publication) {
            var catalog = discover(db).open(publication.root().deployment());
            var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "sql-history-sdk-comparison");
            catalog.pin(publication, owner);
            try {
                var request = new JdbcPaimonRetainedPublications(db).acceptedRequest(publication, owner);
                return org.apache.paimon.utils.JsonSerdeUtil.fromJson(
                        new String(request.original().requestWire(), java.nio.charset.StandardCharsets.UTF_8),
                        org.apache.paimon.rest.requests.CommitTableRequest.class).getSnapshot();
            } finally {
                catalog.revoke(publication, owner);
            }
        }

        /** Match the sealed SDK deletion range to its exact verified object in this published snapshot. */
        public static void verifyDeletionVector(DataSource db, PaimonRetainedPublication publication)
                throws Exception {
            assertThat(acceptedSdkSnapshot(db, publication).indexManifest()).isNotBlank();
            try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                    SELECT e.receipt_reference,m.uri,m.bytes,m.object_version
                    FROM paimon_compaction_stage_executions e
                    JOIN paimon_reserved_append_objects s ON s.compaction_issuance_event=e.issuance_event
                        AND s.fingerprint=e.fingerprint AND s.state='VERIFIED'
                    JOIN paimon_catalog_members m ON m.fingerprint=s.fingerprint AND m.uri=s.uri
                        AND m.bytes=s.bytes AND m.object_version=s.object_version AND m.sha256=s.sha256
                    WHERE e.fingerprint=? AND e.sealed_at IS NOT NULL AND m.uri LIKE ?
                    """)) {
                statement.setString(1, publication.fingerprint());
                statement.setString(2, publication.root().scope().tableRoot() + "/index/%");
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    var fields = rows.getString("receipt_reference").split(":", 4);
                    assertThat(fields).hasSize(4);
                    assertThat(fields[0]).isEqualTo("PMR1");
                    var wire = java.nio.ByteBuffer.wrap(java.util.Base64.getDecoder().decode(fields[3]));
                    var codec = new org.apache.paimon.table.sink.CommitMessageSerializer();
                    assertThat(wire.getInt()).isEqualTo(codec.getVersion());
                    var payload = new byte[wire.remaining()];
                    wire.get(payload);
                    var message = (org.apache.paimon.table.sink.CommitMessageImpl) codec.deserialize(
                            codec.getVersion(), payload);
                    var indexes = message.compactIncrement().newIndexFiles();
                    assertThat(indexes).hasSize(1);
                    var index = indexes.get(0);
                    assertThat(rows.getString("uri")).isEqualTo(
                            publication.root().scope().tableRoot() + "/index/" + index.fileName());
                    assertThat(rows.getString("object_version")).isNotBlank();
                    assertThat(rows.getLong("bytes")).isEqualTo(index.fileSize());
                    assertThat(index.dvRanges().values()).singleElement().satisfies(vector -> {
                        assertThat(vector.length()).isPositive();
                        assertThat(vector.cardinality()).isEqualTo(1L);
                    });
                    assertThat(rows.next()).isFalse();
                }
            }
        }

        public static List<TypedRow> readAcceptedRows(DataSource db, PaimonRetainedPublication publication)
                throws Exception {
            var catalog = discover(db).open(publication.root().deployment());
            var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "sql-rewrite-sdk-comparison");
            catalog.pin(publication, owner);
            try {
                var rows = new ArrayList<TypedRow>();
                catalog.read(publication.reference(), owner, rows::add);
                return List.copyOf(rows);
            } finally {
                catalog.revoke(publication, owner);
            }
        }

        public List<Long> sdkRows(DataSource db) throws Exception {
            var catalog = discover(db).open(publication.root().deployment());
            var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "sql-sdk-comparison");
            catalog.pin(publication, owner);
            try {
                return sdkRows(db, owner);
            } finally {
                catalog.revoke(publication, owner);
            }
        }

        List<Long> sdkRows(DataSource db, SnapshotPinOwner owner) throws Exception {
            var catalog = discover(db).open(publication.root().deployment());
            var rows = new ArrayList<Long>();
            catalog.read(publication.reference(), owner, row -> rows.add(row.getLong("id")));
            return rows.stream().sorted().toList();
        }
    }

    /** Original JVM Worker Arrow/file acknowledgement through catalog adoption for a serving SQL reader. */
    public static List<Published> publishForSql(DataSource db, SourceCatalogDeclaration declaration, String tenant,
            Path drafts) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        new org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore(db)
                .addUserToTenant(tenant, "alice", org.pangrova.security.api.enums.TenantRole.MEMBER);
        PaimonInitialRegistrationFixture.grantCreate(db);
        var catalog = discover(db).open(declaration.deployment());
        var created = PaimonInitialRegistrationFixture.create(db, catalog, tenant,
                "CREATE TABLE lake.db.docs (id BIGINT) WITH ('file.format'='parquet','manifest.merge-min-count'='1000')");
        var properties = declaration.properties();
        var root = created.root().scope().tableRoot();
        String provider = java.net.URI.create(root).getScheme();
        var storageType = StorageType.valueOf(provider.toUpperCase(java.util.Locale.ROOT));
        String prefix = "native.storage." + provider + ".";
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, storageType,
                root, properties.get(prefix + "endpoint"), properties.get(prefix + "region"),
                Map.of("access-key-id", properties.get(prefix + "access-key"),
                        "secret-access-key", properties.get(prefix + "secret-key")),
                Map.of("path-style-access", properties.getOrDefault(prefix + "path-style-access", "true")));
        var retained = new JdbcPaimonRetainedPublications(db);
        var issuedFiles = new ArrayList<Published>();
        try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 100, 16, 24, 1024))) {
            var issuer = new Issuer(db, journal, catalog, false);
            for (long value : List.of(7L, 9L)) {
                var plan = catalog.planAppend(tenant, created.root().tableUuid());
                var anchor = owner(db);
                var issued = issuer.issue(plan, anchor, 0);
                var parent = plan.snapshot() == 0 ? Optional.<PaimonAcceptedRequest>empty()
                        : Optional.of(retained.taskParent(issued.admission()));
                var members = parent.isPresent() ? retained.taskMembers(issued.admission(), 0, 256)
                        : List.<CatalogObjectMembership.Receipt>of();
                byte[] fragment = produce(issued, plan, parent, members, location, drafts, value);
                finish(journal, anchor, issued, "FINISHED");
                record(db, plan, anchor, List.of(fragment));
                var accepted = catalog.appendIssued(anchor, created.root().tableUuid(), drafts);
                var receipt = PaimonWorkerWriteReceipt.decode(fragment);
                assertAdopted(db, issued, receipt);
                issuedFiles.add(new Published(accepted, receipt.object().revision().objectKey()));
            }
        }
        return List.copyOf(issuedFiles);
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
