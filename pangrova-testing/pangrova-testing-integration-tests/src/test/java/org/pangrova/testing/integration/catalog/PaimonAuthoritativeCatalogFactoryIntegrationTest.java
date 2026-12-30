package org.pangrova.testing.integration.catalog;

import org.pangrova.planner.analysis.AuthorizedRelation;
import java.util.function.Function;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.task.TaskJournalEventContext;
import org.pangrova.coordinator.task.TaskPhysicalWriteInventory;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.testing.integration.e2e.write.IssuedSdkWorkerTestDriver;
import org.pangrova.worker.enums.DmlOperation;
import org.pangrova.coordinator.feature.DatasetSelectedSourceEvidence;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.server.coordinator.bootstrap.PaimonCatalogFixture;
import org.pangrova.server.coordinator.bootstrap.PaimonCatalogFixture.Planned;
import org.pangrova.server.coordinator.bootstrap.PaimonOriginalSdkWriteDeployment;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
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
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual bundled format discovery and production host factory with an isolated TLS object endpoint. */
@Isolated
class PaimonAuthoritativeCatalogFactoryIntegrationTest {
    private static final String HASH = "a".repeat(64);

    @TempDir Path directory;

    @Test
    @Timeout(240)
    void creationJournalCasAndRetainedReopenUseTheSameAuthoritativeFactory() throws Exception {
        exercise(MigratedPostgres.create(), directory);
    }

    @Test
    @Timeout(240)
    void explicitPrivateDeclarationRestartsWithoutServingAndQualifiesTheSameRetainedSources() throws Exception {
        exercisePrivateDeployment(MigratedPostgres.create(), directory);
    }

    static void exercise(DataSource db, Path scratch) throws Exception {
        exercise(db, scratch, false);
    }

    static void exercisePrivateDeployment(DataSource db, Path scratch) throws Exception {
        exercise(db, scratch, true);
    }

    private static void exercise(DataSource db, Path scratch, boolean privateDeployment) throws Exception {
        exerciseEndpoint(db, scratch, wire -> verify(db, scratch, wire, privateDeployment));
    }

    @FunctionalInterface
    private interface EndpointProof {
        void verify(OssVersionedObjectFixture wire) throws Exception;
    }

    private static void exerciseEndpoint(DataSource db, Path scratch, EndpointProof proof) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        try (var ca = new TestTlsAuthority(scratch);
             var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                     ca.root(), ca.issue("paimon-host", "localhost", false)), bytes -> {
                         var crc = new CRC64();
                         crc.update(bytes, 0, bytes.length);
                         return crc.getValue();
                     })) {
            Path trust = scratch.resolve("host-trust.jks");
            TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
            String oldStore = System.getProperty("javax.net.ssl.trustStore");
            String oldPassword = System.getProperty("javax.net.ssl.trustStorePassword");
            String oldType = System.getProperty("javax.net.ssl.trustStoreType");
            SSLContext originalContext = SSLContext.getDefault();
            try {
                System.setProperty("javax.net.ssl.trustStore", trust.toString());
                System.setProperty("javax.net.ssl.trustStorePassword", "test-fixture");
                System.setProperty("javax.net.ssl.trustStoreType", "JKS");
                // The actual OSS system TLS strategy borrows the JVM default context, not changed properties.
                SSLContext.setDefault(TestHttpsEndpoint.trustContext(ca.root()));
                proof.verify(wire);
            } finally {
                SSLContext.setDefault(originalContext);
                restoreProperty("javax.net.ssl.trustStore", oldStore);
                restoreProperty("javax.net.ssl.trustStorePassword", oldPassword);
                restoreProperty("javax.net.ssl.trustStoreType", oldType);
            }
        }
    }

    /**
     * Explicit isolated-role qualification only. The executable host must not
     * include the bundled Paimon factory; the installed module owns its SDK.
     * This uses the same production authority/real SDK endpoint as the bundled
     * fixture without changing production admission or inventing Native proof.
     */
    static void exerciseScopedPositive(DataSource db, Path scratch, Path pluginRoot) throws Exception {
        exerciseEndpoint(db, scratch, wire -> verifyScopedPositive(db, scratch, wire, pluginRoot));
    }

    @FunctionalInterface
    private interface ScopedCatalogProof<T> {
        T verify(PaimonCatalogFixture.Catalog catalog, ClassLoader owner) throws Exception;
    }

    private static <T> T scopedCatalog(DataSource db, Path scratch, Path pluginRoot,
            SourceCatalogDeployment deployment, ScopedCatalogProof<T> proof) throws Exception {
        ClassLoader host = PaimonAuthoritativeCatalogFactoryIntegrationTest.class.getClassLoader();
        ClassLoader caller = Thread.currentThread().getContextClassLoader();
        ClassLoader owner;
        T result;
        // Service ownership alone never qualifies a task or table. Exercise the same
        // explicit deployment service acquisition used by the Coordinator startup.
        var role = new PaimonOriginalSdkWriteDeployment((binding, tenant) -> false, scratch);
        var factory = new PluginConnectorHandleFactory(host, ignored -> {
            throw new AssertionError("Literal test catalog needs no secret resolution");
        }, descriptor -> Optional.empty(), descriptor -> Optional.empty(), Optional.of(pluginRoot));
        try (var lease = role.acquireFormat(factory)) {
            owner = lease.call(service -> {
                ClassLoader selected = service.getClass().getClassLoader();
                assertThat(selected).isNotSameAs(host).isSameAs(Thread.currentThread().getContextClassLoader());
                try {
                    assertThat(selected.loadClass(PaimonCatalogFormat.class.getName())).isSameAs(PaimonCatalogFormat.class);
                    Class<?> sdk = selected.loadClass("org.apache.paimon.catalog.CatalogFactory");
                    assertThat(sdk.getClassLoader()).isSameAs(selected);
                    Path origin = Path.of(sdk.getProtectionDomain().getCodeSource().getLocation().toURI()).toRealPath();
                    assertThat(origin).startsWith(pluginRoot.toRealPath());
                    assertThat(origin.getFileName().toString()).isEqualTo("paimon-core-2.1.1.jar");
                } catch (Exception failure) {
                    throw new IllegalStateException("Cannot verify actual private Paimon SDK origin", failure);
                }
                return selected;
            });
            var authority = PaimonCatalogFixture.create(db, ignored -> {
                throw new AssertionError("Literal test catalog needs no secret resolution");
            }, new JdbcCurrentModelAuthority(),
                    Optional.of(lease.scopedService()), new org.pangrova.persistence.table.postgresql.provider
                            .PostgresTableStoreFactory().create(Optional.of(db)).control()).orElseThrow();
            result = proof.verify(authority.open(deployment), owner);
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
        } finally {
            factory.shutdown();
        }
        assertThat(owner.getResource("META-INF/services/" + PaimonCatalogFormat.class.getName())).isNull();
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
        return result;
    }

    private record ScopedPublication(PaimonRetainedPublication publication, ExecutionAnchor intent,
            SnapshotPinOwner pin, ClassLoader owner) {}

    private static void verifyScopedPositive(DataSource db, Path scratch, OssVersionedObjectFixture wire,
            Path pluginRoot) throws Exception {
        ClassLoader host = PaimonAuthoritativeCatalogFactoryIntegrationTest.class.getClassLoader();
        assertThatThrownBy(() -> host.loadClass("org.pangrova.connector.paimon.PaimonConnectorFactory"))
                .isInstanceOf(ClassNotFoundException.class);
        String warehouse = "oss://pg-scoped-" + UUID.randomUUID().toString().replace("-", "") + "/wh";
        var properties = Map.of("warehouse", warehouse, "native.storage.oss.endpoint", wire.endpoint(),
                "native.storage.oss.region", "cn-hangzhou", "native.storage.oss.path-style-access", "true",
                "native.storage.oss.tls-enabled", "true", "native.storage.oss.access-key", "fixture",
                "native.storage.oss.secret-key", "fixture");
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"), UUID.randomUUID().toString(), 1,
                CatalogDeploymentUse.PRIVATE_RETAINED_METADATA);
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
        Path drafts = Files.createDirectory(scratch.resolve("scoped-drafts"));
        PaimonInitialRegistrationFixture.grantCreate(db);
        var original = scopedCatalog(db, scratch, pluginRoot, deployment, (catalog, owner) -> {
            var created = PaimonInitialRegistrationFixture.create(db, catalog, "tenant",
                    "CREATE TABLE lake.db.docs (id BIGINT, region VARCHAR) PARTITIONED BY (region) "
                            + "WITH ('file.format' = 'parquet', 'manifest.merge-min-count' = '1000')");
            assertThat(wire.requests()).isEmpty();
            var firstIntent = intent(db, catalog.planAppend("tenant", created.root().tableUuid()));
            var first = catalog.append(firstIntent, created.root().tableUuid(),
                    List.of(row(101, "west")).iterator(), drafts);
            assertThat(first.snapshot()).isOne();
            assertThat(wire.requests()).anyMatch(request -> "PUT".equals(request.method()));
            var pin = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "scoped-retained-first");
            catalog.pin(first, pin);
            assertThat(readRetained(catalog, first, pin)).containsExactly("101:west");
            return new ScopedPublication(first, firstIntent, pin, owner);
        });

        scopedCatalog(db, scratch, pluginRoot, deployment, (catalog, owner) -> {
            assertThat(owner).isNotSameAs(original.owner());
            var first = original.publication();
            UUID table = first.root().tableUuid();
            int requests = wire.requests().size();
            assertThat(catalog.replay(original.intent(), table)).isEqualTo(first);
            assertThat(wire.requests()).hasSize(requests);
            var secondIntent = intent(db, catalog.planAppend("tenant", table));
            var second = catalog.append(secondIntent, table, List.of(row(202, "east")).iterator(), drafts);
            assertThat(second.snapshot()).isEqualTo(2);
            var next = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "scoped-retained-second");
            catalog.pin(second, next);
            assertThat(readRetained(catalog, first, original.pin())).containsExactly("101:west");
            assertThat(readRetained(catalog, second, next)).containsExactlyInAnyOrder("101:west", "202:east");
            var candidates = new ArrayList<PaimonRetainedFileRead>();
            var retained = catalog.inspect(first.reference(), original.pin(), candidates::add);
            var observed = catalog.observeMetadata("tenant", "db", "docs", first.snapshot()).selection();
            assertThat(retained.declaration()).isEqualTo(observed.declaration());
            assertThat(retained.schemaIdentity()).isEqualTo(observed.schemaIdentity());
            assertThat(retained.sourceIdentity()).isEqualTo(observed.sourceIdentity());
            assertThat(candidates).singleElement().satisfies(candidate ->
                    assertThat(candidate.publication()).isEqualTo(first));
            catalog.revoke(first, original.pin());
            catalog.revoke(second, next);
            return null;
        });
        assertThat(count(db, "paimon_catalog_publications")).isEqualTo(2);
        assertThat(wire.requests()).noneMatch(request -> "DELETE".equals(request.method()));
        try (var remaining = Files.list(drafts)) {
            assertThat(remaining).isEmpty();
        }
    }

    /** Actual installed Worker SDK receives the original task and publishes two exact generations. */
    static void exerciseScopedIssuedPositive(DataSource db, Path scratch, Path coordinatorPlugins,
            Path workerPlugins) throws Exception {
        exerciseEndpoint(db, scratch, wire -> {
            var host = PaimonAuthoritativeCatalogFactoryIntegrationTest.class.getClassLoader();
            assertThatThrownBy(() -> host.loadClass("org.apache.paimon.catalog.CatalogFactory"))
                    .isInstanceOf(ClassNotFoundException.class);
            var warehouse = "oss://pg-issued-" + UUID.randomUUID().toString().replace("-", "") + "/wh";
            var properties = Map.of("warehouse", warehouse, "native.storage.oss.endpoint", wire.endpoint(),
                    "native.storage.oss.region", "cn-hangzhou", "native.storage.oss.path-style-access", "true",
                    "native.storage.oss.tls-enabled", "true", "native.storage.oss.access-key", "fixture",
                    "native.storage.oss.secret-key", "fixture");
            var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                    properties, "", Set.of("tenant"));
            new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
            var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
            PaimonInitialRegistrationFixture.grantCreate(db);
            var drafts = Files.createDirectory(scratch.resolve("issued-drafts"));
            var retained = new JdbcPaimonRetainedPublications(db);
            try (var journal = new JdbcQueryStateJournal(db, new StateJournalConfig(100, 16, 1024));
                 var endpoint = new PaimonIssuedWorkerIntegrationTest.OriginalCatalogEndpoint(db)) {
                var first = scopedCatalog(db, scratch, coordinatorPlugins, deployment, (catalog, owner) -> {
                    var created = PaimonInitialRegistrationFixture.create(db, catalog, "tenant",
                            "CREATE TABLE lake.db.docs (id BIGINT) WITH ('file.format'='parquet')");
                    return appendScopedIssued(db, catalog, owner, created.root().tableUuid(), journal,
                            endpoint, retained, workerPlugins, drafts, 101);
                });
                var second = scopedCatalog(db, scratch, coordinatorPlugins, deployment, (catalog, owner) -> {
                    assertThat(owner).isNotSameAs(first.owner());
                    return appendScopedIssued(db, catalog, owner, first.publication().root().tableUuid(), journal,
                            endpoint, retained, workerPlugins, drafts, 202);
                });
                assertThat(first.publication().snapshot()).isOne();
                assertThat(second.publication().snapshot()).isEqualTo(2);
                scopedCatalog(db, scratch, coordinatorPlugins, deployment, (catalog, owner) -> {
                    int requests = wire.requests().size();
                    assertThat(catalog.replay(first.intent(), first.publication().root().tableUuid()))
                            .isEqualTo(first.publication());
                    assertThat(catalog.replay(second.intent(), second.publication().root().tableUuid()))
                            .isEqualTo(second.publication());
                    assertThat(wire.requests()).hasSize(requests);
                    var history = new ArrayList<Long>();
                    var current = new ArrayList<Long>();
                    catalog.read(first.publication().reference(), first.pin(), row -> history.add(row.getLong("id")));
                    catalog.read(second.publication().reference(), second.pin(), row -> current.add(row.getLong("id")));
                    assertThat(history).containsExactly(101L);
                    assertThat(current).containsExactlyInAnyOrder(101L, 202L);
                    catalog.revoke(first.publication(), first.pin());
                    catalog.revoke(second.publication(), second.pin());
                    return null;
                });
            }
            assertThat(wire.requests()).noneMatch(request -> "DELETE".equals(request.method()));
            assertThat(count(db, "paimon_catalog_publications")).isEqualTo(2);
            try (var remaining = Files.list(drafts)) {
                assertThat(remaining).isEmpty();
            }
        });
    }

    private static ScopedPublication appendScopedIssued(DataSource db, PaimonCatalogFixture.Catalog catalog,
            ClassLoader coordinatorOwner, UUID table, JdbcQueryStateJournal journal,
            PaimonIssuedWorkerIntegrationTest.OriginalCatalogEndpoint endpoint, JdbcPaimonRetainedPublications retained,
            Path workerPlugins, Path drafts, long row) throws Exception {
        var plan = catalog.planAppend("tenant", table);
        var owner = PaimonIssuedWorkerIntegrationTest.owner(db);
        var seed = PaimonIssuedWorkerIntegrationTest.seedRequest(WriteOutputBinding.parseFrom(plan.outputWire()),
                plan, owner, 0);
        var identity = new WorkerExecutionIdentity("00000000-0000-0000-0000-000000000001",
                "00000000-0000-0000-0000-000000000002");
        var request = seed.toBuilder().setAttempt(seed.getAttempt().toBuilder()
                .setWorkerExecutionIdentity(identity.toProto())).build();
        var admission = (OriginalSdkWriteAdmission.PaimonAppend) catalog.dispatchPlan(owner, plan).allocate(request);
        var context = TaskJournalEventContext.create(request.getAttempt(), 0, System.currentTimeMillis());
        var drain = new TaskIssuance.DrainIdentity(Sha256Digests.sha256Hex(request.getAttempt().toByteArray()), false);
        var issuance = new TaskIssuance("localhost", 8081, owner.ownerIncarnation(), owner.fencingToken(),
                admission.original().seal().toByteArray(), TaskPhysicalWriteInventory.projectSdk(request, admission.allocation()),
                TaskPhysicalWriteInventory.projectSdkReadRoots(request, admission, null), drain);
        String task = request.getAttempt().getTaskId();
        journal.appendTaskIssuancesSync(List.of(new TaskStateEvent(context, owner.executionId(), task, "worker-1",
                "SCHEDULED", 1, 0, issuance)));

        var caller = Thread.currentThread().getContextClassLoader();
        var workerOwner = new AtomicReference<ClassLoader>();
        byte[] fragment;
        try (var runtime = endpoint.scopedRuntime(workerPlugins, retained, drafts)) {
            fragment = IssuedSdkWorkerTestDriver.produceBatches(request, DmlOperation.INSERT, runtime, () -> {
                var resources = runtime.resolve(task);
                var loader = resources.outputHandle().getClass().getClassLoader();
                assertThat(loader).isNotSameAs(coordinatorOwner).isNotSameAs(caller);
                try {
                    var sdk = loader.loadClass("org.apache.paimon.catalog.CatalogFactory");
                    assertThat(sdk.getClassLoader()).isSameAs(loader);
                    assertThat(Path.of(sdk.getProtectionDomain().getCodeSource().getLocation().toURI()).toRealPath())
                            .startsWith(workerPlugins.toRealPath()).hasFileName("paimon-core-2.1.1.jar");
                } catch (Exception failure) {
                    throw new IllegalStateException("Cannot prove the issued private Worker SDK owner", failure);
                }
                workerOwner.set(loader);
                assertThat(runtime.cachedCatalogRevisionCount()).isZero();
            }, new Long[] {row});
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
        }
        assertThat(workerOwner.get().getResource("META-INF/services/" + PaimonCatalogFormat.class.getName())).isNull();
        assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(caller);
        assertThat(PaimonWorkerWriteReceipt.decode(fragment).object().uri()).isEqualTo(admission.original().uri());
        PaimonIssuedWorkerIntegrationTest.finish(journal, owner, task, "FINISHED");
        PaimonIssuedWorkerIntegrationTest.record(db, plan, owner, List.of(fragment));
        var publication = catalog.appendIssued(owner, table, drafts);
        var pin = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "scoped-original-worker");
        catalog.pin(publication, pin);
        return new ScopedPublication(publication, owner, pin, coordinatorOwner);
    }

    private static List<String> readRetained(PaimonCatalogFixture.Catalog catalog,
            PaimonRetainedPublication publication, SnapshotPinOwner pin) throws Exception {
        var result = new ArrayList<String>();
        catalog.read(publication.reference(), pin,
                row -> result.add(row.getLong("id") + ":" + row.getString("region")));
        return result;
    }

    private static void restoreProperty(String name, String value) {
        if (value == null) System.clearProperty(name);
        else System.setProperty(name, value);
    }

    private static PaimonCatalogFixture discover(DataSource db) {
        return PaimonCatalogFixture.create(db, ignored -> {
            throw new AssertionError("Literal test catalog needs no secret resolution");
        }, new JdbcCurrentModelAuthority(),
                BundledPaimonTestFormat.load(PaimonAuthoritativeCatalogFactoryIntegrationTest.class.getClassLoader()),
                new org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory()
                        .create(Optional.of(db)).control()).orElseThrow();
    }

    private static void verify(DataSource db, Path scratch, OssVersionedObjectFixture wire,
            boolean privateDeployment) throws Exception {
        // Independent live SDK/HTTPS fixtures must never share the same physical bucket identity.
        String bucket = "pg-paimon-" + UUID.randomUUID().toString().replace("-", "");
        String warehouse = "oss://" + bucket + "/wh";
        var properties = Map.of("warehouse", warehouse, "native.storage.oss.endpoint", wire.endpoint(),
                "native.storage.oss.region", "cn-hangzhou", "native.storage.oss.path-style-access", "true",
                "native.storage.oss.tls-enabled", "true", "native.storage.oss.access-key", "fixture",
                "native.storage.oss.secret-key", "fixture");
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"), UUID.randomUUID().toString(), 1,
                privateDeployment ? CatalogDeploymentUse.PRIVATE_RETAINED_METADATA : CatalogDeploymentUse.SERVING);
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), 1);
        var catalog = discover(db).open(deployment);
        String sql = "CREATE TABLE lake.db.docs (id BIGINT, region VARCHAR) PARTITIONED BY (region) "
                + "WITH ('file.format' = 'parquet', 'manifest.merge-min-count' = '1000')";
        var created = PaimonInitialRegistrationTests.verify(db, catalog, sql);
        assertThatThrownBy(() -> catalog.observeMetadata("tenant", "db", "docs", 1))
                .isInstanceOf(IllegalStateException.class);
        assertThat(wire.requests()).isEmpty();
        assertThat(wire.requests()).isEmpty();
        assertThat(count(db, "paimon_catalog_heads")).isEqualTo(1);
        assertThat(count(db, "paimon_catalog_initial_schemas")).isEqualTo(1);
        assertThatThrownBy(() -> {
            try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                    "UPDATE paimon_catalog_initial_schemas SET schema_wire=schema_wire")) {
                statement.executeUpdate();
            }
        }).hasMessageContaining("immutable");
        var table = created.root().tableUuid();
        var firstPlan = catalog.planAppend("tenant", table);
        assertThat(firstPlan.root()).isEqualTo(created.root());
        assertThat(firstPlan.snapshot()).isZero();
        assertThat(firstPlan.revision()).isEqualTo(created.revision());
        var drafts = Files.createDirectory(scratch.resolve("host-drafts"));
        var firstIntent = intent(db, firstPlan);
        var first = catalog.append(firstIntent, table, List.of(row(101, "west")).iterator(), drafts);
        assertThat(first.snapshot()).isEqualTo(1);
        var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "first-retained");
        int requestsBeforeMetadata = wire.requests().size();
        long ownersBeforeMetadata = count(db, "paimon_retained_publication_owners");
        assertThat(ownersBeforeMetadata).isZero();
        var firstMetadata = catalog.observeMetadata("tenant", "db", "docs", first.snapshot());
        assertThat(firstMetadata.publication()).isEqualTo(first);
        assertThat(firstMetadata.selection().statistics()).isEqualTo(TableStatistics.UNKNOWN);
        assertThat(wire.requests()).hasSize(requestsBeforeMetadata);
        assertThat(count(db, "paimon_retained_publication_owners")).isEqualTo(ownersBeforeMetadata);
        catalog.pin(first, owner);
        // Restart the production host factory; the prior accepted parent comes from PG and exact SDK receipts.
        var restarted = discover(db).open(deployment);
        int beforeReplay = wire.requests().size();
        assertThat(restarted.replay(firstIntent, table)).isEqualTo(first);
        assertThat(wire.requests()).hasSize(beforeReplay);
        replaceCurrent(created.root(), wire);
        var leftPlan = restarted.planAppend("tenant", table);
        var rightPlan = restarted.planAppend("tenant", table);
        assertThat(leftPlan.revision()).isEqualTo(rightPlan.revision()).isEqualTo(first.revision());
        assertThat(leftPlan.snapshot()).isEqualTo(1);
        var left = intent(db, leftPlan);
        var right = intent(db, rightPlan);
        // Ordinary revocation after the original plan: no newly admitted provider work.
        int beforeDeniedAppend = wire.requests().size();
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "DELETE FROM security_grants WHERE role_name='writer' AND privilege='INSERT'")) {
            statement.executeUpdate();
        }
        assertThatThrownBy(() -> restarted.append(left, table, List.of(row(202, "east")).iterator(), drafts))
                .isInstanceOf(org.pangrova.security.api.exception.AuthorizationDeniedException.class);
        assertThat(wire.requests()).hasSize(beforeDeniedAppend);
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "INSERT INTO security_grants(role_name,privilege,object_type,catalog_name,schema_name,table_name) "
                        + "VALUES('writer','INSERT','TABLE','lake','db','docs')")) {
            statement.executeUpdate();
        }
        int originalRequests = wire.requests().size();
        var barrier = new CyclicBarrier(2);
        var executor = Executors.newFixedThreadPool(2);
        List<PaimonRetainedPublication> elected;
        try {
            var futureLeft = executor.submit(() -> append(restarted, table, left, 202, "east", drafts, barrier));
            var futureRight = executor.submit(() -> append(restarted, table, right, 303, "north", drafts, barrier));
            elected = java.util.stream.Stream.of(futureLeft.get(90, TimeUnit.SECONDS), futureRight.get(90,
                    TimeUnit.SECONDS)).flatMap(Optional::stream).toList();
        } finally {
            executor.shutdownNow();
        }
        assertThat(elected).hasSize(1);
        assertOriginalWrites(db, wire.requests().subList(originalRequests, wire.requests().size()), left, right,
                created.root());
        var second = elected.get(0);
        assertThat(second.snapshot()).isEqualTo(2);
        assertThat(count(db, "paimon_catalog_publications")).isEqualTo(2);
        var nextOwner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "second-retained");
        restarted.pin(second, nextOwner);
        verifyRetainedReads(db, wire, deployment, firstMetadata, second, owner, nextOwner, table, drafts);
    }

    private static void verifyRetainedReads(DataSource db, OssVersionedObjectFixture wire,
            SourceCatalogDeployment deployment, PaimonRetainedPublication.ObservedMetadata firstMetadata,
            PaimonRetainedPublication second, SnapshotPinOwner owner, SnapshotPinOwner nextOwner,
            UUID table, Path drafts) throws Exception {
        var first = firstMetadata.publication();
        var reopened = discover(db).open(deployment);
        verifyObservedMetadata(db, wire, reopened, firstMetadata, second);
        var historical = new ArrayList<Long>();
        reopened.read(first.reference(), owner, row -> historical.add(row.getLong("id")));
        assertThat(historical).containsExactly(101L);
        var live = new ArrayList<Long>();
        reopened.read(second.reference(), nextOwner, row -> live.add(row.getLong("id")));
        assertThat(live).hasSize(2).contains(101L);
        assertThat(live).containsAnyOf(202L, 303L);
        verifyDatasetInspection(db, reopened, first, firstMetadata.selection());
        assertThat(wire.requests()).noneMatch(req -> "DELETE".equals(req.method()));
        assertThat(wire.requests()).allSatisfy(request -> {
            assertThat(request.authorization()).startsWith("OSS4-HMAC-SHA256").contains("cn-hangzhou");
            if ("PUT".equals(request.method())) return;
            assertThat(request.method()).isIn("GET", "HEAD");
            if (!"GET".equals(request.method()) || !request.query().startsWith("versioning")) {
                assertThat(request.query()).startsWith("versionId=v");
            }
        });
        assertThat(count(db, "paimon_catalog_initial_schemas")).isEqualTo(1);
        // Every accepted closure carries the exact SDK-originated schema URI and byte digest.
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM paimon_catalog_initial_schemas seed
                JOIN paimon_catalog_publications publication USING(table_uuid,branch)
                JOIN paimon_catalog_members member ON member.fingerprint=publication.fingerprint
                  AND member.uri=seed.schema_uri AND member.bytes=octet_length(seed.schema_wire)
                  AND member.sha256=seed.schema_sha256
                WHERE seed.table_uuid=?
                """)) {
            query.setObject(1, table);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(2);
            }
        }
        reopened.revoke(first, owner);
        assertThatThrownBy(() -> reopened.read(first.reference(), owner, row -> {
            throw new AssertionError("Revoked owner must not receive rows");
        })).isInstanceOf(IllegalStateException.class);
        reopened.revoke(second, nextOwner);
        try (var remaining = Files.list(drafts)) {
            assertThat(remaining).isEmpty();
        }
        int beforeRelease = wire.requests().size();
        PaimonDatasetQualificationTests.verifyOriginalRelease(db, first, discover(db).datasetSourceAuthority());
        assertThat(wire.requests()).hasSize(beforeRelease);
    }

    private static void verifyObservedMetadata(DataSource db, OssVersionedObjectFixture wire,
            PaimonCatalogFixture.Catalog catalog, PaimonRetainedPublication.ObservedMetadata first,
            PaimonRetainedPublication second) throws Exception {
        int requests = wire.requests().size();
        long owners = count(db, "paimon_retained_publication_owners");
        assertThat(catalog.observeMetadata("tenant", "db", "docs", first.publication().snapshot())).isEqualTo(first);
        var current = catalog.observeMetadata("tenant", "db", "docs", second.snapshot());
        assertThat(current.publication()).isEqualTo(second);
        assertThat(current.selection().sourceIdentity()).isNotEqualTo(first.selection().sourceIdentity());
        assertThat(current.selection().statistics()).isEqualTo(TableStatistics.UNKNOWN);
        assertThatThrownBy(() -> catalog.observeMetadata("tenant", "db", "docs", second.snapshot() + 100))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> catalog.observeMetadata("tenant", "db", "absent", first.publication().snapshot()))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> catalog.observeMetadata("other", "db", "docs", first.publication().snapshot()))
                .isInstanceOf(SecurityException.class);
        assertThat(wire.requests()).hasSize(requests);
        assertThat(count(db, "paimon_retained_publication_owners")).isEqualTo(owners);
    }

    private static void verifyDatasetInspection(DataSource db, PaimonCatalogFixture.Catalog catalog,
            PaimonRetainedPublication publication, ConnectorReadSelection metadata) throws Exception {
        var source = new QualifiedTableName(publication.root().deployment().catalog(),
                publication.root().schema(), publication.root().table());
        // Compile the actual pure selected metadata before the new Dataset owner exists.
        var factory = discover(db);
        PaimonExactProtectedCompilationTests.verify(db, source, metadata, publication.root().deployment(),
                factory.datasetSourceAuthority(), (protectedRelation, compile) -> inspectWithLiveCompiler(db, catalog,
                        publication, metadata, source, protectedRelation, compile));
    }

    private static void inspectWithLiveCompiler(DataSource db, PaimonCatalogFixture.Catalog catalog,
            PaimonRetainedPublication publication, ConnectorReadSelection metadata, QualifiedTableName source,
            AuthorizedRelation protectedRelation, Function<ConnectorReadSelection, AuthorizedRelation> compile)
            throws Exception {
        var retained = new JdbcPaimonRetainedPublications(db);
        try (var held = PaimonDatasetReferenceTests.enroll(db, retained, publication)) {
            var restored = held.restore();
            assertThat(restored).isEqualTo(publication);
            var selected = new ArrayList<PaimonRetainedFileRead>();
            var declaration = catalog.inspect(restored.reference(), held.owner(), selected::add);
            assertThat(declaration.declaration()).isEqualTo(metadata.declaration());
            assertThat(declaration.schemaIdentity()).isEqualTo(metadata.schemaIdentity());
            assertThat(declaration.sourceIdentity()).isEqualTo(metadata.sourceIdentity());
            DatasetSelectedSourceEvidence.requireSelection(held.status().hold(), protectedRelation.sources().get(0),
                    protectedRelation.sourceSchemas().get(source.toString()));
            assertThat(selected).hasSize(1).allMatch(file -> file.publication().equals(publication));
            var splits = selected.stream().map(file -> file.candidate().descriptor()).toList();
            PaimonRetainedSelectionTests.verifySelected(compile.apply(declaration), declaration, publication,
                    held.status().hold(), splits);
            for (var split : splits) {
                assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(split))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            var restarted = discover(db).open(publication.root().deployment());
            var replay = new ArrayList<PaimonRetainedFileRead>();
            assertThat(restarted.inspect(restored.reference(), held.owner(), replay::add)).isEqualTo(declaration);
            assertThat(replay).containsExactlyElementsOf(selected);

            // Final current-owner proof is mandatory even when the last candidate was already visited.
            var interrupted = SnapshotPinOwner.forTrainingDataset(
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex("interrupted-" + publication.fingerprint()));
            restarted.pin(publication, interrupted);
            var visited = new java.util.concurrent.atomic.AtomicInteger();
            assertThatThrownBy(() -> restarted.inspect(restored.reference(), interrupted, file -> {
                visited.incrementAndGet();
                restarted.revoke(publication, interrupted);
            })).isInstanceOf(IllegalStateException.class);
            assertThat(visited).hasValue(1);
            assertThatThrownBy(() -> restarted.inspect(restored.reference(), interrupted, file -> {
                throw new AssertionError("No metadata for a previously revoked owner");
            })).isInstanceOf(IllegalStateException.class);

            // Retire only this disposable Dataset's original exact V177/V180 owner under V208.
            var lifecycle = held.lifecycle();
            var key = held.version().definition().key();
            lifecycle.retire(key, Instant.now());
            var expired = held.version().definition().retentionUntil().plusSeconds(1);
            var claims = lifecycle.claimSourceReleases(key, expired);
            assertThat(claims).singleElement().satisfies(claim -> {
                assertThat(claim.hold()).isEqualTo(held.status().hold());
                restarted.revoke(publication, held.owner());
                lifecycle.acknowledgeSourceRelease(claim, expired);
            });
            assertThat(lifecycle.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
            assertThatThrownBy(() -> restarted.inspect(restored.reference(), held.owner(), file -> {
                throw new AssertionError("Retired Dataset must not receive metadata");
            })).isInstanceOf(IllegalStateException.class);
        }
    }

    private static Optional<PaimonRetainedPublication> append(PaimonCatalogFixture.Catalog catalog,
            UUID table, ExecutionAnchor owner, long id, String region, Path drafts, CyclicBarrier barrier)
            throws Exception {
        barrier.await(30, TimeUnit.SECONDS);
        try {
            return Optional.of(catalog.append(owner, table, List.of(row(id, region)).iterator(), drafts));
        } catch (Exception stale) {
            // An ordinary conflicting original parent may fail before staging or at the exact CAS.
            assertThat(stale).satisfiesAnyOf(
                    failure -> assertThat(failure).hasStackTraceContaining("Paimon original catalog parent changed"),
                    failure -> assertThat(failure).hasStackTraceContaining("Stale Paimon head"),
                    failure -> assertThat(failure).hasStackTraceContaining("Original Paimon parent moved"),
                    failure -> assertThat(failure).hasStackTraceContaining(
                            "Paimon append parent is outside its original fenced intent"),
                    failure -> assertThat(failure).hasStackTraceContaining(
                            "SDK append changed the original catalog plan"));
            var trace = new java.io.StringWriter();
            stale.printStackTrace(new java.io.PrintWriter(trace));
            assertThat(trace.toString()).doesNotContain("Paimon SDK staging no longer admits writes");
            return Optional.empty();
        }
    }

    private static void assertOriginalWrites(DataSource db, List<OssVersionedObjectFixture.Request> requests,
            ExecutionAnchor left, ExecutionAnchor right, PaimonRetainedPublication.Root root) throws Exception {
        String bucket = java.net.URI.create(root.scope().tableRoot()).getHost();
        var actual = requests.stream().filter(request -> "PUT".equals(request.method()))
                .map(OssVersionedObjectFixture.Request::path).toList();
        assertThat(actual).isNotEmpty().doesNotHaveDuplicates();
        var reserved = new java.util.HashSet<String>();
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT o.object_key FROM paimon_reserved_append_objects o
                JOIN write_commit_receipts w ON w.commit_fingerprint=o.fingerprint
                WHERE w.query_id IN (?,?)
                """)) {
            query.setString(1, left.executionId());
            query.setString(2, right.executionId());
            try (var rows = query.executeQuery()) {
                while (rows.next()) reserved.add("/" + bucket + "/" + rows.getString(1));
            }
        }
        assertThat(reserved).containsAll(actual);
    }

    private static void replaceCurrent(PaimonRetainedPublication.Root root, OssVersionedObjectFixture wire)
            throws Exception {
        var location = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, StorageType.OSS,
                root.scope().tableRoot(), wire.endpoint(), "cn-hangzhou",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
        String prefix = "/" + location.profile().bucket() + "/" + location.baseKey() + "/";
        try (var provider = ObjectStoreProviders.open(StorageType.OSS,
                PaimonAuthoritativeCatalogFactoryIntegrationTest.class.getClassLoader())) {
            var storage = provider.accessor(location.profile());
            for (var selected : wire.currentObjects()) {
                assertThat(selected.path()).startsWith(prefix);
                byte[] newer = new byte[selected.bytes()];
                var replaced = storage.put(location, selected.path().substring(prefix.length()),
                        new ByteArrayInputStream(newer), newer.length, "application/octet-stream");
                assertThat(replaced.immutableVersionId()).isNotEqualTo(selected.version());
            }
        }
    }

    private static TypedRow row(long id, String region) {
        return TypedRow.builder().putRaw("id", id).putRaw("region", region).build();
    }

    private static ExecutionAnchor intent(DataSource db, Planned plan) {
        String id = UUID.randomUUID().toString();
        var owner = new JdbcExecutionAnchorStore(db).tryAcquire(id, "node", "process",
                Duration.ofMinutes(10)).orElseThrow();
        var table = new QualifiedTableName("lake", "db", "docs");
        var auth = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                        new WriteDeclarationSnapshot(table, HASH, HASH, false), List.of()))));
        long base = plan.snapshot() == 0 ? -1 : plan.snapshot();
        var fragments = List.<byte[]>of();
        var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(id, "tenant", "lake",
                "db.docs", "INSERT", base, plan.outputWire(), "alice", auth, null), fragments);
        new JdbcWriteCommitJournal(db).recordIntent(new WriteCommitEntry(id, "lake", "db.docs",
                WriteCommitState.PENDING, System.currentTimeMillis(), fragments, "INSERT", fingerprint, "tenant",
                "alice", auth, base, plan.outputWire(), fingerprint, owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), null, null, null));
        return owner;
    }

    private static long count(DataSource db, String table) throws Exception {
        // Constant test fixture table names; never accept caller SQL.
        try (var c = db.getConnection(); var st = c.prepareStatement("SELECT count(*) FROM " + table);
             var row = st.executeQuery()) {
            assertThat(row.next()).isTrue();
            return row.getLong(1);
        }
    }
}
