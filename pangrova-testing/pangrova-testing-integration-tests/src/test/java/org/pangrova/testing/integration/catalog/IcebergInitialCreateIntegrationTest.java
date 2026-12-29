package org.pangrova.testing.integration.catalog;

import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.connector.iceberg.IcebergReservedWritePlan;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.connector.DefaultConnectorSession;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.server.coordinator.bootstrap.IcebergInitialPublicationFixture;
import org.pangrova.server.coordinator.bootstrap.IcebergOriginalSdkWriteDeployment;

import javax.sql.DataSource;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Explicit separately installed official SDK role: original foreground CREATE then first actual issued write. */
public final class IcebergInitialCreateIntegrationTest {
    private IcebergInitialCreateIntegrationTest() {}

    public static void exercise(DataSource db, Path scratch, Path plugins, StorageType provider) throws Exception {
        exercise(db, scratch, plugins, provider, false);
    }

    public static void exerciseRestart(DataSource db, Path scratch, Path plugins, StorageType provider)
            throws Exception {
        exercise(db, scratch, plugins, provider, true);
    }

    private static void exercise(DataSource db, Path scratch, Path plugins, StorageType provider,
            boolean restart) throws Exception {
        if (provider == StorageType.S3) {
            S3SdkWireFixture.exercise(scratch, "fixture-bucket", fixture -> verify(db, scratch, plugins, provider,
                    fixture.wire().endpoint(), fixture::provider, restart, () -> fixture.wire().requests().stream()
                            .filter(request -> "PUT".equals(request.method())).count()));
        } else {
            OssSdkWireFixture.exerciseDefaultTrust(scratch, "iceberg-initial-create", fixture -> verify(db, scratch,
                    plugins, provider, fixture.wire().endpoint(), fixture::provider, restart,
                    () -> fixture.wire().requests().stream()
                            .filter(request -> "PUT".equals(request.method())).count()));
        }
    }

    private static void verify(DataSource db, Path scratch, Path plugins, StorageType provider, String endpoint,
            Supplier<ObjectStoreAccessorProvider> stores, boolean restart, java.util.function.LongSupplier puts)
            throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        PaimonInitialRegistrationFixture.grantCreate(db);
        var descriptor = descriptor(db, provider, endpoint);
        var deployment = new SourceCatalogDeployment("lake", descriptor.incarnationId(), descriptor.revision());
        try (var sdk = new JdbcCatalog(ignored -> new InMemoryFileIO(), null, true)) {
            sdk.initialize("lake", descriptor.properties());
            sdk.createNamespace(Namespace.of("db"));
        }
        var catalogs = new PostgresCatalogDeploymentRepository(db);
        catalogs.saveCatalogDescriptor(descriptor);
        var drafts = Files.createDirectory(scratch.resolve("drafts"));
        var qualifier = CatalogExecutionBindingFactory.from(descriptor);
        var models = new JdbcCurrentModelAuthority();
        // The test harness also uses the bundled SDK independently for readback and its established Worker driver.
        // Only the standalone Coordinator inventory selects the separately installed role here.
        ClassLoader parent = new ClassLoader(IcebergInitialCreateIntegrationTest.class.getClassLoader()) {
            @Override public Enumeration<URL> getResources(String name) throws java.io.IOException {
                if (name.equals("META-INF/services/" + ConnectorFactory.class.getName())) {
                    return Collections.emptyEnumeration();
                }
                return super.getResources(name);
            }
        };
        var inventory = new PluginConnectorHandleFactory(parent, ignored -> "fixture", ignored -> Optional.empty(),
                ignored -> Optional.empty(), Optional.of(plugins));
        var role = new IcebergOriginalSdkWriteDeployment(
                (binding, tenant) -> qualifier.equals(binding) && "tenant".equals(tenant), 16L * 1024 * 1024);
        try {
            var loss = new IcebergAcknowledgementLoss();
            DataSource originalData = restart ? db : loss.wrap(db);
            var originalAnchors = new JdbcExecutionAnchorStore(originalData);
            var original = new IcebergInitialPublicationFixture(role, drafts, inventory,
                    ignored -> "fixture", models, originalData, catalogs::getCatalogDescriptor, originalAnchors::current);
            String sql = "CREATE TABLE lake.db.docs (id BIGINT) WITH ('format-version'='2')";
            try (var query = new PaimonInitialRegistrationFixture(db, "tenant", sql, true)) {
                var context = query.context();
                assertThat(original.supportsCreate(descriptor, "tenant", context)).isTrue();
                if (restart) {
                    recoverInitial(db, descriptor, original, query, puts,
                            foreign -> new IcebergInitialPublicationFixture(role, drafts, inventory,
                                    ignored -> "fixture", models, originalData, catalogs::getCatalogDescriptor,
                                    ignored -> originalAnchors.current(foreign)));
                } else {
                    long before = puts.getAsLong();
                    original.create(descriptor, context);
                    loss.requireInitialRecovered();
                    assertThat(puts.getAsLong() - before).isOne();
                }
                var terminal = new JdbcWriteCommitJournal(db).getReceipt(context.queryId()).orElseThrow();
                assertThat(terminal.publication()).isNull();
            }
        } finally {
            inventory.shutdown();
        }
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "docs"));
        var parentSeed = new JdbcIcebergOriginalWriteReads(db).parent(deployment, key, OptionalLong.empty());
        assertThat(parentSeed.parent().initial()).isTrue();
        var seed = parentSeed.parent();
        var declaration = new SourceCatalogDeclaration(deployment, "iceberg", descriptor.properties(), Set.of("tenant"));
        var location = IcebergReservedWritePlan.location(declaration, seed.identity().tableRoot());
        // Independently reopen the actual provider revision before the first Worker allocation.
        byte[] emptyBytes;
        try (var store = stores.get(); var input = store.accessor(location.profile()).openRevisionRange(
                location, seed.metadata().revision(), 0, seed.metadata().revision().sizeBytes())) {
            emptyBytes = input.readAllBytes();
        }
        var empty = TableMetadataParser.read(new InMemoryInputFile(seed.metadata().uri(), emptyBytes));
        assertThat(empty.currentSnapshot()).isNull();
        assertThat(empty.lastSequenceNumber()).isZero();
        var host = new JdbcManagedSourceCatalog(db, deployment, ignored -> {
            throw new AssertionError("Initial write selection must not enter another execution");
        }, new JdbcExecutionTransactionFence(), models,
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()));
        var context = new ConnectorContext() {
            @Override public Optional<NativeDatasetControlPlane> nativeDatasetControlPlane() { return Optional.empty(); }
            @Override public Optional<ManagedSourceCatalog> managedSourceCatalog() { return Optional.of(host); }
        };
        var connector = new IcebergConnectorFactory().create("lake", descriptor.properties(), context);
        try {
            var session = DefaultConnectorSession.fromSessionContext(new MetadataSessionContext("alice", "lake",
                    "db", "UTC", "en", Map.of(), "tenant", "", "initial-create-first-insert"));
            var metadata = connector.getMetadata(session);
            var table = metadata.getTableHandle(session, key.table());
            assertThat(metadata.supportsOriginalSdkInsert(session, table)).isTrue();
            var output = metadata.beginInsert(session, table);
            assertThat(output.requiresOriginalSdkPublication()).isTrue();
            assertThat(output.writeBaseSnapshotId().orElseThrow()).isEqualTo(-1);
            assertThat(output.tableIdentity().orElseThrow().formatTableUuid()).isEqualTo(empty.uuid());
            var originalSeed = host.initialIcebergWriteSeed(key).orElseThrow();
            var captured = IcebergOriginalEmptyReadFixture.capture(connector, session, key.table());
            var scope = new CatalogObjectMembership.Scope(location.revisionScopeSha256(), seed.identity().tableRoot());
            var appendRoles = new PluginConnectorHandleFactory(parent, ignored -> "fixture",
                    ignored -> Optional.empty(), ignored -> Optional.empty(), Optional.of(plugins));
            try {
                var runtime = new IcebergInitialPublicationFixture(role, drafts, appendRoles,
                        ignored -> "fixture", models, db, catalogs::getCatalogDescriptor,
                        new JdbcExecutionAnchorStore(db)::current);
                IcebergOriginalAppendCohortFixture.verify(db, descriptor, runtime, declaration,
                        parentSeed.controlTableId(), empty,
                        Map.of(seed.metadata().uri(), seed.metadata().toMembershipReceipt(scope)),
                        stores, drafts, puts);
            } finally {
                appendRoles.shutdown();
            }
            assertThat(host.retainedIcebergInitialSeed(key)).contains(originalSeed);
            IcebergOriginalEmptyReadFixture.verifyAfterFirstAppend(connector, session, key.table(), captured);
        } finally {
            connector.shutdown();
        }
        assertThat(host.initialIcebergWriteSeed(key)).isEmpty();
        assertThat(host.retainedIcebergSnapshot(key, OptionalLong.empty()).orElseThrow().sequence()).isEqualTo(2);
    }

    private static void recoverInitial(DataSource db, CatalogDescriptor descriptor,
            org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime original,
            PaimonInitialRegistrationFixture query, java.util.function.LongSupplier puts,
            java.util.function.Function<String, org.pangrova.coordinator.query.task.write.OriginalSdkWriteRuntime>
                    foreignReader) throws Exception {
        var context = query.context();
        var journal = new JdbcWriteCommitJournal(db);
        long before = puts.getAsLong();
        try (var connection = db.getConnection(); var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE FUNCTION test_abort_original_initial_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.state='COMMITTED' THEN RAISE EXCEPTION 'test initial transaction rollback'; END IF;
                        RETURN NEW;
                    END;
                    $$
                    """);
            statement.execute("""
                    CREATE TRIGGER test_abort_original_initial_commit BEFORE UPDATE ON write_commit_journal
                    FOR EACH ROW EXECUTE FUNCTION test_abort_original_initial_commit()
                    """);
        }
        try {
            assertThatThrownBy(() -> original.create(descriptor, context)).isInstanceOf(RuntimeException.class);
        } finally {
            try (var connection = db.getConnection(); var statement = connection.createStatement()) {
                statement.execute("DROP TRIGGER test_abort_original_initial_commit ON write_commit_journal");
                statement.execute("DROP FUNCTION test_abort_original_initial_commit()");
            }
        }
        var pending = journal.getEntry(context.queryId()).orElseThrow();
        assertThat(pending.state()).isEqualTo(org.pangrova.persistence.query.api.enums.WriteCommitState.PENDING);
        assertThat(puts.getAsLong() - before).isOne();
        query.abandonPendingWrite();
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(db);
        var owner = anchors.claimExpired("recovery", java.util.UUID.randomUUID().toString(),
                java.time.Duration.ofMinutes(2), 1).get(0);
        assertThat(owner.executionId()).isEqualTo(context.queryId());
        assertThat(owner.fencingToken()).isGreaterThan(pending.executionFencingToken());
        assertThat(original.recoverCreate(descriptor, pending, pending.executionFencingToken()))
                .isEqualTo(org.pangrova.coordinator.enums.WriteRecoveryOutcome.DEFERRED);
        assertThat(puts.getAsLong() - before).isOne();
        assertThat(journal.getReceipt(context.queryId())).isEmpty();
        var unrelated = anchors.tryAcquire(java.util.UUID.randomUUID().toString(), "unrelated",
                java.util.UUID.randomUUID().toString(), java.time.Duration.ofMinutes(2)).orElseThrow();
        try {
            assertThat(foreignReader.apply(unrelated.executionId())
                    .recoverCreate(descriptor, pending, unrelated.fencingToken()))
                    .isEqualTo(org.pangrova.coordinator.enums.WriteRecoveryOutcome.DEFERRED);
            assertThat(puts.getAsLong() - before).isOne();
            assertThat(journal.getReceipt(context.queryId())).isEmpty();
        } finally {
            assertThat(anchors.release(unrelated)).isTrue();
        }
        assertThat(original.recoverCreate(descriptor, pending, owner.fencingToken()))
                .isEqualTo(org.pangrova.coordinator.enums.WriteRecoveryOutcome.COMMITTED);
        assertThat(puts.getAsLong() - before).isOne();
        assertThat(journal.getReceipt(context.queryId())).isPresent();
    }

    private static CatalogDescriptor descriptor(DataSource db, StorageType provider, String endpoint) throws Exception {
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        String prefix = "native.storage." + scheme + ".";
        var properties = new HashMap<>(Map.of("type", "jdbc", "warehouse", scheme + "://fixture-bucket/warehouse",
                prefix + "endpoint", endpoint, prefix + "region", provider == StorageType.S3 ? "us-west-1" : "cn-hangzhou",
                prefix + "path-style-access", "true", prefix + "tls-enabled", "true",
                prefix + "access-key", "fixture", prefix + "secret-key", "fixture"));
        try (var c = db.getConnection()) {
            properties.put("uri", c.getMetaData().getURL().split("\\?", 2)[0]);
            properties.put("jdbc.user", c.getMetaData().getUserName());
            if (db instanceof org.postgresql.ds.PGSimpleDataSource pg && pg.getPassword() != null) {
                properties.put("jdbc.password", pg.getPassword());
            }
            properties.put("jdbc.schema-version", "V1");
            properties.put("jdbc.currentSchema", c.getSchema());
        }
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"));
    }
}
