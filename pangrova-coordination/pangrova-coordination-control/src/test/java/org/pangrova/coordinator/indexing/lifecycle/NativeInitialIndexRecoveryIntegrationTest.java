package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.coordinator.query.statement.StatementTestSessions;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.NativeIndexOutputFixture;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.job.GenerationSubmissionAuthority;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.generation.api.job.SnapshotPinReservation;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Real PG, Iceberg snapshots, Parquet and connector pins. Native worker execution is a separate gate. */
class NativeInitialIndexRecoveryIntegrationTest {
    private static final String INDEX = "cold-bm25";
    private static final String TENANT = "cold-index-tenant";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");

    enum InitialEvidence {
        REGISTERED,
        LEGACY_PIN_INTENT,
        REVOKED_REGISTERED,
        REVOKED_PIN,
        REVOKED_PIN_WITH_REGISTRATION,
        LEGACY_NO_EVIDENCE
    }

    @TempDir Path directory;

    @ParameterizedTest
    @EnumSource(InitialEvidence.class)
    void onlyProvenCurrentAuthorityCanRecoverTheFirstFailedGeneration(InitialEvidence evidence) throws Exception {
        exercise(SharedPostgresContainer.migratedDataSource("native_initial_recovery"), evidence);
    }

    void exercise(DataSource db, InitialEvidence evidence) throws Exception {
        var indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        var jobs = GenerationAuthorityFixtures.artifacts().builds(db);
        var scope = DeferredAuthorizationScope.raw(TABLE, Set.of("body"), TABLE);
        GenerationAuthorityFixtures.provision(db, TENANT, "builder", scope);
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("warehouse").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "body", Types.StringType.get())));
            DataFile first = file(table, "first", "first retained body");
            table.newAppend().appendFile(first).commit();
            String snapshot = Long.toString(table.currentSnapshot().snapshotId());
            Instant admitted = Instant.now().minusSeconds(60).truncatedTo(java.time.temporal.ChronoUnit.MICROS);
            var descriptor = new IndexDescriptor(INDEX, INDEX, "cat", "db", "items", List.of("body"),
                    IndexType.INVERTED, Map.of("algorithm", "BM25"), IndexState.BUILDING, null, 0,
                    snapshot, null, admitted, admitted, TENANT)
                    .withSourceSchemaFingerprint(org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint.of(
                            List.of("body"),
                            org.pangrova.connector.iceberg.type.IcebergTypeMapper.toPangrovaColumns(table.schema())));
            String attempt = UUID.randomUUID().toString();
            var old = new SnapshotPinOwner(INDEX, 0, attempt);
            boolean legacyPin = evidence == InitialEvidence.LEGACY_PIN_INTENT || evidence == InitialEvidence.REVOKED_PIN;
            boolean hasPin = legacyPin || evidence == InitialEvidence.REVOKED_PIN_WITH_REGISTRATION;
            if (legacyPin || evidence == InitialEvidence.LEGACY_NO_EVIDENCE) {
                indexes.registerNativeIndex(descriptor, attempt);
            } else {
                indexes.registerNativeIndex(descriptor, attempt, "builder");
            }

            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    definition -> new ConnectorCatalogHandle(definition, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var pins = new org.pangrova.connector.iceberg.IcebergMetadata(catalog, "cat")
                            .getScopedIndexSupport(StatementTestSessions.connector("cat", "db"))
                            .orElseThrow().getSnapshotPinProvider().orElseThrow();
            try {
                String pinPrincipal = "builder";
                if (evidence == InitialEvidence.REVOKED_PIN_WITH_REGISTRATION) {
                    pinPrincipal = "alternate";
                    new org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore(db)
                            .grantRoleToUser(org.pangrova.security.api.policy.UserRoleAssignment.of(
                                    pinPrincipal, "artifact_builder"));
                    new org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore(db)
                            .addUserToTenant(TENANT, pinPrincipal, org.pangrova.security.api.enums.TenantRole.MEMBER);
                }
                if (hasPin) {
                    jobs.reserveSnapshotPin(new SnapshotPinReservation(TENANT, INDEX, 0, attempt, "cat.db.items",
                            snapshot, new GenerationSubmissionAuthority(TENANT, pinPrincipal, scope), admitted));
                    // Simulate a lost response: the actual connector tag exists but the DB intent
                    // is still INTENDED and there is no dispatch job.
                    pins.pinSnapshot("cat", "db", "items", snapshot, old);
                }
                assertThat(indexes.failNativeSubmissionAttempt(INDEX, 0, attempt, admitted,
                        admitted.plusSeconds(1), "initial build interrupted")).isTrue();
                assertThat(indexes.findActiveIndexGeneration(INDEX)).isEmpty();
                DataFile second = file(table, "second", "new body");
                table.newAppend().appendFile(second).commit();
                String target = Long.toString(table.currentSnapshot().snapshotId());
                assertThat(target).isNotEqualTo(snapshot);
                if (evidence == InitialEvidence.REVOKED_PIN || evidence == InitialEvidence.REVOKED_REGISTERED
                        || evidence == InitialEvidence.REVOKED_PIN_WITH_REGISTRATION) {
                    try (var c = db.getConnection(); var s = c.prepareStatement(
                            "DELETE FROM pangrova_user_roles WHERE user_id=?")) {
                        s.setString(1, pinPrincipal);
                        s.executeUpdate();
                    }
                }
                var config = new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null,
                        new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null));
                var resolver = new ConnectorAccessorResolver(registry);
                var nativeBuilds = new DurableIndexBuildService(jobs, indexes, registry,
                        NativeIndexOutputFixture.ROOT,
                        session -> resolver.forSession(session).resolveSnapshotPinProvider(), NativeIndexOutputFixture::admit);
                try (var scalar = new IndexBuildCoordinator(
                        new IndexBuildContext(config, null, null, null), null);
                     var checker = new IndexConsistencyChecker(new IndexConsistencyContext(
                             indexes, new IndexBuildServices(scalar, nativeBuilds), resolver, config,
                             new MaintenanceLeaderElection(new InMemoryDistributedLease(), "cold-index-test")), null)) {
                    checker.checkAll();
                    var next = indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, target);
                    if (evidence == InitialEvidence.REGISTERED || evidence == InitialEvidence.LEGACY_PIN_INTENT) {
                        String current = next.orElseThrow();
                        var owner = new SnapshotPinOwner(INDEX, 1, current);
                        var intent = jobs.findSnapshotPin(TENANT, owner.id()).orElseThrow();
                        assertThat(intent.authority().principal()).isEqualTo("builder");
                        assertThat(intent.state()).isEqualTo(SnapshotPinState.PINNED);
                        assertThat(intent.sourceSnapshot()).isEqualTo(target);
                        var job = jobs.findJob(TENANT, intent.jobId()).orElseThrow();
                        assertThat(job.state()).isEqualTo(GenerationJobState.QUEUED);
                        // The real descriptor enumeration covers both Parquet files.
                        assertThat(job.expectedPages()).isEqualTo(3);
                        assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", INDEX))
                                .anySatisfy(pin -> {
                                    assertThat(pin.owner()).isEqualTo(owner);
                                    assertThat(pin.snapshotToken()).isEqualTo(target);
                                });
                        checker.checkAll();
                        assertThat(indexes.findIndexGenerationSubmissionAttempt(INDEX, 1, target)).contains(current);
                    } else {
                        assertThat(next).isEmpty();
                    }
                    assertThat(indexes.findActiveIndexGeneration(INDEX)).isEmpty();
                    assertThat(indexes.findIndex(INDEX).orElseThrow().state()).isEqualTo(IndexState.STALE);
                    var oldTag = pins.getSnapshotPinsForIndex("cat", "db", "items", INDEX).stream()
                            .filter(pin -> pin.owner().equals(old)).findFirst();
                    assertThat(oldTag.isPresent()).isEqualTo(hasPin);
                    if (hasPin) {
                        assertThat(jobs.findSnapshotPin(TENANT, old.id()).orElseThrow().state())
                                .isEqualTo(SnapshotPinState.INTENDED);
                    }
                }
            } finally {
                registry.shutdown();
            }
        }
    }

    private static DataFile file(Table table, String label, String text) throws Exception {
        String path = table.location() + "/data/" + label + ".parquet";
        var row = GenericRecord.create(table.schema());
        row.setField("body", text);
        try (var writer = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            writer.add(row);
        }
        return DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                .withRecordCount(1).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
    }
}
