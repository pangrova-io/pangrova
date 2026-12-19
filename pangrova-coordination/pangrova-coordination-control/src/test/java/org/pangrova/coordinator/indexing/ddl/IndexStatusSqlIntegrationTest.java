package org.pangrova.coordinator.indexing.ddl;

import com.google.protobuf.ByteString;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.ds.PGSimpleDataSource;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.lifecycle.MetadataBackedGenerationChecker;
import org.pangrova.coordinator.query.execution.dispatch.task.ShowIndexesTask;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import org.pangrova.generation.api.enums.GenerationEmptyPartitionPolicy;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.submission.GenerationDispatchSpecFactory;
import org.pangrova.generation.submission.GenerationStageGraphFactory;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.strategies.btree.provider.BTreeStrategyProvider;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.GenerationExecutionFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.statement.AlterIndexStatement;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.parser.api.ast.statement.ShowIndexesStatement;
import org.pangrova.parser.format.AstPrinter;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.planner.generation.GenerationPlan;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.protocol.v2.RowLocatorContract;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Actual SQL parser/task, authorized catalog SDK and PostgreSQL index-status observations. */
class IndexStatusSqlIntegrationTest {
    private static final String TENANT = "index-status";
    private static final String OTHER_TENANT = "index-status-other";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final String STATUS_SQL = "SHOW INDEXES ON cat.db.items WITH STATUS";
    private static final org.pangrova.parser.api.ast.Identifier SQL_TABLE =
            org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items");
    private static final AntlrSqlParser PARSER = new AntlrSqlParser();

    @TempDir Path directory;

    @Test
    void oldSyntaxAndOptInStatusRoundTripSeparately() {
        var old = (ShowIndexesStatement) PARSER.parse("SHOW INDEXES FROM cat.db.items");
        assertThat(old).isEqualTo(new ShowIndexesStatement(SQL_TABLE));
        assertThat(old.withStatus()).isFalse();
        assertThat(new AstPrinter().print(old)).isEqualTo("SHOW INDEXES ON cat.db.items");
        var status = (ShowIndexesStatement) PARSER.parse(STATUS_SQL);
        assertThat(status.withStatus()).isTrue();
        assertThat(status.type()).isEqualTo(old.type());
        assertThat(PARSER.parse(new AstPrinter().print(status))).isEqualTo(status);
    }

    @Test
    void icebergExactCoverageLegacyAndEmptyStatusAreNotDescriptorState() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("index_status_iceberg");
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("iceberg").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new Fixture(db, connector, "iceberg", directory.resolve("indexes"))) {
                var emptyResult = fixture.status();
                assertThat(emptyResult.rows()).isEmpty();
                assertThat(emptyResult.columnNames()).containsExactlyElementsOf(IndexDdlExecutor.SHOW_INDEX_STATUS_COLUMNS);
                assertThat(emptyResult.columnTypes()).containsEntry("coverage_ratio", PangrovaType.DOUBLE)
                        .containsEntry("current_files", PangrovaType.BIGINT)
                        .containsEntry("publication_generation", PangrovaType.INTEGER);
                String emptyId = fixture.create("empty");
                var empty = row(fixture.status(), "empty");
                assertCoverage(empty, "EMPTY", 0, 0, 1.0);
                assertThat(empty.getString("publication_snapshot_id")).isEqualTo("EMPTY");
                // A zero-file inventory cannot establish complete coverage
                // when the published generation reports nonzero aggregates.
                try (var connection = db.getConnection();
                     var update = connection.prepareStatement(
                             "UPDATE index_generation_manifests SET row_count=1,total_bytes=1 WHERE index_id=?")) {
                    update.setString(1, emptyId);
                    assertThat(update.executeUpdate()).isEqualTo(1);
                }
                var inconsistent = row(fixture.status(), "empty");
                assertThat(inconsistent.getString("coverage_status")).isEqualTo("INCONSISTENT");
                assertThat(inconsistent.getRaw("coverage_ratio")).isNull();

                appendIceberg(table, 10L);
                appendIceberg(table, 20L);
                String firstSnapshot = Long.toString(table.currentSnapshot().snapshotId());
                String full = fixture.create("full");
                var current = row(fixture.status(), "full");
                assertCoverage(current, firstSnapshot, 2, 2, 1.0);
                fixture.assertDigestMismatch();
                fixture.assertOwnerHeaderMismatch();
                assertThat(row(fixture.status(), "empty").getString("freshness_status")).isEqualTo("SOURCE_CHANGED");
                assertThat(row(fixture.status(), "empty").getRaw("coverage_ratio")).isNull();
                assertThat(fixture.indexes.findIndex(emptyId).orElseThrow().generation()).isZero();

                var legacy = fixture.statusFixture("legacy", full, 1, "unqualified-source-writer");
                var partial = fixture.statusFixture("partial", full, 1,
                        IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER);
                var legacyStatus = row(fixture.status(), legacy);
                assertThat(legacyStatus.getString("freshness_status")).isEqualTo("UNQUALIFIED");
                assertThat(legacyStatus.getRaw("published_source_objects")).isNull();
                assertThat(legacyStatus.getRaw("coverage_ratio")).isNull();
                var partialStatus = row(fixture.status(), partial);
                assertThat(partialStatus.getString("freshness_status")).isEqualTo("CURRENT_SOURCE");
                assertThat(partialStatus.getString("coverage_status")).isEqualTo("PARTIAL");
                assertThat(partialStatus.getRaw("covered_files")).isEqualTo(1L);
                assertThat(partialStatus.getRaw("current_files")).isEqualTo(2L);
                assertThat(partialStatus.getRaw("coverage_ratio")).isEqualTo(0.5);

                var old = fixture.execute("SHOW INDEXES ON cat.db.items", actor(TENANT, "builder"), fixture.indexes);
                assertThat(old.columnNames()).containsExactlyElementsOf(IndexDdlExecutor.SHOW_INDEX_COLUMNS);
                assertThat(row(old, "full").columnNames()).containsExactlyElementsOf(IndexDdlExecutor.SHOW_INDEX_COLUMNS);

                appendIceberg(table, 30L);
                String nextSnapshot = Long.toString(table.currentSnapshot().snapshotId());
                var drift = row(fixture.status(), "full");
                assertThat(drift.getString("state")).isEqualTo("READY");
                assertThat(drift.getString("freshness_status")).isEqualTo("SOURCE_CHANGED");
                assertThat(drift.getString("current_snapshot_id")).isEqualTo(nextSnapshot);
                assertThat(drift.getRaw("current_files")).isEqualTo(3L);
                assertThat(drift.getRaw("published_source_objects")).isEqualTo(2L);
                assertThat(drift.getRaw("covered_files")).isNull();
                assertThat(drift.getRaw("coverage_ratio")).isNull();

                fixture.rebuild("full");
                assertCoverage(row(fixture.status(), "full"), nextSnapshot, 3, 3, 1.0);
                fixture.assertRebuildInterleaving(full);
                fixture.assertSourceInterleaving(full, () -> appendIceberg(table, 40L));
                fixture.assertAuthorization();
            }
        }
    }

    @Test
    void paimonSelectedInventoryAndSnapshotDriftAreActual() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("index_status_paimon");
        var options = new Options();
        String warehouse = directory.resolve("paimon").toUri().toString();
        options.setString("warehouse", warehouse);
        var table = Identifier.create("db", "items");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(table, org.apache.paimon.schema.Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .option("bucket", "-1").option("file.format", "parquet").option("compaction.min.file-num", "50")
                    .build(), false);
            appendPaimon(catalog.getTable(table), 10L);
            appendPaimon(catalog.getTable(table), 20L);
            var connector = new PaimonConnectorFactory().create("cat", Map.of("warehouse", warehouse,
                    "temp-dir", directory.resolve("spill").toString()), Optional::empty);
            try (var fixture = new Fixture(db, connector, "paimon", directory.resolve("indexes"))) {
                fixture.create("paimon");
                assertCoverage(row(fixture.status(), "paimon"), "2", 2, 2, 1.0);
                appendPaimon(catalog.getTable(table), 30L);
                var drift = row(fixture.status(), "paimon");
                assertThat(drift.getString("freshness_status")).isEqualTo("SOURCE_CHANGED");
                assertThat(drift.getString("current_snapshot_id")).isEqualTo("3");
                assertThat(drift.getRaw("current_files")).isEqualTo(3L);
                assertThat(drift.getRaw("coverage_ratio")).isNull();
            }
        }
    }

    @Test
    void sameSnapshotAndPhysicalFileDoNotQualifyDifferentIcebergIncarnation() throws Exception {
        var db = (PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("index_status_incarnation");
        var configuration = new Configuration();
        try (var catalog = new JdbcCatalog(ignored -> new HadoopFileIO(configuration), null, true)) {
            catalog.initialize("cat", Map.of("uri", db.getURL(), "jdbc.user", db.getUser(),
                    "jdbc.password", Objects.toString(db.getPassword(), ""),
                    "warehouse", directory.resolve("jdbc").toUri().toString()));
            catalog.createNamespace(Namespace.of("db"));
            var identifier = TableIdentifier.of("db", "items");
            var table = catalog.createTable(identifier,
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            appendIceberg(table, 17L);
            String snapshot = Long.toString(table.currentSnapshot().snapshotId());
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(configuration), Set.of());
            try (var fixture = new Fixture(db, connector, "iceberg", directory.resolve("indexes"))) {
                String index = fixture.create("incarnation");
                assertCoverage(row(fixture.status(), "incarnation"), snapshot, 1, 1, 1.0);
                var previous = fixture.indexes.findActiveIndexGeneration(index).orElseThrow();
                var oldMappings = fixture.indexes.getIndexFileMappings(index);
                var fresh = TableMetadata.newTableMetadata(
                        table.schema(), table.spec(), table.location(), table.properties());
                var replacementMetadata = TableMetadata.buildFrom(fresh)
                        .setBranchSnapshot(table.currentSnapshot(), "main").build();
                String metadataPath = table.location() + "/metadata/new-owner.metadata.json";
                TableMetadataParser.write(replacementMetadata, table.io().newOutputFile(metadataPath));
                assertThat(catalog.dropTable(identifier, false)).isTrue();
                var replacement = catalog.registerTable(identifier, metadataPath);
                assertThat(Long.toString(replacement.currentSnapshot().snapshotId())).isEqualTo(snapshot);
                var changed = row(fixture.status(), "incarnation");
                assertThat(changed.getString("freshness_status")).isEqualTo("SOURCE_CHANGED");
                assertThat(changed.getString("current_snapshot_id")).isEqualTo(snapshot);
                assertThat(changed.getRaw("current_files")).isEqualTo(1L);
                assertThat(changed.getRaw("published_source_objects")).isEqualTo(1L);
                assertThat(changed.getRaw("coverage_ratio")).isNull();
                fixture.rebuild("incarnation");
                assertCoverage(row(fixture.status(), "incarnation"), snapshot, 1, 1, 1.0);
                assertThat(fixture.indexes.findActiveIndexGeneration(index).orElseThrow().sourceId())
                        .isNotEqualTo(previous.sourceId());
                assertThat(fixture.indexes.getIndexFileMappings(index)).containsAll(oldMappings);
            }
        }
    }

    @Test
    void nativeEmptyPublicationCapturesActualSelectedSourceIncarnation() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("index_status_native_empty");
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("iceberg").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                            Types.NestedField.optional(2, "embedding",
                                    Types.ListType.ofOptional(3, Types.FloatType.get()))));
            table.updateProperties().set("pangrova.vector.dimension.embedding", "3").commit();
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new Fixture(db, connector, "iceberg", directory.resolve("indexes"))) {
                var artifacts = GenerationAuthorityFixtures.artifacts();
                var jobs = artifacts.builds(db);
                var nativeService = new DurableIndexBuildService(jobs, fixture.indexes, fixture.registry,
                        NativeIndexOutputFixture.ROOT,
                        session -> fixture.resolver.forSession(session).resolveSnapshotPinProvider(),
                        NativeIndexOutputFixture::admit);
                var services = new IndexBuildServices(fixture.builds, nativeService);
                try (var ddl = new IndexDdlExecutor(
                        new IndexDdlContext(fixture.indexes, services, fixture.registry, fixture.resolver), fixture.access)) {
                    ddl.executeCreateIndex(new CreateIndexStatement("native_empty", SQL_TABLE, List.of("embedding"),
                            "VECTOR", false, Map.of("algorithm", "HNSW", "metric", "COSINE"), true),
                            actor(TENANT, "builder"));
                }
                var waiting = row(fixture.status(), "native_empty");
                assertThat(waiting.getString("freshness_status")).isEqualTo("NO_PUBLICATION");
                assertThat(waiting.getRaw("published_source_objects")).isNull();
                var keys = jobs.listReadyForPublication(10, Instant.now());
                assertThat(keys).hasSize(1);
                var key = keys.get(0);
                var job = jobs.findJob(TENANT, key.jobId()).orElseThrow();
                assertThat(job.expectedPages()).isZero();
                assertThat(jobs.loadCompleteOutputs(TENANT, key.jobId())).isEmpty();
                nativeService.validateSnapshotPin(job);
                var pin = jobs.findSnapshotPinForJob(TENANT, job.jobId()).orElseThrow();
                assertThat(pin.state()).isEqualTo(SnapshotPinState.PINNED);
                var executions = new GenerationExecutionFixtures(db);
                var claim = jobs.claimReadyForPublication(TENANT, key.jobId(),
                        executions.takeOwnership(TENANT, key.jobId(), "publisher", 7), 7,
                        Duration.ofSeconds(30), Instant.now()).orElseThrow();
                artifacts.indexPublications(db).publishClaimed(claim, "publisher", 7, Instant.now());
                var published = row(fixture.statusWithNative(nativeService), "native_empty");
                assertThat(published.getString("state")).isEqualTo("READY");
                assertThat(published.getString("current_snapshot_id")).isEqualTo("EMPTY");
                assertThat(job.dependencySet().nativeSourceIdentity("cat.db.items",
                        job.sourceSnapshot())).isPresent();
                assertCoverage(published, "EMPTY", 0, 0, 1.0);
                assertThat(published.getRaw("published_source_objects")).isEqualTo(0L);
                var active = fixture.indexes.findActiveIndexGeneration(job.artifactId()).orElseThrow();
                appendIceberg(table, 9L);
                assertThatThrownBy(() -> nativeService.validateSnapshotPin(job))
                        .isInstanceOf(GenerationSourceUnqualifiedException.class);
                assertThat(jobs.findSnapshotPinForJob(TENANT, job.jobId())).contains(pin);
                assertThat(fixture.indexes.findActiveIndexGeneration(job.artifactId())).contains(active);
                var declaration = table.schema();
                assertThat(catalog.dropTable(TableIdentifier.of("db", "items"), true)).isTrue();
                catalog.createTable(TableIdentifier.of("db", "items"), declaration);
                assertThatThrownBy(() -> nativeService.validateSnapshotPin(job))
                        .isInstanceOf(GenerationSourceUnqualifiedException.class);
                assertThat(jobs.findSnapshotPinForJob(TENANT, job.jobId())).contains(pin);
            }
        }
    }

    @Test
    void selectedNativeZeroPagePublicationAndSnapshotOnlyMetadataDifferOnActualIceberg() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("index_status_native_selected");
        var conf = new Configuration();
        try (var catalog = new HadoopCatalog(conf, directory.resolve("native-selected").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var name = TableIdentifier.of("db", "items");
            var table = catalog.createTable(name,
                    new Schema(Types.NestedField.required(1, "id", Types.StringType.get())));
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(conf), Set.of());
            try (var fixture = new Fixture(db, connector, "iceberg", directory.resolve("indexes"))) {
                var artifacts = GenerationAuthorityFixtures.artifacts();
                var jobs = artifacts.builds(db);
                var service = new DurableIndexBuildService(jobs, fixture.indexes, fixture.registry,
                        NativeIndexOutputFixture.ROOT,
                        session -> fixture.resolver.forSession(session).resolveSnapshotPinProvider(),
                        NativeIndexOutputFixture::admit);
                var caller = fixture.resolver.forSession(SessionContextConverter.toConnectorSession(
                        actor(TENANT, "builder"), "cat", "db"));
                var selected = caller.selectCurrentRead("cat", new SchemaTableName("db", "items")).orElseThrow();
                assertThat(selected.state()).isEqualTo(org.pangrova.connector.api.enums.ReadSnapshotState.EMPTY);
                String source = "cat.db.items";
                String snapshot = SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT;
                var sourceProof = new NativeSourceIdentity(selected.sourceIdentity(),
                        selected.physicalOwner().orElseThrow().identity());
                var dependencies = GenerationDependencySet.nativeSourceSnapshot(source, snapshot, sourceProof);
                String schema = IndexSchemaFingerprint.of(List.of("id"),
                        selected.schemaIdentity().orElseThrow().fields());
                // Zero-page metadata publication has no physical artifact, Worker
                // read/write or provider ACK. It proves the actual selected SDK
                // evidence and PostgreSQL manifest/ACTIVE contract only.
                var exact = publishZeroPageMetadata(fixture, "exact-native", schema, dependencies);
                var legacy = publishZeroPageMetadata(fixture, "snapshot-native", schema,
                        GenerationDependencySet.sourceSnapshot(source, snapshot));
                var status = fixture.statusWithNative(service);
                assertCoverage(row(status, "exact-native"), "EMPTY", 0, 0, 1.0);
                var unknown = row(status, "snapshot-native");
                assertThat(unknown.getString("freshness_status")).isEqualTo("UNQUALIFIED");
                assertThat(unknown.getRaw("published_source_objects")).isEqualTo(0L);
                assertThat(unknown.getRaw("coverage_ratio")).isNull();

                var descriptor = fixture.indexes.findIndex("exact-native").orElseThrow();
                var sourceReader = new NativeIndexPublicationSource(jobs);
                assertThat(sourceReader.sourceProof(descriptor, exact)).contains(sourceProof);
                assertThat(sourceReader.sourceProof(fixture.indexes.findIndex("snapshot-native").orElseThrow(),
                        legacy)).isEmpty();
                var other = new IndexGenerationManifest(exact.indexId(), exact.sourceId(), exact.scalarSourceAuthority(), exact.generation(),
                        exact.sourceSnapshot(), exact.artifactType(), exact.format(), exact.objectCount(),
                        exact.rowCount(), exact.totalBytes(), "0".repeat(64),
                        exact.publicationEpoch(), exact.publishedAt());
                // The correct source owner permits a fresh replacement only.
                // Damage in the index projection is not a read or coverage proof.
                assertThat(sourceReader.sourceProof(descriptor, other)).contains(sourceProof);

                // The same EMPTY snapshot token and name do not prove a new
                // incarnation is the source of this publication.
                var declaration = table.schema();
                assertThat(catalog.dropTable(name, true)).isTrue();
                table = catalog.createTable(name, declaration);
                var replacement = caller.selectCurrentRead("cat", new SchemaTableName("db", "items"))
                        .orElseThrow();
                assertThat(replacement.sourceIdentity()).isNotEqualTo(selected.sourceIdentity());
                var recreated = row(fixture.statusWithNative(service), "exact-native");
                assertThat(recreated.getString("current_snapshot_id")).isEqualTo("EMPTY");
                assertThat(recreated.getString("freshness_status")).isEqualTo("SOURCE_CHANGED");
                assertThat(recreated.getRaw("coverage_ratio")).isNull();

                appendIceberg(table, "later");
                var later = row(fixture.statusWithNative(service), "exact-native");
                assertThat(later.getString("freshness_status")).isEqualTo("SOURCE_CHANGED");
                assertThat(later.getRaw("current_files")).isEqualTo(1L);
                assertThat(later.getRaw("published_source_objects")).isEqualTo(0L);
                assertThat(later.getRaw("coverage_ratio")).isNull();
                assertThat(fixture.indexes.findActiveIndexGeneration(descriptor.indexId())).contains(exact);
            }
        }
    }

    private static IndexGenerationManifest publishZeroPageMetadata(Fixture fixture, String id,
            String schema, GenerationDependencySet dependencies) throws Exception {
        var artifacts = GenerationAuthorityFixtures.artifacts();
        var jobs = artifacts.builds(fixture.db);
        var executions = new GenerationExecutionFixtures(fixture.db);
        String source = "cat.db.items";
        String snapshot = SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT;
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var descriptor = new IndexDescriptor(id, id, "cat", "db", "items", List.of("id"),
                IndexType.INVERTED, Map.of("analyzer", "standard-v1"), IndexState.BUILDING,
                null, 0, snapshot, null, now, now, TENANT).withSourceSchemaFingerprint(schema);
        fixture.indexes.registerIndexWithBuildAuthority(descriptor, "builder");
        var scope = DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE);
        var grant = new GenerationDispatchSpec.ResourceGrant(4096, 1, 4096, 60_000);
        // The dedicated actual dispatch/catalog E2E above owns Native plan
        // qualification. This zero-page metadata fixture never executes a
        // plan or advertises a Native capability.
        var format = ArtifactFormatRef.newBuilder().setFormatId("pangrova.bm25.segment")
                .setMajorVersion(2).setSchemaSha256(ByteString.copyFrom(new byte[32]))
                .setWriterBuildId("metadata-only-fixture").build();
        var plan = new GenerationPlan(new byte[]{1}, "zero-page-metadata",
                CapabilityRef.getDefaultInstance(), format, RowLocatorContract.getDefaultInstance());
        String jobId = "job-" + id;
        GenerationJob job;
        GenerationDispatchSpec dispatch;
        if (dependencies.nativeSourceIdentity(source, snapshot).isPresent()) {
            var submission = NativeIndexSubmissionFixture.create(new DurableIndexBuildSubmission.Definition(
                    TENANT, "builder", jobId, descriptor, TABLE,
                    dependencies.nativeSourceIdentity(source, snapshot).orElseThrow(), plan,
                    GenerationOutputTypeIds.TEXT_INDEX, List.of(), List.of(), "0",
                    "s3://index-fixture/staging/" + jobId, jobId, grant, now));
            job = submission.job();
            dispatch = submission.dispatch();
            var output = OperatorBindingSet.parseFrom(dispatch.stageGraph().requireStage(0).bindingSetBytes())
                    .getBindings(0).getOutputArtifact();
            assertThat(output.getDependenciesList()).extracting(value -> value.getKind())
                    .containsExactly("SOURCE_OWNER", "SOURCE_SELECTION", "SOURCE_SNAPSHOT");
            var proof = dependencies.nativeSourceIdentity(source, snapshot).orElseThrow();
            assertThat(output.getDependencies(0).getVersion()).isEqualTo(proof.ownerIdentity());
            assertThat(output.getDependencies(1).getVersion()).isEqualTo(proof.selectedIdentity());
            assertThat(job.dependencySet()).isEqualTo(dependencies);
        } else {
            job = new GenerationJob(TENANT, jobId, id, GenerationOutputTypeIds.TEXT_INDEX, "0", source,
                    snapshot, GenerationExecutionKind.BUILD, dependencies, GenerationEmptyPartitionPolicy.ALLOW_ZERO_ROWS,
                    fixture.directory.resolve(jobId).toUri().toString(), format.getFormatId(), 2, 0,
                    "0".repeat(64), format.getWriterBuildId(), "", jobId, 0, 0, GenerationJobState.READY_TO_PUBLISH,
                    0, now, now, now);
            dispatch = GenerationDispatchSpecFactory.create(jobId,
                    GenerationStageGraphFactory.forArtifactPages(plan.planBytes(), new byte[]{1}, List.of(), List.of()),
                    TENANT, "builder", scope, grant);
        }
        jobs.createJob(job, dispatch, List.of());
        assertThat(jobs.findPublishedGeneration(TENANT, id, "0", snapshot)).isEmpty();
        var claimed = jobs.claimReadyForPublication(TENANT, jobId,
                executions.takeOwnership(TENANT, jobId, "publisher", 7), 7,
                Duration.ofSeconds(30), Instant.now()).orElseThrow();
        assertThat(jobs.loadCompleteOutputs(TENANT, jobId)).isEmpty();
        var published = artifacts.indexPublications(fixture.db).publishClaimed(
                claimed, "publisher", 7, Instant.now());
        assertThat(published.dependencySet()).isEqualTo(dependencies);
        assertThat(jobs.findPublishedGeneration(TENANT, id, "0", snapshot)).contains(published);
        var active = fixture.indexes.findActiveIndexGeneration(id).orElseThrow();
        assertThat(active.manifestSha256()).isEqualTo(published.manifestSha256());
        assertThat(active.objectCount()).isZero();
        return active;
    }

    private static void assertCoverage(TypedRow row, String snapshot, long total, long covered, double ratio) {
        assertThat(row.getString("freshness_status")).isEqualTo("CURRENT_SOURCE");
        assertThat(row.getString("coverage_status")).isEqualTo("COMPLETE");
        assertThat(row.getString("current_snapshot_id")).isEqualTo(snapshot);
        assertThat(row.getRaw("current_files")).isEqualTo(total);
        assertThat(row.getRaw("covered_files")).isEqualTo(covered);
        assertThat(row.getRaw("coverage_ratio")).isEqualTo(ratio);
    }

    private static TypedRow row(StatementResult result, String name) {
        return result.rows().stream().filter(row -> name.equals(row.getString("index_name"))).findFirst().orElseThrow();
    }

    private static void appendIceberg(Table table, Object id) throws Exception {
        String path = table.location() + "/data/" + id + ".parquet";
        try (var out = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", id);
            out.add(row);
        }
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                .withRecordCount(1).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build()).commit();
    }

    private static void appendPaimon(org.apache.paimon.table.Table table, long value) throws Exception {
        var write = table.newBatchWriteBuilder();
        try (var writer = write.newWrite(); var commit = write.newCommit()) {
            writer.write(GenericRow.of(value));
            commit.commit(writer.prepareCommit());
        }
    }

    private static QuerySession actor(String tenant, String principal) {
        return new QuerySession("index-status-" + principal, Map.of(),
                new UserIdentity(principal, Set.of(), Map.of(), Instant.EPOCH), tenant, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    @FunctionalInterface
    private interface SourceMutation {
        void run() throws Exception;
    }

    private static final class Fixture implements AutoCloseable {
        private final DataSource db;
        private final Path directory;
        private final JdbcIndexMetadataStore indexes;
        private final JdbcIndexBuildClaimRepository claims;
        private final CatalogRegistry registry;
        private final ConnectorAccessorResolver resolver;
        private final IndexBuildCoordinator builds;
        private final IndexBuildServices services;
        private final DynamicRbacAccessControl access;

        Fixture(DataSource db, Connector connector, String provider, Path directory) {
            this.db = db;
            this.directory = directory;
            indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
            claims = new JdbcIndexBuildClaimRepository(db);
            GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                    DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE));
            var tenants = new JdbcTenantStore(db);
            tenants.createTenant(new Tenant(
                    OTHER_TENANT, OTHER_TENANT, TenantStatus.ACTIVE,
                    null, List.of(), List.of(), null, Map.of(), Instant.EPOCH, "other-builder"));
            tenants.addUserToTenant(OTHER_TENANT, "other-builder", TenantRole.MEMBER);
            new JdbcRoleStore(db).grantRoleToUser(
                    UserRoleAssignment.of("other-builder", "artifact_builder"));
            access = new DynamicRbacAccessControl(new JdbcGrantStore(db), new JdbcRoleStore(db),
                    new RowLevelSecurityFilter(new JdbcRowPolicyStore(db)),
                    new ColumnMaskingProcessor(new JdbcColumnMaskStore(db)));
            registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, provider, CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT, OTHER_TENANT)));
            resolver = new ConnectorAccessorResolver(registry);
            var engines = new IndexEngineRegistry(List.of(new BTreeStrategyProvider()));
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(engines.providers()), true);
            var config = new IndexingConfig(directory.toUri().toString(), false, null, null);
            builds = new IndexBuildCoordinator(new IndexBuildContext(config, engines, new IndexStorageManager(),
                    serializer, claims, new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null);
            services = new IndexBuildServices(builds, null);
        }

        private IndexDdlExecutor ddl(IndexMetadataStore store) {
            return new IndexDdlExecutor(new IndexDdlContext(store, services, registry, resolver), access);
        }

        void assertDigestMismatch() throws SQLException {
            String id = create("digest_mismatch");
            try (var connection = db.getConnection();
                 var update = connection.prepareStatement(
                         "UPDATE index_generation_manifests SET manifest_sha256=? WHERE index_id=?")) {
                update.setString(1, "b".repeat(64));
                update.setString(2, id);
                assertThat(update.executeUpdate()).isEqualTo(1);
            }
            var status = row(status(), "digest_mismatch");
            assertThat(status.getString("freshness_status")).isEqualTo("CURRENT_SOURCE");
            assertThat(status.getString("coverage_status")).isEqualTo("INCONSISTENT");
            assertThat(status.getRaw("covered_files")).isEqualTo(2L);
            assertThat(status.getRaw("coverage_ratio")).isNull();
        }

        void assertOwnerHeaderMismatch() throws SQLException {
            String id = create("header_mismatch");
            try (var connection = db.getConnection();
                 var update = connection.prepareStatement(
                         "UPDATE index_generation_manifests SET scalar_source_authority_sha256=? WHERE index_id=?")) {
                update.setString(1, "c".repeat(64));
                update.setString(2, id);
                assertThat(update.executeUpdate()).isEqualTo(1);
            }
            var status = row(status(), "header_mismatch");
            assertThat(status.getString("freshness_status")).isEqualTo("UNQUALIFIED");
            assertThat(status.getRaw("published_source_objects")).isNull();
            assertThat(status.getRaw("coverage_ratio")).isNull();
        }

        String create(String name) {
            try (var ddl = ddl(indexes)) {
                ddl.executeCreateIndex(new CreateIndexStatement(name, SQL_TABLE, List.of("id"),
                        "BTREE", false, Map.of(), true), actor(TENANT, "builder"));
            }
            return indexes.findIndexesByTable(TENANT, "cat", "db", "items").stream()
                    .filter(index -> name.equals(index.indexName())).findFirst().orElseThrow().indexId();
        }

        void rebuild(String name) {
            try (var ddl = ddl(indexes)) {
                ddl.executeAlterIndex(new AlterIndexStatement(name, SQL_TABLE), actor(TENANT, "builder"));
            }
        }

        StatementResult status() { return execute(STATUS_SQL, actor(TENANT, "builder"), indexes); }

        StatementResult statusWithNative(DurableIndexBuildService nativeService) {
            var nativeServices = new IndexBuildServices(builds, nativeService);
            try (var ddl = new IndexDdlExecutor(new IndexDdlContext(indexes, nativeServices, registry, resolver), access)) {
                var session = actor(TENANT, "builder");
                return new ShowIndexesTask(ddl).execute((ShowIndexesStatement) PARSER.parse(STATUS_SQL),
                        new StatementExecutionContext(null, session.queryId(), session));
            }
        }


        StatementResult execute(String sql, QuerySession session, IndexMetadataStore store) {
            try (var ddl = ddl(store)) {
                return new ShowIndexesTask(ddl).execute((ShowIndexesStatement) PARSER.parse(sql),
                        new StatementExecutionContext(null, session.queryId(), session));
            }
        }

        String statusFixture(String name, String full, int count, String writer) throws Exception {
            var fullDescriptor = indexes.findIndex(full).orElseThrow();
            var active = indexes.findActiveIndexGeneration(full).orElseThrow();
            var caller = resolver.forSession(SessionContextConverter.toConnectorSession(
                    actor(TENANT, "builder"), "cat", "db"));
            var selected = caller.selectCurrentRead("cat", new SchemaTableName("db", "items")).orElseThrow();
            String id = "status-fixture-" + name;
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            var descriptor = new IndexDescriptor(id, name, "cat", "db", "items", List.of("id"),
                    IndexType.BTREE, Map.of(), IndexState.BUILDING, null, 0, active.sourceSnapshot(), null,
                    now, now, TENANT).withSourceSchemaFingerprint(IndexSchemaFingerprint.of(
                            List.of("id"), selected.schemaIdentity().orElseThrow().fields()));
            indexes.registerIndexWithBuildAuthority(descriptor, "builder");
            assertThat(claims.tryClaim(id, 0, "status-fixture", now)).isTrue();
            var mappings = indexes.getIndexFileMappings(full).stream()
                    .filter(mapping -> mapping.generation() == fullDescriptor.generation()).limit(count).toList();
            assertThat(mappings).hasSize(count);
            for (var mapping : mappings) {
                // The observed repository fixture uses a real copied scalar artifact,
                // never a fabricated Native result or an alternative public build path.
                Path path = directory.resolve(id).resolve(java.util.UUID.randomUUID() + ".idx");
                Files.createDirectories(path.getParent());
                Files.copy(Path.of(URI.create(mapping.indexFilePath())), path);
                indexes.registerIndexFile("status-fixture", new IndexFileMapping(id,
                        mapping.dataFilePath(), path.toUri().toString(), mapping.rowCount(), mapping.indexSizeBytes(),
                        mapping.checksum(), 0, active.sourceSnapshot(), 0, now, 0));
            }
            boolean qualified = IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER.equals(writer);
            String owner = caller.validateSelectedSourceOwner("cat", selected).orElseThrow().identity();
            indexes.publishIndexGeneration(new IndexPublicationRequest(id, qualified ? selected.sourceIdentity() : id,
                    owner, 0, active.sourceSnapshot(), "BTREE", IndexGenerationFormat.currentScalar(),
                    count, now, now.plusSeconds(1)));
            if (!qualified) {
                org.pangrova.coordinator.indexing.lifecycle.ScalarHistoricalPublicationFixture
                        .makeHistorical(db, id, writer);
            }
            return name;
        }

        void assertRebuildInterleaving(String id) {
            int before = indexes.findIndex(id).orElseThrow().generation();
            var proxy = interleaved(id, () -> rebuild("full"));
            var changed = row(execute(STATUS_SQL, actor(TENANT, "builder"), proxy), "full");
            assertThat(indexes.findIndex(id).orElseThrow().generation()).isEqualTo(before + 1);
            assertChanged(changed);
            assertThat(row(status(), "full").getString("coverage_status")).isEqualTo("COMPLETE");
        }

        void assertSourceInterleaving(String id, SourceMutation append) {
            var changed = row(execute(STATUS_SQL, actor(TENANT, "builder"), interleaved(id, append)), "full");
            assertChanged(changed);
            assertThat(row(status(), "full").getString("freshness_status")).isEqualTo("SOURCE_CHANGED");
        }

        private IndexMetadataStore interleaved(String id, SourceMutation mutation) {
            var once = new AtomicBoolean();
            return (IndexMetadataStore) Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                    new Class<?>[] {IndexMetadataStore.class}, (proxy, method, arguments) -> {
                        if (method.getName().equals("inspectScalarGeneration")
                                && arguments[0] instanceof IndexGenerationManifest manifest
                                && id.equals(manifest.indexId())
                                && once.compareAndSet(false, true)) {
                            // Actual mutation uses a separate thread/transaction and
                            // finishes before the old generation's mapping read.
                            CompletableFuture.runAsync(() -> {
                                try {
                                    mutation.run();
                                } catch (Exception failure) {
                                    throw new IllegalStateException(failure);
                                }
                            }).join();
                        }
                        try {
                            return method.invoke(indexes, arguments);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
        }

        private static void assertChanged(TypedRow row) {
            assertThat(row.getString("freshness_status")).isEqualTo("OBSERVATION_CHANGED");
            assertThat(row.getRaw("publication_generation")).isNull();
            assertThat(row.getRaw("current_files")).isNull();
            assertThat(row.getRaw("coverage_ratio")).isNull();
        }

        void assertAuthorization() {
            assertThatThrownBy(() -> execute(STATUS_SQL, actor(TENANT, "other"), indexes))
                    .isInstanceOf(AccessDeniedException.class);
            assertThat(execute(STATUS_SQL, actor(OTHER_TENANT, "other-builder"), indexes).rows()).isEmpty();

            var policies = new JdbcRowPolicyStore(db);
            policies.savePolicy(new RowPolicy(0, "index_status_rows", "cat", "db", "items",
                    "id >= 20", List.of("artifact_builder"), true, 1, null));
            assertRestricted();
            policies.getPolicies("cat", "db", "items").forEach(policy -> policies.deletePolicy(policy.policyId()));
            var masks = new JdbcColumnMaskStore(db);
            masks.saveColumnMask(new ColumnMask(0, "index_status_mask", "cat", "db", "items",
                    "id", "0", List.of("artifact_builder"), List.of(), true, null));
            assertRestricted();
        }

        private void assertRestricted() {
            var restricted = row(status(), "full");
            assertThat(restricted.getString("freshness_status")).isEqualTo("RESTRICTED");
            assertThat(restricted.getRaw("current_snapshot_id")).isNull();
            assertThat(restricted.getRaw("publication_generation")).isNull();
            assertThat(restricted.getRaw("published_source_objects")).isNull();
            assertThat(restricted.getRaw("coverage_ratio")).isNull();
            assertThat(row(execute("SHOW INDEXES ON cat.db.items", actor(TENANT, "builder"), indexes), "full")
                    .getString("state")).isEqualTo("READY");
        }

        @Override public void close() {
            builds.close();
            registry.shutdown();
        }
    }
}
