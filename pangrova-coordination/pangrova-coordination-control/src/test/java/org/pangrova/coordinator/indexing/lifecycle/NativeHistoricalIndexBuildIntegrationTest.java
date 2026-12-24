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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.connector.iceberg.type.IcebergTypeMapper;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DurableIndexBuildService;
import org.pangrova.coordinator.indexing.ddl.NativeIndexOutputFixture;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.generation.api.enums.SnapshotPinState;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.planner.generation.Bm25GenerationPlanBuilder;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBindingSet;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Actual historical Iceberg Parquet declarations, real pin and PostgreSQL admission; no Native Worker claim. */
class NativeHistoricalIndexBuildIntegrationTest {
    private static final String INDEX = "cold-bm25";
    private static final String TENANT = "cold-index-tenant";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");

    @TempDir Path directory;

    @Test
    void historicalBuildUsesItsRetainedFieldInsteadOfTheCurrentSameNamedField() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("native_historical_schema");
        var indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        var jobs = GenerationAuthorityFixtures.artifacts().builds(db);
        GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.of("body"), TABLE));
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("historical").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "body", Types.StringType.get())));
            DataFile first = file(table, "retained", "historical text");
            table.newAppend().appendFile(first).commit();
            String snapshot = Long.toString(table.currentSnapshot().snapshotId());
            String retainedFingerprint = IndexSchemaFingerprint.of(List.of("body"),
                    IcebergTypeMapper.toPangrovaColumns(table.schema()));
            var retained = historicalDescriptor(INDEX, snapshot, retainedFingerprint);
            String admittedAttempt = UUID.randomUUID().toString();
            indexes.registerNativeIndex(retained, admittedAttempt, "builder");

            // Actual schema evolution: the original field remains physically present under a new
            // name; the live same-name field is a different allocation and a different SQL type.
            table.updateSchema().renameColumn("body", "previous_body").commit();
            table.updateSchema().addColumn("body", Types.LongType.get()).commit();
            var liveRow = GenericRecord.create(table.schema());
            liveRow.setField("previous_body", "new text");
            liveRow.setField("body", 17L);
            table.newAppend().appendFile(writeFile(table, "current", liveRow)).commit();
            assertThat(table.schema().findField("body").fieldId()).isNotEqualTo(1);
            assertThat(table.schema().findField("body").type()).isEqualTo(Types.LongType.get());
            assertThat(Long.toString(table.currentSnapshot().snapshotId())).isNotEqualTo(snapshot);

            String liveFingerprint = IndexSchemaFingerprint.of(List.of("body"),
                    IcebergTypeMapper.toPangrovaColumns(table.schema()));
            assertThat(liveFingerprint).isNotEqualTo(retainedFingerprint);
            var different = historicalDescriptor("different", snapshot, liveFingerprint);
            String differentAttempt = UUID.randomUUID().toString();
            indexes.registerNativeIndex(different, differentAttempt, "builder");

            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    definition -> new ConnectorCatalogHandle(definition, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            try {
                var resolver = new ConnectorAccessorResolver(registry);
                var service = new DurableIndexBuildService(jobs, indexes, registry,
                        NativeIndexOutputFixture.ROOT,
                        session -> resolver.forSession(session).resolveSnapshotPinProvider(), NativeIndexOutputFixture::admit);
                var session = historicalSession();
                String jobId = service.submit(retained, TABLE, session, admittedAttempt);
                assertThat(jobs.findJob(TENANT, jobId)).hasValueSatisfying(job -> {
                    assertThat(job.sourceSnapshot()).isEqualTo(snapshot);
                    assertThat(job.expectedPages()).isEqualTo(2);
                    assertThat(job.state()).isEqualTo(GenerationJobState.QUEUED);
                });
                assertThat(jobs.findDispatchSpec(TENANT, jobId).orElseThrow().stageGraph().stages().get(0).planBytes())
                        .isEqualTo(Bm25GenerationPlanBuilder.build(List.of("cat", "db", "items"), "body").planBytes());
                assertRetainedSplit(db, jobId, snapshot, first.path().toString());
                var owner = new SnapshotPinOwner(INDEX, 0, admittedAttempt);
                assertThat(jobs.findSnapshotPin(TENANT, owner.id()).orElseThrow().state())
                        .isEqualTo(SnapshotPinState.PINNED);
                assertThat(service.submit(retained, TABLE, session, admittedAttempt)).isEqualTo(jobId);
                assertThatThrownBy(() -> service.submit(different, TABLE, session, differentAttempt))
                        .hasMessageContaining("selected schema differs from its persisted declaration");
                var rejected = new SnapshotPinOwner(different.indexId(), 0, differentAttempt);
                assertThat(jobs.findSnapshotPin(TENANT, rejected.id())).hasValueSatisfying(intent -> {
                    assertThat(intent.state()).isEqualTo(SnapshotPinState.INTENDED);
                    assertThat(intent.jobId()).isNull();
                });
                // The rejection must not release the old accepted owner's independent read pin.
                var pins = new org.pangrova.connector.iceberg.IcebergMetadata(catalog, "cat")
                                .getScopedIndexSupport(StatementTestSessions.connector("cat", "db"))
                                .orElseThrow().getSnapshotPinProvider().orElseThrow();
                pins.validateSnapshotPin("cat", "db", "items", snapshot, owner);
            } finally {
                registry.shutdown();
            }
        }
    }

    @Test
    void vectorBuildUsesItsHistoricalDimensionRatherThanLiveProperties() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("native_historical_vector");
        var indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        var jobs = GenerationAuthorityFixtures.artifacts().builds(db);
        GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.of("embedding"), TABLE));
        String dimensionProperty = IcebergTypeMapper.VECTOR_DIMENSION_KEY_PREFIX + "embedding";
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("vectors").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.buildTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "embedding", Types.ListType.ofRequired(2, Types.FloatType.get()))))
                    .withProperties(Map.of(dimensionProperty, "3")).create();
            var oldRow = GenericRecord.create(table.schema());
            oldRow.setField("embedding", List.of(1.0f, 2.0f, 3.0f));
            var first = writeFile(table, "vector-retained", oldRow);
            table.newAppend().appendFile(first).commit();
            String snapshot = Long.toString(table.currentSnapshot().snapshotId());
            String historicalFingerprint = vectorFingerprint(table);
            var historical = vectorDescriptor("historical-vector", snapshot, historicalFingerprint, 3);
            String attempt = UUID.randomUUID().toString();
            indexes.registerNativeIndex(historical, attempt, "builder");

            // The physical list field identity is unchanged; the dimension is a separately
            // versioned declaration. Live dimension must never compile an older vector segment.
            table.updateProperties().set(dimensionProperty, "4").commit();
            var liveRow = GenericRecord.create(table.schema());
            liveRow.setField("embedding", List.of(1.0f, 2.0f, 3.0f, 4.0f));
            table.newAppend().appendFile(writeFile(table, "vector-current", liveRow)).commit();
            assertThat(table.schema().findField("embedding").fieldId()).isEqualTo(1);
            String liveFingerprint = vectorFingerprint(table);
            assertThat(liveFingerprint).isNotEqualTo(historicalFingerprint);
            var different = vectorDescriptor("current-vector", snapshot, liveFingerprint, 4);
            String differentAttempt = UUID.randomUUID().toString();
            indexes.registerNativeIndex(different, differentAttempt, "builder");

            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    definition -> new ConnectorCatalogHandle(definition, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            try {
                var resolver = new ConnectorAccessorResolver(registry);
                var service = new DurableIndexBuildService(jobs, indexes, registry,
                        NativeIndexOutputFixture.ROOT,
                        session -> resolver.forSession(session).resolveSnapshotPinProvider(), NativeIndexOutputFixture::admit);
                var session = historicalSession();
                String jobId = service.submit(historical, TABLE, session, attempt);
                assertThat(jobs.findJob(TENANT, jobId)).hasValueSatisfying(job -> {
                    assertThat(job.sourceSnapshot()).isEqualTo(snapshot);
                    assertThat(job.expectedPages()).isOne();
                    assertThat(job.state()).isEqualTo(GenerationJobState.QUEUED);
                });
                var bindings = OperatorBindingSet.parseFrom(jobs.findDispatchSpec(TENANT, jobId).orElseThrow()
                        .stageGraph().stages().get(0).template().bindingBytes());
                assertThat(bindings.getBindings(0).getOutputArtifact().getPropertiesList())
                        .filteredOn(property -> property.getName().equals("dimension")).singleElement()
                        .satisfies(property -> assertThat(property.getValue().getInt64Value()).isEqualTo(3));
                assertRetainedSplit(db, jobId, snapshot, first.path().toString());
                assertThatThrownBy(() -> service.submit(different, TABLE, session, differentAttempt))
                        .hasMessageContaining("selected schema differs from its persisted declaration");
                assertThat(jobs.findSnapshotPin(TENANT,
                        new SnapshotPinOwner(different.indexId(), 0, differentAttempt).id()))
                        .hasValueSatisfying(intent -> assertThat(intent.jobId()).isNull());
            } finally {
                registry.shutdown();
            }
        }
    }

    private static String vectorFingerprint(Table table) {
        return IndexSchemaFingerprint.of(List.of("embedding"),
                IcebergTypeMapper.toPangrovaColumns(table.schema(), table.properties()));
    }

    private static IndexDescriptor vectorDescriptor(String indexId, String snapshot, String fingerprint, int dimension) {
        Instant now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        return new IndexDescriptor(indexId, indexId, TABLE.catalog(), TABLE.schema(), TABLE.table(),
                List.of("embedding"), IndexType.VECTOR,
                Map.of("algorithm", "HNSW", "dimension", Integer.toString(dimension)),
                IndexState.BUILDING, null, 0, snapshot, null, now, now, TENANT)
                .withSourceSchemaFingerprint(fingerprint);
    }

    private static void assertRetainedSplit(DataSource db, String jobId, String snapshot, String filePath)
            throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT split_bytes FROM artifact_build_page_sources WHERE tenant_id=? AND job_id=?")) {
            statement.setString(1, TENANT);
            statement.setString(2, jobId);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var split = DataSplit.parseFrom(rows.getBytes(1));
                assertThat(split.getSourceId()).isEqualTo(TABLE.toString());
                assertThat(split.getSourceSnapshot()).isEqualTo(snapshot);
                assertThat(split.getOpaqueLocation()).isEqualTo(filePath);
                assertThat(DataSplitProtoCodec.fileDetail(split).getIceberg().getSnapshotId())
                        .isEqualTo(Long.parseLong(snapshot));
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static IndexDescriptor historicalDescriptor(String indexId, String snapshot, String fingerprint) {
        Instant now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        return new IndexDescriptor(indexId, indexId, TABLE.catalog(), TABLE.schema(), TABLE.table(),
                List.of("body"), IndexType.INVERTED, Map.of("algorithm", "BM25"),
                IndexState.BUILDING, null, 0, snapshot, null, now, now, TENANT)
                .withSourceSchemaFingerprint(fingerprint);
    }

    private static QuerySession historicalSession() {
        var user = new UserIdentity("builder", Set.of(), Map.of("tenant_id", TENANT), Instant.EPOCH);
        return new QuerySession("native-historical-query", Map.of(), user, TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static DataFile file(Table table, String label, String text) throws Exception {
        var row = GenericRecord.create(table.schema());
        row.setField("body", text);
        return writeFile(table, label, row);
    }

    private static DataFile writeFile(Table table, String label, GenericRecord row) throws Exception {
        String path = table.location() + "/data/" + label + ".parquet";
        try (var writer = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            writer.add(row);
        }
        return DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                .withRecordCount(1).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
    }
}
