package org.pangrova.coordinator.indexing.ddl;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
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
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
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
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Actual SDK reference release requires the durable PostgreSQL attempt owner and terminal drain. */
class DeferredSnapshotPinAuthorityIntegrationTest {
    private static final String TENANT = "pin-authority";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");

    @TempDir Path directory;

    @Test
    void drainedDurableOwnerReleasesButUnrecordedCanonicalOwnerIsRetained() throws Exception {
        exercise(SharedPostgresContainer.migratedDataSource("deferred_pin_authority"));
    }

    void exercise(javax.sql.DataSource db) throws Exception {
        var indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        var claims = new JdbcIndexBuildClaimRepository(db);
        GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE));
        var configuration = new Configuration();
        try (var catalog = new HadoopCatalog(configuration, directory.resolve("warehouse").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            String path = table.location() + "/data/items.parquet";
            try (var out = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create).build()) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", 17L);
                out.add(row);
            }
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                    .withRecordCount(1).withFileSizeInBytes(table.io().newInputFile(path).getLength()).build()).commit();
            String snapshot = Long.toString(table.currentSnapshot().snapshotId());
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(configuration), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            try {
                var resolver = new ConnectorAccessorResolver(registry);
                var actor = new QuerySession("pin-authority", Map.of(),
                        new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                        new OtelExecutionTraceContextFactory().capture(),
                        new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                        java.util.Map.of(), false, java.util.OptionalLong.empty(),
                        java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
                var raw = resolver.forSession(SessionContextConverter.toConnectorSession(actor, "cat", "db"))
                        .resolveSnapshotPinProvider();
                var deferred = new DeferredSnapshotPinProvider(indexes, null, resolver);
                Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
                String index = "controlled-index";
                var descriptor = new IndexDescriptor(index, "by_id", "cat", "db", "items", List.of("id"),
                        IndexType.BTREE, Map.of(), IndexState.BUILDING, null, 0,
                        snapshot, null, now, now, TENANT);
                indexes.registerIndexWithBuildAuthority(descriptor, "builder");
                var owner = new SnapshotPinOwner(index, 0, "known-attempt");
                assertThat(claims.tryClaim(index, 0, owner.attemptId(), now)).isTrue();
                var scoped = IndexSourceAuthority.forDescriptor(indexes, null, resolver, descriptor);
                var physicalOwner = scoped.validateSelectedSourceOwner("cat", scoped.selectScalarRead(descriptor))
                        .orElseThrow();
                deferred.pinScalarSnapshot("cat", "db", "items", snapshot, owner, physicalOwner);
                assertThat(indexes.findScalarSnapshotPin(owner).orElseThrow().state()).isEqualTo("INTENDED");
                assertThat(indexes.findScalarSnapshotPin(owner).orElseThrow().physicalOwner())
                        .contains(physicalOwner);
                raw.validateSnapshotPin("cat", "db", "items", snapshot, owner);
                assertThatThrownBy(() -> deferred.unpinSnapshot("cat", "db", "items", snapshot, owner))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("drain/terminal proof");
                raw.validateSnapshotPin("cat", "db", "items", snapshot, owner);

                var independent = new SnapshotPinOwner("independent-index", 1, "other-attempt");
                var unrecorded = new SnapshotPinOwner(index, 0, "unrecorded-attempt");
                raw.pinSnapshot("cat", "db", "items", snapshot, independent);
                raw.pinSnapshot("cat", "db", "items", snapshot, unrecorded);
                assertThat(indexes.findScalarSnapshotPin(unrecorded)).isEmpty();

                // Actual owner drain, claim release and terminal descriptor.
                deferred.markBuildDrained(owner, snapshot);
                assertThat(claims.release(index, 0, owner.attemptId())).isTrue();
                indexes.dropIndex(index, now.plus(1, ChronoUnit.SECONDS));
                deferred.unpinSnapshot("cat", "db", "items", snapshot, owner);
                deferred.unpinSnapshot("cat", "db", "items", snapshot, owner);
                assertThat(indexes.findScalarSnapshotPin(owner).orElseThrow().state()).isEqualTo("RELEASED");
                assertThat(raw.getSnapshotPinsForIndex("cat", "db", "items", index))
                        .containsExactly(new SnapshotPinReference(snapshot, unrecorded));
                assertThatThrownBy(() -> deferred.unpinSnapshot("cat", "db", "items", snapshot, unrecorded))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("no durable owner");
                raw.validateSnapshotPin("cat", "db", "items", snapshot, unrecorded);
                raw.validateSnapshotPin("cat", "db", "items", snapshot, independent);
                assertThat(indexes.findIndex(index).orElseThrow().state()).isEqualTo(IndexState.DROPPED);
                assertThat(indexes.findScalarSnapshotPin(unrecorded)).isEmpty();
            } finally {
                registry.shutdown();
            }
        }
    }
}
