package org.pangrova.coordinator.feature;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.IcebergSplitManager;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Actual public snapshot metadata preparation with real retained Iceberg and durable query ownership. */
class TrainingDatasetSnapshotReadPreparationIntegrationTest {
    @TempDir Path warehouse;

    @Test
    void reopensTheExactPreparedReferenceAfterAnIndependentCommit() throws Exception {
        verify(MigratedPostgres.create(), warehouse, false);
    }

    @Test
    void reopensEachPublicSourceAtItsOriginalVersionAfterIndependentAppends() throws Exception {
        verify(MigratedPostgres.create(), warehouse, true);
    }

    static void verify(DataSource db, Path warehouse, boolean vector) throws Exception {
        try (var sdk = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            sdk.createNamespace(Namespace.of("raw"));
            var metadata = new IcebergMetadata(sdk, "lake");
            var caller = new QuerySession("public-reference", Map.of(),
                    new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var session = SessionContextConverter.toConnectorSession(caller, "lake", "raw");
            var source = DatasetRetainedSourceAuthorityIntegrationTest.createSource(sdk, metadata, session, "a");
            var manager = new IcebergSplitManager("lake", sdk, new IcebergExpressionToSubstrait(), metadata);
            var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of("warehouse", warehouse.toString()), "", Set.of("tenant-a"));
            var registry = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)),
                    new PostgresCatalogDeploymentRepository(db),
                    d -> new DatasetRetainedSourceAuthorityIntegrationTest.FixtureCatalog(
                            d, ignored -> metadata, manager), null, null);
            try {
                registry.register(descriptor);
                var sources = vector ? List.of(source,
                        DatasetRetainedSourceAuthorityIntegrationTest.createSource(sdk, metadata, session, "b"))
                        : List.of(source);
                DatasetServerEnrollmentFixture.verifyPublicSnapshot(db, registry, caller, sources, sdk);
            } finally {
                registry.shutdown();
            }
        }
    }
}
