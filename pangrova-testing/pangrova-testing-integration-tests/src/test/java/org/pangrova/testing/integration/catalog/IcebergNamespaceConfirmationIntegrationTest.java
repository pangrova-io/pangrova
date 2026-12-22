package org.pangrova.testing.integration.catalog;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.IcebergConnectorFactory;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.schema.SchemaEvolutionValidator;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.statement.CreateSchemaStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Both existing schema DDL callers confirm against the same real SDK namespace owner. */
public class IcebergNamespaceConfirmationIntegrationTest {
    @TempDir Path directory;

    @Test
    void sqlAndMetadataApiConfirmSdkNamespacesS3() throws Exception {
        exerciseS3(MigratedPostgres.create(), directory);
    }

    @Test
    void sqlAndMetadataApiConfirmSdkNamespacesOss() throws Exception {
        exerciseOss(MigratedPostgres.create(), directory);
    }

    static void exerciseS3(DataSource db, Path scratch) throws Exception {
        S3SdkWireFixture.exercise(scratch, "fixture-bucket", wire ->
                exercise(db, "s3", wire.wire().endpoint(), "us-west-1"));
    }

    static void exerciseOss(DataSource db, Path scratch) throws Exception {
        OssSdkWireFixture.exerciseDefaultTrust(scratch, "schema-confirm-oss", wire ->
                exercise(db, "oss", wire.wire().endpoint(), "cn-hangzhou"));
    }

    private static void exercise(DataSource db, String scheme, String endpoint, String region) throws Exception {
        String name = "schema_confirm_" + scheme;
        String prefix = "native.storage." + scheme + ".";
        var properties = new HashMap<>(Map.of("type", "jdbc", "warehouse", scheme + "://fixture-bucket/warehouse",
                prefix + "endpoint", endpoint, prefix + "region", region, prefix + "path-style-access", "true",
                prefix + "tls-enabled", "true", prefix + "access-key", "fixture", prefix + "secret-key", "fixture"));
        try (var connection = db.getConnection()) {
            properties.put("uri", connection.getMetaData().getURL().split("\\?", 2)[0]);
            properties.put("jdbc.user", connection.getMetaData().getUserName());
            properties.put("jdbc.schema-version", "V1");
            properties.put("jdbc.currentSchema", connection.getSchema());
            if (db instanceof org.postgresql.ds.PGSimpleDataSource pg && pg.getPassword() != null) {
                properties.put("jdbc.password", pg.getPassword());
            }
        }

        var factory = new IcebergConnectorFactory();
        var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                descriptor -> new ConnectorCatalogHandle(descriptor,
                        factory.create(descriptor.name(), descriptor.properties(), Optional::empty)), null, null);
        try {
            registry.register(new CatalogDescriptor(name, CatalogType.CONNECTOR, "iceberg",
                    CatalogState.ACTIVE, properties, "", Set.of("tenant-a")));
            var invalidations = new AtomicInteger();
            var ddl = new DdlExecutor(registry, null, invalidations::incrementAndGet);
            var user = new UserIdentity("statement-user", Set.of(), Map.of(), Instant.EPOCH);
            var context = new QuerySession("namespace-query", Map.of("catalog", name, "schema", "default"),
                    user, "tenant-a", Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var parser = new AntlrSqlParser();
            ddl.executeCreateSchema((CreateSchemaStatement) parser.parse("CREATE SCHEMA " + name + ".sql_ns"), context);
            ddl.executeCreateSchema((CreateSchemaStatement)
                    parser.parse("CREATE SCHEMA IF NOT EXISTS " + name + ".sql_ns"), context);
            assertThat(invalidations).hasValue(1);

            var metadata = new CatalogMetadata(registry, new TieredMetadataCache(), null, new SchemaEvolutionValidator());
            var session = new MetadataSessionContext("statement-user", name, "default", "UTC", "en",
                    Map.of(), "tenant-a", "", "namespace-api");
            metadata.createSchema(session, name, "api_ns", Map.of("comment", "original catalog API"));
            assertThat(metadata.listSchemas(session, name)).contains("sql_ns", "api_ns");

            // Fresh official Iceberg JDBC catalog is the independent namespace oracle.
            try (var oracle = new JdbcCatalog(ignored -> new HadoopFileIO(new Configuration()), null, true)) {
                oracle.initialize(name, properties);
                assertThat(oracle.listNamespaces()).contains(Namespace.of("sql_ns"), Namespace.of("api_ns"));
                assertThat(oracle.loadNamespaceMetadata(Namespace.of("api_ns")))
                        .containsEntry("comment", "original catalog API");
            }
        } finally {
            registry.shutdown();
        }
    }
}
