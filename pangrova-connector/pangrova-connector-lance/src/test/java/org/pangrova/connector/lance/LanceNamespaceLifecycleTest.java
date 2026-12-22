package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.WriteParams;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real namespace authority and independent official Lance SDK preservation oracle. */
class LanceNamespaceLifecycleTest {
    @TempDir Path root;

    @Test
    void namespaceLifecycleIsAtomicAndMetadataOnly() throws Exception {
        verify(MigratedPostgres.create(), root);
    }

    static void verify(DataSource source, Path root) throws Exception {
        var deployment = new SourceCatalogDeployment("namespace_" + UUID.randomUUID().toString().replace("-", ""),
                UUID.randomUUID().toString(), 1);
        var managed = root.resolve("managed");
        var external = root.resolve("external");
        try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                VALUES (?,'CONNECTOR','lance','ACTIVE',jsonb_build_object('warehouse',?::text,'external_read_root',?::text),?,1)
                """)) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, managed.toString());
            statement.setString(3, external.toString());
            statement.setString(4, deployment.incarnation());
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
        var authority = authority(source, deployment);
        var store = new LanceCatalogStore(authority);
        var metadata = metadata(deployment, managed, store);
        var session = LanceSplitManagerTest.session("tenant-a");
        var other = LanceSplitManagerTest.session("tenant-b");
        verifyAtomicCreate(metadata, session);
        metadata.createSchema(other, "Exact", Map.of());
        assertThat(metadata.hasExactSchemaName(session, "Exact")).isTrue();
        assertThat(metadata.hasExactSchemaName(session, "exact")).isFalse();
        assertThat(metadata.hasExactSchemaName(session, " ")).isFalse();
        var column = new LanceColumn("id", PangrovaType.BIGINT,
                PangrovaTypeConverter.toType(PangrovaType.BIGINT).getTypeSignature());
        var head = new LanceTableHandle(deployment.catalog(), "tenant-a", new SchemaTableName("Exact", "managed"),
                "managed-id", managed.resolve("dataset.lance").toString(), List.of(column), Map.of(), new byte[32], 0, 1, 0);
        store.create(head);
        assertThatThrownBy(() -> metadata.dropSchema(session, "Exact")).isInstanceOf(SchemaNotEmptyException.class);
        assertThat(metadata.getTableHandle(session, head.table())).isEqualTo(head);
        var otherSpelling = new LanceTableHandle(deployment.catalog(), "tenant-a", new SchemaTableName("Exact", "Managed"),
                "managed-case-id", managed.resolve("other.lance").toString(), List.of(column), Map.of(),
                new byte[32], 0, 1, 0);
        store.create(otherSpelling);
        verifyExactLookup(deployment, managed, authority, session, head, otherSpelling);
        store.drop(otherSpelling);
        store.drop(head);
        verifyExternalObjects(authority, metadata, session, external);
        var reopened = metadata(deployment, managed, new LanceCatalogStore(authority(source, deployment)));
        assertThat(reopened.hasExactSchemaName(session, "Exact")).isFalse();
        assertThat(reopened.hasExactSchemaName(other, "Exact")).isTrue();
        assertThatThrownBy(() -> reopened.dropSchema(session, "Exact")).isInstanceOf(SchemaNotFoundException.class);
        reopened.createSchema(session, "Exact", Map.of());
        assertThat(reopened.schemaProperties(session, "Exact")).isEmpty();
        reopened.dropSchema(session, "Exact");
    }

    private static void verifyExactLookup(SourceCatalogDeployment deployment, Path managed,
            JdbcManagedSourceCatalog authority, ConnectorSession session,
            LanceTableHandle first, LanceTableHandle second) {
        var operations = new java.util.ArrayList<String>();
        // Count the metadata authority methods while still executing real PostgreSQL point lookups.
        var observed = (ManagedSourceCatalog) java.lang.reflect.Proxy.newProxyInstance(
                ManagedSourceCatalog.class.getClassLoader(), new Class<?>[]{ManagedSourceCatalog.class},
                (proxy, method, arguments) -> {
                    if (Set.of("load", "listTables", "listSchemas").contains(method.getName())) {
                        operations.add(method.getName());
                    }
                    try {
                        return method.invoke(authority, arguments);
                    } catch (java.lang.reflect.InvocationTargetException invocation) {
                        throw invocation.getCause();
                    }
                });
        var lookup = metadata(deployment, managed, new LanceCatalogStore(observed, 1));
        assertThat(lookup.supportsExactTableNameLookup()).isTrue();
        assertThat(lookup.discoverRead(session, first.table()).handle()).isEqualTo(first);
        assertThat(lookup.discoverRead(session, second.table()).handle()).isEqualTo(second);
        assertThat(lookup.discoverRead(session, new SchemaTableName("Exact", "MANAGED"))).isNull();
        assertThat(operations).containsExactly("load", "load", "load");
    }

    private static void verifyAtomicCreate(LanceMetadata metadata, ConnectorSession session) throws Exception {
        var start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> attemptCreate(metadata, session, start));
            var second = executor.submit(() -> attemptCreate(metadata, session, start));
            start.countDown();
            assertThat(first.get(10, TimeUnit.SECONDS) ^ second.get(10, TimeUnit.SECONDS)).isTrue();
            assertThat(metadata.listSchemaNames(session)).containsExactly("Exact");
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static boolean attemptCreate(LanceMetadata metadata, ConnectorSession session, CountDownLatch start)
            throws InterruptedException {
        start.await();
        try {
            metadata.createSchema(session, "Exact", Map.of());
            return true;
        } catch (SchemaAlreadyExistsException duplicate) {
            return false;
        }
    }

    private static void verifyExternalObjects(JdbcManagedSourceCatalog authority, LanceMetadata metadata,
            ConnectorSession session, Path external) throws Exception {
        java.nio.file.Files.createDirectories(external);
        var uri = external.resolve("dataset.lance").toString();
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(64, true))));
        try (var allocator = new RootAllocator();
                var dataset = Dataset.create(allocator, uri, schema, new WriteParams.Builder().build())) {
            var key = new SourceTableKey("tenant-a", new SchemaTableName("Exact", "external"));
            // This is a catalog namespace test, not Native qualification of a registration descriptor.
            byte[] token = MessageDigest.getInstance("SHA-256").digest(schema.serializeAsMessage());
            var registration = new ExternalSourceRegistration(key, "registration-id", uri, dataset.version(),
                    token, new byte[32], new byte[]{1}, 1);
            authority.registerExternal(registration);
            assertThatThrownBy(() -> metadata.dropSchema(session, "Exact")).isInstanceOf(SchemaNotEmptyException.class);
            assertThat(authority.loadExternal(key)).isPresent();
            authority.unregisterExternal(registration);
            metadata.dropSchema(session, "Exact");
            try (var reopened = Dataset.open(uri, allocator)) {
                assertThat(reopened.version()).isEqualTo(dataset.version());
                assertThat(reopened.getSchema()).isEqualTo(schema);
                assertThat(reopened.countRows()).isZero();
            }
        }
    }

    private static LanceMetadata metadata(SourceCatalogDeployment deployment, Path managed, LanceCatalogStore store) {
        return new LanceMetadata(deployment.catalog(), managed.toString(), () -> store, Optional.empty());
    }

    private static JdbcManagedSourceCatalog authority(DataSource source, SourceCatalogDeployment deployment) {
        return new JdbcManagedSourceCatalog(source, deployment, ignored -> { throw new AssertionError(); },
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal, Set<String> names) {
                        throw new AssertionError();
                    }
                    @Override public void requireCurrent(Connection connection, String principal, List<ModelSnapshot> expected) {
                        throw new AssertionError();
                    }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
    }
}
