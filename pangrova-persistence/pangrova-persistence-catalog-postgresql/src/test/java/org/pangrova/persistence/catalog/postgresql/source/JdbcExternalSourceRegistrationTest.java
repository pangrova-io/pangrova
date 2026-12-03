package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcExternalSourceRegistrationTest {
    @TempDir Path root;

    @Test
    void registrationIsExactReadOnlyMetadataAndArbitratesManagedNames() throws Exception {
        var source = MigratedPostgres.create();
        var deployment = new SourceCatalogDeployment("external", UUID.randomUUID().toString(), 1);
        var warehouse = root.resolve("managed");
        var externalRoot = root.resolve("external");
        var dataset = Files.createDirectories(externalRoot.resolve("dataset.lance"));
        var sentinel = Files.writeString(dataset.resolve("original"), "unchanged");
        try (var connection = source.getConnection();
             var statement = connection.prepareStatement(
                     "INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision) "
                             + "VALUES (?,'CONNECTOR','lance','ACTIVE',"
                             + "jsonb_build_object('warehouse',?::text,'external_read_root',?::text),?,1)")) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, warehouse.toString());
            statement.setString(3, externalRoot.toString());
            statement.setString(4, deployment.incarnation());
            statement.executeUpdate();
        }
        var authority = new JdbcManagedSourceCatalog(source, deployment,
                ignored -> { throw new AssertionError("External metadata must not enter write ownership"); },
                (connection, execution, owner, incarnation, fence) -> { throw new AssertionError(); },
                new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) { throw new AssertionError(); }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) { throw new AssertionError(); }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
        authority.createSchema("tenant", "db");
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "dataset"));
        var descriptor = new ExternalSourceRegistration(key, "first", dataset.toString(),
                3, new byte[32], new byte[32], new byte[]{1}, 1);
        authority.registerExternal(descriptor);
        authority.registerExternal(descriptor);
        assertThat(authority.loadExternal(key).orElseThrow().sameRegistration(descriptor)).isTrue();
        assertThat(authority.load(key)).isEmpty();
        assertThat(authority.loadExternal(new SourceTableKey("other", key.table()))).isEmpty();
        var differentVersion = new ExternalSourceRegistration(key, "first", dataset.toString(), 4,
                new byte[32], new byte[32], new byte[]{1}, 1);
        assertThatThrownBy(() -> authority.registerExternal(differentVersion))
                .isInstanceOf(IllegalStateException.class);
        var managed = new SourceTableState(key, "managed-id", warehouse.resolve("managed.lance").toString(),
                1, 1, 0, 0, new byte[32], new byte[]{2});
        assertThatThrownBy(() -> authority.create(managed)).isInstanceOf(IllegalStateException.class);
        authority.unregisterExternal(descriptor);
        authority.unregisterExternal(descriptor);
        assertThat(authority.loadExternal(key)).isEmpty();
        assertThat(Files.readString(sentinel)).isEqualTo("unchanged");
        assertThatThrownBy(() -> authority.registerExternal(descriptor)).isInstanceOf(IllegalStateException.class);
        authority.create(managed);
        var replacement = new ExternalSourceRegistration(key, "second", dataset.toString(),
                3, new byte[32], new byte[32], new byte[]{1}, 1);
        assertThatThrownBy(() -> authority.registerExternal(replacement)).isInstanceOf(IllegalStateException.class);
        assertThat(authority.load(key)).isPresent();
        authority.drop(managed);
        authority.registerExternal(replacement);
        authority.unregisterExternal(descriptor);
        assertThat(authority.loadExternal(key).orElseThrow().sameRegistration(replacement)).isTrue();
        var outside = new ExternalSourceRegistration(
                new SourceTableKey("tenant", new SchemaTableName("db", "outside")), "outside",
                warehouse.resolve("existing.lance").toString(), 3, new byte[32], new byte[32], new byte[]{1}, 1);
        assertThatThrownBy(() -> authority.registerExternal(outside)).isInstanceOf(SecurityException.class);
        var competingKey = new SourceTableKey("tenant", new SchemaTableName("db", "competing"));
        var competingManaged = new SourceTableState(competingKey, "competing-managed",
                warehouse.resolve("competing.lance").toString(), 1, 1, 0, 0, new byte[32], new byte[]{3});
        var competingExternal = new ExternalSourceRegistration(competingKey, "competing-external",
                dataset.toString(), 3, new byte[32], new byte[32], new byte[]{4}, 1);
        var start = new java.util.concurrent.CountDownLatch(1);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var managedWinner = executor.submit(() -> attempt(start, () -> authority.create(competingManaged)));
            var externalWinner = executor.submit(() -> attempt(start, () -> authority.registerExternal(competingExternal)));
            start.countDown();
            assertThat(managedWinner.get(10, java.util.concurrent.TimeUnit.SECONDS)
                    ^ externalWinner.get(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(authority.load(competingKey).isPresent()
                    ^ authority.loadExternal(competingKey).isPresent()).isTrue();
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        }
        try (var connection = source.getConnection();
             var statement = connection.createStatement();
             var result = statement.executeQuery("SELECT count(*) FROM managed_source_publications")) {
            assertThat(result.next()).isTrue();
            assertThat(result.getLong(1)).isZero();
        }
    }
    private static boolean attempt(java.util.concurrent.CountDownLatch start, Runnable action)
            throws InterruptedException {
        start.await();
        try {
            action.run();
            return true;
        } catch (IllegalStateException conflict) {
            return false;
        }
    }
}
