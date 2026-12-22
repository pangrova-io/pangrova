package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual DB CAS of a version-zero definition, without a Native publication. */
class JdbcUnpublishedSourceDefinitionTest {
    @Test
    void definitionCasFencesStaleWritersAndUnresolvedCandidates() throws Exception {
        var source = MigratedPostgres.create();
        var deployment = new SourceCatalogDeployment("schema_evolution", UUID.randomUUID().toString(), 1);
        try (var connection = source.getConnection(); var statement = connection.prepareStatement(
                "INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision) "
                        + "VALUES ('schema_evolution','CONNECTOR','lance','ACTIVE',"
                        + "'{\"warehouse\":\"/tmp/schema-evolution\"}',?,1)")) {
            statement.setString(1, deployment.incarnation());
            statement.executeUpdate();
        }
        var authority = new JdbcManagedSourceCatalog(source, deployment, ignored -> { throw new AssertionError(); },
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) { throw new AssertionError(); }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) { throw new AssertionError(); }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
        var original = state(key, 1, 0, (byte) 1);
        var added = state(key, 2, 0, (byte) 2);
        var renamed = state(key, 3, 0, (byte) 3);
        authority.createSchema("tenant", "db");
        authority.create(original);
        authority.replaceUnpublishedDefinition(original, added);
        assertThat(authority.load(key).orElseThrow().schemaSha256()).isEqualTo(added.schemaSha256());
        assertThat(authority.load(key).orElseThrow().payload()).isEqualTo(added.payload());
        assertThatThrownBy(() -> authority.replaceUnpublishedDefinition(original, added))
                .isInstanceOf(RuntimeException.class);
        try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,
                    intent_owner_id,intent_owner_incarnation,intent_owner_token)
                VALUES(repeat('a',64),'unresolved','schema_evolution',?,1,'tenant','db','records','table-id',
                    '/tmp/schema-evolution/table.lance',1,2,0,'PREPARING','candidate',1,?,'owner','inc',1)
                """)) {
            statement.setString(1, deployment.incarnation());
            statement.setBytes(2, added.schemaSha256());
            statement.executeUpdate();
        }
        assertThatThrownBy(() -> authority.replaceUnpublishedDefinition(added, renamed))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("unresolved or accepted");
        assertThat(authority.load(key).orElseThrow().revision()).isEqualTo(2);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("UPDATE managed_source_publications SET state='ABORTED' WHERE execution_id='unresolved'");
        }
        authority.replaceUnpublishedDefinition(added, renamed);
        assertThat(authority.load(key).orElseThrow().revision()).isEqualTo(3);
        assertThatThrownBy(() -> authority.replaceUnpublishedDefinition(state(key, 3, 1, (byte) 3),
                        state(key, 4, 1, (byte) 4))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void ordinaryExecutionCannotReserveASecondVersionOrClaimTheInitializationPhase() throws Exception {
        var source = MigratedPostgres.create();
        try (var connection = source.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,
                    intent_owner_id,intent_owner_incarnation,intent_owner_token,realtime_initialization)
                VALUES(?,'ordinary','catalog','original',1,'tenant','db','events','table-id',
                    's3://bucket/table.lance',1,1,?,'PREPARING','candidate',?,sha256('schema'::bytea),'owner','inc',1,?)
                """); var update = connection.createStatement()) {
            insert.setString(1, "a".repeat(64));
            insert.setLong(2, 0);
            insert.setLong(3, 1);
            insert.setBoolean(4, false);
            assertThat(insert.executeUpdate()).isOne();
            insert.setString(1, "b".repeat(64));
            insert.setLong(2, 1);
            insert.setLong(3, 2);
            assertThatThrownBy(insert::executeUpdate).isInstanceOfSatisfying(SQLException.class,
                    error -> assertThat(error.getSQLState()).isEqualTo("23505"));
            insert.setBoolean(4, true);
            assertThatThrownBy(insert::executeUpdate).isInstanceOf(SQLException.class)
                    .hasMessageContaining("Publication phase cannot be supplied");
            assertThatThrownBy(() -> update.executeUpdate("UPDATE managed_source_publications "
                    + "SET realtime_initialization=true WHERE execution_id='ordinary'"))
                    .isInstanceOf(SQLException.class).hasMessageContaining("original execution phase are immutable");
        }
    }

    private static SourceTableState state(SourceTableKey key, long revision, long version, byte value) {
        byte[] schema = new byte[32];
        java.util.Arrays.fill(schema, value);
        return new SourceTableState(key, "table-id", "/tmp/schema-evolution/table.lance", 1, revision,
                version, 0, schema, new byte[]{value});
    }
}
