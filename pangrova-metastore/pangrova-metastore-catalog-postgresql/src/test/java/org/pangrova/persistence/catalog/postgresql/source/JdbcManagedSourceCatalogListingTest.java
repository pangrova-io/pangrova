package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.sql.Connection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Bounded keyset reads of managed schemas and table heads against a real migrated PostgreSQL. */
class JdbcManagedSourceCatalogListingTest {

    @Test
    void schemaAndTablePagesContinueExactlyOnceFromTheirCursor() throws Exception {
        var source = MigratedPostgres.create();
        var deployment = new SourceCatalogDeployment("listing", UUID.randomUUID().toString(), 1);
        try (var connection = source.getConnection(); var statement = connection.prepareStatement(
                "INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision) "
                        + "VALUES ('listing','CONNECTOR','lance','ACTIVE','{\"warehouse\":\"/tmp/listing\"}',?,1)")) {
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

        for (String schema : List.of("alpha", "beta", "gamma")) {
            authority.createSchema("tenant", schema);
        }
        authority.createSchema("other", "alpha");
        for (String table : List.of("t1", "t2", "t3")) {
            authority.create(head("tenant", "alpha", table));
        }
        authority.create(head("tenant", "beta", "t4"));

        assertThat(authority.listSchemas("tenant", "", 2)).containsExactly("alpha", "beta");
        assertThat(authority.listSchemas("tenant", "beta", 2)).containsExactly("gamma");
        assertThat(authority.listSchemas("tenant", "gamma", 2)).isEmpty();
        assertThat(authority.listSchemas("tenant", "", 10)).containsExactly("alpha", "beta", "gamma");
        assertThat(authority.listSchemas("other", "", 10)).containsExactly("alpha");

        assertThat(authority.schemaExists("tenant", "alpha")).isTrue();
        assertThat(authority.schemaExists("tenant", "delta")).isFalse();
        assertThat(authority.schemaExists("other", "beta")).isFalse();

        var start = new SchemaTableName("", "");
        assertThat(authority.listTables("tenant", Optional.empty(), start, 2))
                .containsExactly(new SchemaTableName("alpha", "t1"), new SchemaTableName("alpha", "t2"));
        assertThat(authority.listTables("tenant", Optional.empty(), new SchemaTableName("alpha", "t2"), 2))
                .containsExactly(new SchemaTableName("alpha", "t3"), new SchemaTableName("beta", "t4"));
        assertThat(authority.listTables("tenant", Optional.empty(), new SchemaTableName("beta", "t4"), 2)).isEmpty();
        assertThat(authority.listTables("tenant", Optional.empty(), null, 10))
                .containsExactly(new SchemaTableName("alpha", "t1"), new SchemaTableName("alpha", "t2"),
                        new SchemaTableName("alpha", "t3"), new SchemaTableName("beta", "t4"));
        assertThat(authority.listTables("other", Optional.empty(), start, 10)).isEmpty();

        assertThat(authority.listTables("tenant", Optional.of("alpha"), start, 2))
                .containsExactly(new SchemaTableName("alpha", "t1"), new SchemaTableName("alpha", "t2"));
        assertThat(authority.listTables("tenant", Optional.of("alpha"), new SchemaTableName("alpha", "t2"), 2))
                .containsExactly(new SchemaTableName("alpha", "t3"));
        assertThat(authority.listTables("tenant", Optional.of("gamma"), start, 2)).isEmpty();

        assertThatThrownBy(() -> authority.listSchemas("tenant", "", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> authority.listTables("tenant", Optional.empty(), start,
                ManagedSourceCatalog.MAX_LISTING_PAGE + 1)).isInstanceOf(IllegalArgumentException.class);
    }

    private static SourceTableState head(String tenant, String schema, String table) {
        byte[] schemaSha256 = new byte[32];
        java.util.Arrays.fill(schemaSha256, (byte) table.charAt(1));
        return new SourceTableState(new SourceTableKey(tenant, new SchemaTableName(schema, table)),
                schema + "-" + table + "-id", "/tmp/listing/" + schema + "/" + table + ".lance",
                1, 1, 0, 0, schemaSha256, new byte[] {(byte) table.charAt(1)});
    }
}
