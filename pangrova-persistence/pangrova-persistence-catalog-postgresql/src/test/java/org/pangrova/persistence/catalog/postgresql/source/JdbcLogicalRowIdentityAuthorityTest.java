package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.LogicalRowIdRange;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.sql.Connection;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL allocator test; the epoch is fixture-only, not a qualified Native activation. */
class JdbcLogicalRowIdentityAuthorityTest {
    @Test
    void concurrentRangesAreDisjointAndReplayIsExactAcrossOwnerAndHeadChanges() throws Exception {
        var source = MigratedPostgres.create();
        var deployment = new SourceCatalogDeployment("rowids", UUID.randomUUID().toString(), 1);
        String inc = deployment.incarnation();
        String fingerprint = "a".repeat(64);
        String secondFingerprint = "b".repeat(64);
        var now = Instant.now();
        var owner = new ExecutionAnchor("query", "coordinator", "process", 1, now, now.plusSeconds(600));
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision) "
                    + "VALUES ('rowids','CONNECTOR','lance','ACTIVE','{\"warehouse\":\"/tmp/logical-row\"}','"
                    + inc + "',1)");
            statement.execute("INSERT INTO managed_source_schemas VALUES ('rowids','" + inc + "','tenant','db')");
            statement.execute("INSERT INTO managed_source_heads VALUES ('rowids','" + inc
                    + "','tenant','db','records','table-id','/tmp/logical-row/table.lance',1,2,1,2,"
                    + "decode(repeat('ab',32),'hex'),decode('01','hex'))");
            for (int version = 1; version <= 2; version++) {
                String member = version == 1 ? fingerprint : secondFingerprint;
                statement.execute("INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,"
                        + "catalog_incarnation,catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,"
                        + "generation,base_revision,base_version,state,manifest_relative_path,published_version,"
                        + "schema_sha256,manifest_sha256,manifest_size,naming_scheme,row_count,payload,"
                        + "intent_owner_id,intent_owner_incarnation,intent_owner_token) VALUES ('"
                        + member + "','publication-" + version + "','rowids','" + inc
                        + "',1,'tenant','db','records','table-id','/tmp/logical-row/table.lance',1,"
                        + version + "," + (version - 1) + ",'ACCEPTED','_pangrova/prepared/" + member
                        + ".manifest'," + version + ",decode(repeat('ab',32),'hex'),decode(repeat('cd',32),'hex'),"
                        + "1024,'V2'," + (version + 1) + ",decode('01','hex'),'owner','incarnation',1)");
            }
            statement.execute("INSERT INTO execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,"
                    + "acquired_at,expires_at) VALUES ('query','coordinator','process',1,clock_timestamp(),"
                    + "clock_timestamp()+interval '10 minutes')");
        }
        var authority = new JdbcManagedSourceCatalog(source, deployment, ignored -> owner,
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection connection, String principal,
                            Set<String> names) { throw new AssertionError(); }
                    @Override public void requireCurrent(Connection connection, String principal,
                            List<ModelSnapshot> expected) { throw new AssertionError(); }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
        var key = new SourceTableKey("tenant", new SchemaTableName("db", "records"));
        var base = authority.load(key).orElseThrow();
        assertThat(authority.retainedLogicalRowIdentity(base)).isEmpty();
        assertThatThrownBy(() -> authority.reserveLogicalRowIds(base, "query", "stage:1:partition:0:plan:0", 0,
                LogicalRowIdRange.Operation.APPEND, 10)).isInstanceOf(IllegalStateException.class);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("INSERT INTO managed_source_logical_row_epochs VALUES ('rowids','" + inc
                    + "','tenant','table-id',1,1,'" + fingerprint
                    + "',1,'_pangrova_logical_row_id',7,decode(repeat('ab',32),'hex'),3)");
        }
        var identity = authority.retainedLogicalRowIdentity(base).orElseThrow();
        assertThat(identity.fieldId()).isEqualTo(7);
        assertThat(identity.manifestFingerprint()).isEqualTo(fingerprint);
        String leftWriter = "stage:1:partition:0:plan:0";
        String rightWriter = "stage:1:partition:1:plan:0";
        var executor = Executors.newFixedThreadPool(2);
        LogicalRowIdRange left;
        LogicalRowIdRange right;
        try {
            var leftFuture = executor.submit(() -> authority.reserveLogicalRowIds(base, "query", leftWriter, 0,
                    LogicalRowIdRange.Operation.APPEND, 10));
            var rightFuture = executor.submit(() -> authority.reserveLogicalRowIds(base, "query", rightWriter, 0,
                    LogicalRowIdRange.Operation.MERGE_INSERT, 20));
            left = leftFuture.get(10, TimeUnit.SECONDS);
            right = rightFuture.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(left.endExclusive() <= right.firstId() || right.endExclusive() <= left.firstId()).isTrue();
        assertThat(Math.min(left.firstId(), right.firstId())).isEqualTo(3);
        assertThat(authority.reserveLogicalRowIds(base, "query", leftWriter, 0,
                LogicalRowIdRange.Operation.APPEND, 10)).isEqualTo(left);
        assertThatThrownBy(() -> authority.reserveLogicalRowIds(base, "query", leftWriter, 0,
                LogicalRowIdRange.Operation.APPEND, 11)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> authority.reserveLogicalRowIds(base, "query", leftWriter, 2,
                LogicalRowIdRange.Operation.APPEND, 10)).isInstanceOf(IllegalStateException.class);
        assertThat(authority.reserveLogicalRowIds(base, "query", leftWriter, 1,
                LogicalRowIdRange.Operation.APPEND, 4).firstId()).isEqualTo(33);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("UPDATE managed_source_logical_row_epochs SET next_row_id=9223372036854775806");
        }
        assertThatThrownBy(() -> authority.reserveLogicalRowIds(base, "query", leftWriter, 2,
                LogicalRowIdRange.Operation.APPEND, 10)).isInstanceOf(IllegalStateException.class);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("UPDATE execution_anchor SET fencing_token=2 WHERE execution_id='query'");
        }
        assertThatThrownBy(() -> authority.reserveLogicalRowIds(base, "query", leftWriter, 0,
                LogicalRowIdRange.Operation.APPEND, 10)).isInstanceOf(RuntimeException.class);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("UPDATE managed_source_heads SET revision=3,visible_version=2,row_count=3");
        }
        assertThatThrownBy(() -> authority.retainedLogicalRowIdentity(base)).isInstanceOf(IllegalStateException.class);
        assertThat(authority.retainedLogicalRowIdentity(authority.load(key).orElseThrow()).orElseThrow()
                .manifestFingerprint()).isEqualTo(secondFingerprint);
    }
}
