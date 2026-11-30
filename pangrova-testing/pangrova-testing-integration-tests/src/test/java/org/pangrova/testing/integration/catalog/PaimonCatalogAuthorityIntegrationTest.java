package org.pangrova.testing.integration.catalog;

import com.google.protobuf.ByteString;
import org.apache.paimon.Snapshot;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.paimon.PaimonSnapshotCommitPolicy;
import org.pangrova.connector.paimon.handle.PaimonOutputHandleCodec;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCatalogAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.policy.JdbcCurrentDirectRoleReader;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Migrated real PG, official SDK wire and actual grant, execution and write journal authorities.
 * Version rows are fixtures; this is not an external catalog or cloud storage qualification.
 */
class PaimonCatalogAuthorityIntegrationTest {
    private static final String HASH = "f".repeat(64);
    private static final String GRANT = "INSERT INTO security_grants(role_name,privilege,object_type,catalog_name,"
            + "schema_name,table_name) VALUES('writer','INSERT','TABLE','lake','db','docs')";

    @Test
    void singleAuthoritativeDecisionRetainsExactRequestAndObjectsAndRejectsRevokedOrStaleWriters() throws Exception {
        exercise(MigratedPostgres.create());
    }

    static void exercise(DataSource db) throws Exception {
        sql(db, "INSERT INTO tenants(tenant_id,name,status,created_at,updated_at) "
                + "VALUES('tenant','tenant','ACTIVE',now(),now())");
        sql(db, "INSERT INTO tenant_user_memberships(user_principal,tenant_id) VALUES('alice','tenant')");
        sql(db, "INSERT INTO pangrova_roles(role_name) VALUES('writer')");
        sql(db, "INSERT INTO pangrova_user_roles(user_id,role_name) VALUES('alice','writer')");
        sql(db, GRANT);
        for (String provider : List.of("s3", "oss")) exerciseProvider(db, provider);
    }

    private static void exerciseProvider(DataSource db, String provider) throws Exception {
        var desc = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", provider + "://bucket/wh"), "", Set.of("tenant"));
        var catalogs = new PostgresCatalogDeploymentRepository(db);
        catalogs.saveCatalogDescriptor(desc);
        var deployment = new SourceCatalogDeployment("lake", desc.incarnationId(), 1);
        var head = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", provider + "://bucket/wh/db/docs",
                provider + "-deployment", UUID.randomUUID(), 0);
        try (var c = db.getConnection(); var st = c.prepareStatement("INSERT INTO paimon_catalog_heads "
                + "(table_uuid,branch,catalog_name,catalog_incarnation,catalog_revision,tenant_id,schema_name,table_name,"
                + "storage_namespace,table_root,schema_id,schema_fingerprint,reference_revision) "
                + "VALUES(?,'main','lake',?,1,'tenant','db','docs',?,?,0,?,?)")) {
            st.setObject(1, head.tableId());
            st.setString(2, desc.incarnationId());
            st.setString(3, head.namespaceId());
            st.setString(4, head.tableRoot());
            st.setString(5, HASH);
            st.setObject(6, head.revision());
            st.executeUpdate();
        }
        assertThatThrownBy(() -> sql(db, "UPDATE paimon_catalog_heads SET reference_revision=gen_random_uuid() "
                + "WHERE table_uuid='" + head.tableId() + "'")).isInstanceOf(SQLException.class);
        var security = new JdbcPaimonCatalogAuthority.Security(new JdbcExecutionTransactionFence(),
                new JdbcCurrentModelAuthority(new JdbcCurrentDirectRoleReader()),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()),
                PaimonSnapshotCommitPolicy::verifyJournalTarget);
        var first = new JdbcPaimonCatalogAuthority(db, deployment, security);
        var second = new JdbcPaimonCatalogAuthority(db, deployment, security);
        var a = candidate(db, deployment, head);
        var b = candidate(db, deployment, head);
        var members = objects(head);
        assertThatThrownBy(() -> first.prepare(a.owner(), a.proposal(), members.subList(1, members.size()).iterator()))
                .hasMessageContaining("membership differs");
        first.prepare(a.owner(), a.proposal(), members.iterator());
        second.prepare(b.owner(), b.proposal(), members.iterator());
        assertThatThrownBy(() -> second.prepare(b.owner(), b.proposal(), List.<CatalogObjectMembership.Receipt>of().iterator()))
                .hasMessageContaining("membership differs");
        // Failure after inserting the accepted row and mutating the head must roll both back with the journal.
        sql(db, "CREATE FUNCTION reject_paimon_test_outcome() RETURNS trigger LANGUAGE plpgsql AS $$ "
                + "BEGIN RAISE EXCEPTION 'injected lost transaction'; END; $$");
        sql(db, "CREATE TRIGGER reject_paimon_test BEFORE UPDATE OF state ON write_commit_journal "
                + "FOR EACH ROW EXECUTE FUNCTION reject_paimon_test_outcome()");
        assertThatThrownBy(() -> first.publish(a.owner(), a.proposal())).hasRootCauseInstanceOf(SQLException.class);
        sql(db, "DROP TRIGGER reject_paimon_test ON write_commit_journal");
        sql(db, "DROP FUNCTION reject_paimon_test_outcome()");
        sql(db, "DELETE FROM security_grants WHERE role_name='writer'");
        assertThatThrownBy(() -> first.publish(a.owner(), a.proposal())).hasMessageContaining("revoked");
        sql(db, GRANT);
        var start = new CyclicBarrier(2);
        var pool = Executors.newFixedThreadPool(2);
        try (var sdkA = new PaimonCatalogWireHarness(first, a.owner());
                var sdkB = new PaimonCatalogWireHarness(second, b.owner())) {
            checkSdkAdmission(db, sdkA, a, b);
            var left = pool.submit(() -> concurrent(start, sdkA, a));
            var right = pool.submit(() -> concurrent(start, sdkB, b));
            boolean aWon = left.get(20, TimeUnit.SECONDS);
            assertThat(right.get(20, TimeUnit.SECONDS)).isNotEqualTo(aWon);
            var winner = aWon ? a : b;
            var loser = aWon ? b : a;
            var journal = new JdbcWriteCommitJournal(db);
            assertThat(journal.getReceipt(winner.owner().executionId()).orElseThrow().state())
                    .isEqualTo(WriteCommitState.COMMITTED);
            assertThat(journal.getEntry(loser.owner().executionId()).orElseThrow().state())
                    .isEqualTo(WriteCommitState.PENDING);
            // No in-process proposal is supplied to the new receiver; it must rehydrate the exact prepare.
            try (var replay = new PaimonCatalogWireHarness(new JdbcPaimonCatalogAuthority(db, deployment, security),
                    winner.owner())) {
                assertThat(replay.commit(winner.proposal())).isTrue();
                assertThat(replay.lastStatus()).isEqualTo(200);
            }
            assertThatThrownBy(() -> second.abort(winner.owner(), winner.proposal())).hasMessageContaining("published");
            second.abort(loser.owner(), loser.proposal());
            second.abort(loser.owner(), loser.proposal());
            assertThat(journal.getReceipt(loser.owner().executionId()).orElseThrow().state())
                    .isEqualTo(WriteCommitState.ABORTED);
            assertThatThrownBy(() -> sql(db, "INSERT INTO paimon_catalog_members SELECT fingerprint,100,uri,"
                    + "object_version,bytes,sha256 FROM paimon_catalog_members WHERE fingerprint='"
                    + winner.proposal().fingerprint() + "' LIMIT 1")).isInstanceOf(SQLException.class);
            try (var c = db.getConnection(); var read = c.prepareStatement("SELECT p.request_wire,s.member_count,h.snapshot_id "
                    + "FROM paimon_catalog_heads h JOIN paimon_catalog_publications a ON a.reference_revision=h.accepted_revision "
                    + "JOIN paimon_catalog_preparations p USING(fingerprint) JOIN paimon_catalog_membership_seals s USING(fingerprint) "
                    + "WHERE h.table_uuid=?")) {
                read.setObject(1, head.tableId());
                try (var rs = read.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getBytes(1)).containsExactly(winner.proposal().requestWire());
                    assertThat(rs.getLong(2)).isEqualTo(members.size());
                    assertThat(rs.getLong(3)).isOne();
                    assertThat(rs.next()).isFalse();
                }
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(catalogs.deleteCatalogDescriptor(desc.identity())).isTrue();
    }

    private static void checkSdkAdmission(DataSource db, PaimonCatalogWireHarness sdkA, Candidate a, Candidate b)
            throws SQLException {
        assertThatThrownBy(() -> sdkA.commit(b.proposal())).isInstanceOf(Exception.class);
        assertThat(sdkA.lastStatus()).isEqualTo(403);
        assertThatThrownBy(() -> sdkA.commitWithDifferentStatistics(a.proposal())).isInstanceOf(Exception.class);
        assertThat(sdkA.lastStatus()).isEqualTo(403);
        sql(db, "DELETE FROM security_grants WHERE role_name='writer'");
        assertThatThrownBy(() -> sdkA.commit(a.proposal())).isInstanceOf(Exception.class);
        assertThat(sdkA.lastStatus()).isEqualTo(403);
        sql(db, GRANT);
    }

    private static boolean concurrent(CyclicBarrier start, PaimonCatalogWireHarness sdk, Candidate candidate)
            throws Exception {
        start.await(10, TimeUnit.SECONDS);
        return sdk.commit(candidate.proposal());
    }

    private record Candidate(ExecutionAnchor owner, PaimonCatalogProposal proposal) {}

    private static Candidate candidate(DataSource db, SourceCatalogDeployment d, PaimonSnapshotCommitPolicy.Head head) {
        String id = UUID.randomUUID().toString();
        var anchor = new JdbcExecutionAnchorStore(db).tryAcquire(id, "node", "process", Duration.ofMinutes(10)).orElseThrow();
        byte[] binding = output(d, head);
        var table = new QualifiedTableName("lake", "db", "docs");
        var auth = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                        new WriteDeclarationSnapshot(table, HASH, HASH, false), List.of()))));
        var winners = List.of(new byte[]{42});
        var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(id, "tenant", "lake",
                "db.docs", "INSERT", -1, binding, "alice", auth, null), winners);
        var entry = new WriteCommitEntry(id, "lake", "db.docs", WriteCommitState.PENDING, System.currentTimeMillis(),
                winners, "INSERT", fingerprint, "tenant", "alice", auth, -1, binding, fingerprint,
                anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), null, null, null);
        new JdbcWriteCommitJournal(db).recordIntent(entry);
        var rows = objects(head);
        var members = PaimonSnapshotCommitPolicy.membership(head, snapshot(fingerprint, Map.of()),
                rows.stream().map(CatalogObjectMembership.Receipt::uri).iterator(), rows.iterator());
        var request = new CommitTableRequest(head.tableId().toString(),
                snapshot(fingerprint, PaimonSnapshotCommitPolicy.properties(head, members)), List.of());
        var claim = new PaimonSnapshotCommitPolicy.Claim(fingerprint, PaimonSnapshotCommitPolicy.requestDigest(request));
        return new Candidate(anchor, PaimonSnapshotCommitPolicy.proposal(head, claim, members, request));
    }

    private static byte[] output(SourceCatalogDeployment d, PaimonSnapshotCommitPolicy.Head h) {
        UUID allocation = UUID.randomUUID();
        var handle = new PaimonOutputTableHandle("db", "docs", h.tableRoot(), h.tableId().toString(), HASH, "{}",
                new PaimonOutputTableHandle.Layout(List.of(), List.of()),
                new PaimonOutputTableHandle.WriteSemantics(Map.of(), "INSERT", -1,
                        new PaimonOutputTableHandle.StagedFileNames(allocation, "data-pg-" + allocation + "-",
                                "chg-pg-" + allocation + "-"), Optional.empty()));
        var codec = new PaimonOutputHandleCodec();
        byte[] payload = codec.serialize(handle);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(d.catalog()).setCatalogIncarnationId(d.incarnation())
                .setCatalogRevision(d.revision()).setConnectorProvider("paimon").setConfigurationFingerprint(org.pangrova.protocol.catalog.CatalogDeploymentFingerprint.checksum(
                        new org.pangrova.connector.api.metadata.SourceCatalogDeclaration(d, "paimon", Map.of("warehouse", h.tableRoot().substring(0, h.tableRoot().indexOf("/db/"))),
                                Set.of("tenant"))));
        return WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder().setCatalog(catalog)
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setTypeUrl(codec.typeUrl())
                        .setCodecVersion(codec.codecVersion()).setPayload(ByteString.copyFrom(payload))
                        .setPayloadChecksum(ProtocolChecksums.sha256(payload)))).build().toByteArray();
    }

    private static List<CatalogObjectMembership.Receipt> objects(PaimonSnapshotCommitPolicy.Head h) {
        return List.of("data", "manifest/base", "manifest/delta", "schema/schema-0").stream().map(name ->
                new CatalogObjectMembership.Receipt(h.namespaceId(), h.tableRoot() + "/" + name, "exact/" + name, 4, HASH))
                .toList();
    }

    private static Snapshot snapshot(String fingerprint, Map<String, String> props) {
        return new Snapshot(1, 0, "base", 4L, "delta", 4L, null, null, null, fingerprint,
                1, Snapshot.CommitKind.APPEND, 100, 1, 1, null, null, null, props, null);
    }

    private static void sql(DataSource source, String sql) throws SQLException {
        try (var c = source.getConnection(); var st = c.createStatement()) {
            st.execute(sql);
        }
    }
}
