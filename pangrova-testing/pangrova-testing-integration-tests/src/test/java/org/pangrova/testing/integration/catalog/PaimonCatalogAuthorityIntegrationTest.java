package org.pangrova.testing.integration.catalog;

import com.google.protobuf.ByteString;
import org.apache.paimon.Snapshot;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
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
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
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

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"s3", "oss"})
    void retainedSdkFilesUseTheOriginalMetaExecution(String provider) throws Exception {
        PaimonSdkSessionTests.exerciseProvider(provider);
    }

    static void exercise(DataSource db) throws Exception {
        installSecurity(db);
        for (String provider : List.of("s3", "oss")) {
            exerciseProvider(db, provider);
            exerciseStaged(db, provider);
        }
    }

    static void installSecurity(DataSource db) throws SQLException {
        sql(db, "INSERT INTO tenants(tenant_id,name,status,created_at,updated_at) "
                + "VALUES('tenant','tenant','ACTIVE',now(),now())");
        sql(db, "INSERT INTO tenant_user_memberships(user_principal,tenant_id) VALUES('alice','tenant')");
        sql(db, "INSERT INTO pangrova_roles(role_name) VALUES('writer')");
        sql(db, "INSERT INTO pangrova_user_roles(user_id,role_name) VALUES('alice','writer')");
        sql(db, GRANT);
    }

    @Test
    void unroutedFixtureCannotPrepareAnOrdinaryPublication() throws Exception {
        verifyUnroutedPreparation(MigratedPostgres.create());
    }

    static void verifyUnroutedPreparation(DataSource db) throws Exception {
        installSecurity(db);
        var desc = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/wh"), "", Set.of("tenant"));
        new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(desc);
        var deployment = new SourceCatalogDeployment("lake", desc.incarnationId(), 1);
        var head = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", "s3://bucket/wh/db/docs",
                "unrouted-fixture", UUID.randomUUID(), 0);
        insertHead(db, deployment, head);
        var authority = new JdbcPaimonCatalogAuthority(db, deployment, security());
        var candidate = candidate(db, deployment, head);
        assertThatThrownBy(() -> authority.prepare(candidate.owner(), candidate.proposal(), objects(head).iterator()))
                .hasMessageContaining("exact provider revision scope");
        assertThat(authority.preparedForReplay(candidate.owner())).isEmpty();
    }

    private static JdbcPaimonCatalogAuthority.Security security() {
        return new JdbcPaimonCatalogAuthority.Security(new JdbcExecutionTransactionFence(),
                new JdbcCurrentModelAuthority(),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()),
                PaimonSnapshotCommitPolicy::verifyJournalTarget, PaimonSnapshotCommitPolicy::verifyPlannedAppend);
    }

    private static void insertHead(DataSource db, SourceCatalogDeployment deployment,
            PaimonSnapshotCommitPolicy.Head head) throws SQLException {
        try (var c = db.getConnection(); var st = c.prepareStatement("INSERT INTO paimon_catalog_heads "
                + "(table_uuid,branch,catalog_name,catalog_incarnation,catalog_revision,tenant_id,"
                + "schema_name,table_name,storage_namespace,table_root,schema_id,schema_fingerprint,reference_revision) "
                + "VALUES(?,'main','lake',?,1,'tenant','db','docs',?,?,0,?,?)")) {
            st.setObject(1, head.tableId());
            st.setString(2, deployment.incarnation());
            st.setString(3, head.namespaceId());
            st.setString(4, head.tableRoot());
            st.setString(5, HASH);
            st.setObject(6, head.revision());
            st.executeUpdate();
        }
    }

    private static void exerciseProvider(DataSource db, String provider) throws Exception {
        var desc = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", provider + "://bucket/wh"), "", Set.of("tenant"));
        var catalogs = new PostgresCatalogDeploymentRepository(db);
        catalogs.saveCatalogDescriptor(desc);
        var deployment = new SourceCatalogDeployment("lake", desc.incarnationId(), 1);
        String uri = provider + "://bucket/wh/db/docs";
        var type = org.pangrova.common.enums.StorageType.valueOf(provider.toUpperCase(java.util.Locale.ROOT));
        var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.protocol.source.ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                type, uri, "https://fixture.invalid", "fixture-region",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
        var genesis = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", uri,
                location.revisionScopeSha256(), UUID.randomUUID(), 0);
        insertHead(db, deployment, genesis);
        assertThatThrownBy(() -> sql(db, "UPDATE paimon_catalog_heads SET reference_revision=gen_random_uuid() "
                + "WHERE table_uuid='" + genesis.tableId() + "'")).isInstanceOf(SQLException.class);
        var security = security();
        var first = new JdbcPaimonCatalogAuthority(db, deployment, security);
        var second = new JdbcPaimonCatalogAuthority(db, deployment, security);
        var initialRoot = new PaimonRetainedPublication.Root(deployment, "tenant", genesis.tableId(),
                genesis.branch(), "db", "docs", new CatalogObjectMembership.Scope(
                        genesis.namespaceId(), genesis.tableRoot()), 0, HASH);
        var seed = candidate(db, deployment, genesis);
        assertThat(first.originalAppendParent(seed.owner(), initialRoot, genesis.revision(), 0)).isEmpty();
        var inherited = objects(genesis);
        stageMembers(first, seed, initialRoot, genesis, inherited, List.of());
        first.prepare(seed.owner(), seed.proposal(), inherited.iterator());
        first.publish(seed.owner(), seed.proposal());
        var head = currentAcceptedHead(db, genesis);
        var a = candidate(db, deployment, head, originalSdkBase(db, head), "contender-a");
        var b = candidate(db, deployment, head, originalSdkBase(db, head), "contender-b");
        var members = objects(head, deltaName(head, "contender-a"));
        var otherMembers = objects(head, deltaName(head, "contender-b"));
        assertThatThrownBy(() -> first.prepare(a.owner(), a.proposal(), members.subList(1, members.size()).iterator()))
                .hasMessageContaining("membership differs");
        assertThatThrownBy(() -> first.prepare(a.owner(), a.proposal(), members.iterator()))
                .hasMessageContaining("independently verified");
        stageMembers(first, a, initialRoot, head, members, inherited);
        stageMembers(second, b, initialRoot, head, otherMembers, inherited);
        first.prepare(a.owner(), a.proposal(), members.iterator());
        second.prepare(b.owner(), b.proposal(), otherMembers.iterator());
        assertThatThrownBy(() -> second.prepare(b.owner(), b.proposal(),
                List.<CatalogObjectMembership.Receipt>of().iterator())).hasMessageContaining("membership differs");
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
                    assertThat(rs.getLong(3)).isEqualTo(head.snapshotId() + 1);
                    assertThat(rs.next()).isFalse();
                }
            }
        } finally {
            pool.shutdownNow();
        }
        var latest = advanceAndVerifyRetention(db, deployment, first, head, competingUuids(a, b));
        assertThat(catalogs.deleteCatalogDescriptor(desc.identity())).isTrue();
        PaimonRetainedPublicationTests.verifyAfterDrop(db, latest);
    }

    private static PaimonSnapshotCommitPolicy.Head currentAcceptedHead(DataSource db,
            PaimonSnapshotCommitPolicy.Head original) throws SQLException {
        try (var c = db.getConnection(); var q = c.prepareStatement(
                "SELECT reference_revision,snapshot_id FROM paimon_catalog_heads WHERE table_uuid=?")) {
            q.setObject(1, original.tableId());
            try (var rows = q.executeQuery()) {
                assertThat(rows.next()).isTrue();
                return new PaimonSnapshotCommitPolicy.Head(original.tableId(), original.branch(),
                        original.tableRoot(), original.namespaceId(), rows.getObject(1, UUID.class), rows.getLong(2));
            }
        }
    }

    /** Existing journal/staged receipt state machine; provider ACK values remain synthetic PG fixture data. */
    private static void stageMembers(JdbcPaimonCatalogAuthority authority, Candidate candidate,
            PaimonRetainedPublication.Root root, PaimonSnapshotCommitPolicy.Head parent,
            List<CatalogObjectMembership.Receipt> selected, List<CatalogObjectMembership.Receipt> inherited) {
        var plan = new PaimonStagedObject.Plan(root, parent.revision(), parent.snapshotId(),
                candidate.proposal().fingerprint());
        for (var member : selected.stream().filter(item -> !inherited.contains(item)).toList()) {
            var slot = authority.reserveStage(candidate.owner(), plan, member.uri(), member.bytes(), member.sha256());
            authority.beginStage(candidate.owner(), slot);
            var revision = new ExactObjectRevision(slot.provider(), slot.scope(), slot.objectKey(), member.version(),
                    member.bytes());
            authority.acknowledgeStage(candidate.owner(), slot, revision);
            assertThat(authority.confirmStage(candidate.owner(), slot, revision, member.sha256())).isEqualTo(member);
        }
    }

    private static void exerciseStaged(DataSource db, String provider) throws Exception {
        var desc = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                Map.of("warehouse", provider + "://stage-test/wh"), "", Set.of("tenant"));
        var catalogs = new PostgresCatalogDeploymentRepository(db);
        catalogs.saveCatalogDescriptor(desc);
        var deployment = new SourceCatalogDeployment("lake", desc.incarnationId(), 1);
        var head = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main",
                provider + "://stage-test/wh/db/docs", Sha256Digests.sha256Hex("exact-" + provider),
                UUID.randomUUID(), 0);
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
        var security = new JdbcPaimonCatalogAuthority.Security(new JdbcExecutionTransactionFence(),
                new JdbcCurrentModelAuthority(),
                new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()),
                PaimonSnapshotCommitPolicy::verifyJournalTarget, PaimonSnapshotCommitPolicy::verifyPlannedAppend);
        var authority = new JdbcPaimonCatalogAuthority(db, deployment, security);
        var contender = new JdbcPaimonCatalogAuthority(db, deployment, security);
        var candidate = candidate(db, deployment, head);
        var other = candidate(db, deployment, head);
        var root = new PaimonRetainedPublication.Root(deployment, "tenant", head.tableId(), "main", "db", "docs",
                new CatalogObjectMembership.Scope(head.namespaceId(), head.tableRoot()), 0, HASH);
        var plan = new PaimonStagedObject.Plan(root, head.revision(), 0, candidate.proposal().fingerprint());
        var alternative = new PaimonStagedObject.Plan(root, head.revision(), 0, other.proposal().fingerprint());
        var members = objects(head);
        assertThatThrownBy(() -> authority.prepare(candidate.owner(), candidate.proposal(), members.iterator()))
                .hasMessageContaining("independently verified");
        var uncertain = authority.reserveStage(candidate.owner(), plan, head.tableRoot() + "/manifest/lost", 1, HASH);
        var race = Executors.newFixedThreadPool(2);
        var gate = new CyclicBarrier(2);
        try {
            var one = race.submit(() -> startOnce(authority, candidate.owner(), uncertain, gate));
            var two = race.submit(() -> startOnce(contender, candidate.owner(), uncertain, gate));
            assertThat(one.get(20, TimeUnit.SECONDS)).isNotEqualTo(two.get(20, TimeUnit.SECONDS));
        } finally {
            race.shutdownNow();
        }
        assertThatThrownBy(() -> authority.observedStage(candidate.owner(), uncertain)).hasMessageContaining("unknown");
        assertThatThrownBy(() -> contender.reserveStage(other.owner(), alternative, uncertain.uri(), 1, HASH))
                .hasMessageContaining("unconfirmed");
        assertThatThrownBy(() -> sql(db, "DELETE FROM paimon_reserved_append_objects WHERE reservation='"
                + uncertain.reservation() + "'")).isInstanceOf(SQLException.class);
        for (var member : members) {
            var slot = authority.reserveStage(candidate.owner(), plan, member.uri(), member.bytes(), member.sha256());
            assertThatThrownBy(() -> contender.beginStage(other.owner(), slot)).isInstanceOf(SecurityException.class);
            authority.beginStage(candidate.owner(), slot);
            var rev = new ExactObjectRevision(slot.provider(), slot.scope(), slot.objectKey(), member.version(), slot.bytes());
            assertThatThrownBy(() -> authority.confirmStage(candidate.owner(), slot, rev, member.sha256()))
                    .hasMessageContaining("originating");
            if (member.equals(members.get(0))) {
                sql(db, "DELETE FROM security_grants WHERE role_name='writer'");
                assertThatThrownBy(() -> authority.acknowledgeStage(candidate.owner(), slot, rev))
                        .hasMessageContaining("revoked");
                sql(db, GRANT);
                assertThatThrownBy(() -> contender.observedStage(candidate.owner(), slot))
                        .hasMessageContaining("unknown");
                var rollback = new MultipartCommitLoss(MultipartCommitLoss.Outcome.ROLLED_BACK);
                var interrupted = new JdbcPaimonCatalogAuthority(rollback.wrap(db), deployment, security);
                rollback.arm();
                assertThatThrownBy(() -> interrupted.acknowledgeStage(candidate.owner(), slot, rev))
                        .isInstanceOf(IllegalStateException.class);
                assertThat(rollback.injections()).isOne();
                assertThatThrownBy(() -> contender.observedStage(candidate.owner(), slot))
                        .hasMessageContaining("unknown");
                assertThatThrownBy(() -> authority.beginStage(candidate.owner(), slot))
                        .hasMessageContaining("do not resubmit");
                var loss = new MultipartCommitLoss(MultipartCommitLoss.Outcome.COMMITTED);
                var recording = new JdbcPaimonCatalogAuthority(loss.wrap(db), deployment, security);
                loss.arm();
                recording.acknowledgeStage(candidate.owner(), slot, rev);
                assertThat(loss.injections()).isOne();
            } else {
                authority.acknowledgeStage(candidate.owner(), slot, rev);
            }
            assertThat(contender.observedStage(candidate.owner(), slot)).isEqualTo(rev);
            var otherRev = new ExactObjectRevision(slot.provider(), slot.scope(), slot.objectKey(), "replacement", slot.bytes());
            assertThatThrownBy(() -> authority.acknowledgeStage(candidate.owner(), slot, otherRev))
                    .hasMessageContaining("different");
            assertThatThrownBy(() -> authority.confirmStage(candidate.owner(), slot, rev, "0".repeat(64)))
                    .hasMessageContaining("reserved digest");
            assertThat(contender.confirmStage(candidate.owner(), slot, rev, member.sha256())).isEqualTo(member);
            assertThat(authority.confirmStage(candidate.owner(), slot, rev, member.sha256())).isEqualTo(member);
        }
        var sealedLate = authority.reserveStage(candidate.owner(), plan, head.tableRoot() + "/manifest/seal-late", 1, HASH);
        var competingLate = contender.reserveStage(other.owner(), alternative,
                head.tableRoot() + "/manifest/competing-late", 1, HASH);
        authority.beginStage(candidate.owner(), sealedLate);
        contender.beginStage(other.owner(), competingLate);
        authority.prepare(candidate.owner(), candidate.proposal(), members.iterator());
        confirmLateReceipt(authority, candidate.owner(), sealedLate, "original-sealed-version");
        assertThatThrownBy(() -> authority.beginStage(candidate.owner(), sealedLate)).hasMessageContaining("sealed");
        assertThatThrownBy(() -> authority.reserveStage(candidate.owner(), plan, head.tableRoot() + "/manifest/after",
                2, HASH)).hasMessageContaining("sealed");
        try (var sdk = new PaimonCatalogWireHarness(authority, candidate.owner())) {
            assertThat(sdk.commit(candidate.proposal())).isTrue();
        }
        verifyLateReceiptAfterHeadAdvance(db, authority, contender, candidate, other, uncertain, sealedLate,
                competingLate, members.size());
        advanceStaged(db, deployment, authority, head, root, members);
        assertThat(catalogs.deleteCatalogDescriptor(desc.identity())).isTrue();
    }

    private static void confirmLateReceipt(JdbcPaimonCatalogAuthority authority, ExecutionAnchor owner,
            PaimonStagedObject slot, String originalVersion) {
        var version = new ExactObjectRevision(slot.provider(), slot.scope(), slot.objectKey(), originalVersion,
                slot.bytes());
        authority.acknowledgeStage(owner, slot, version);
        assertThat(authority.observedStage(owner, slot)).isEqualTo(version);
        assertThat(authority.confirmStage(owner, slot, version, slot.sha256())).isEqualTo(slot.verified(version, slot.sha256()));
    }

    private static void verifyLateReceiptAfterHeadAdvance(DataSource db, JdbcPaimonCatalogAuthority authority,
            JdbcPaimonCatalogAuthority contender, Candidate winner, Candidate waiting, PaimonStagedObject unknown,
            PaimonStagedObject sealedLate, PaimonStagedObject competingLate, int membershipSize) throws Exception {
        // Another original execution's PUT was already started before the winning CAS. Its genuine ACK
        // may arrive after the head moves. Recording that physical result cannot reopen the old parent.
        var delayedVersion = new ExactObjectRevision(competingLate.provider(), competingLate.scope(),
                competingLate.objectKey(), "original-competing-version", competingLate.bytes());
        sql(db, "DELETE FROM security_grants WHERE role_name='writer'");
        assertThatThrownBy(() -> contender.acknowledgeStage(waiting.owner(), competingLate, delayedVersion))
                .hasMessageContaining("revoked");
        sql(db, GRANT);
        assertThatThrownBy(() -> contender.observedStage(winner.owner(), competingLate))
                .isInstanceOf(SecurityException.class);
        confirmLateReceipt(contender, waiting.owner(), competingLate, delayedVersion.versionId());
        assertThatThrownBy(() -> contender.acknowledgeStage(waiting.owner(), competingLate,
                new ExactObjectRevision(competingLate.provider(), competingLate.scope(), competingLate.objectKey(),
                        "another-version", competingLate.bytes()))).hasMessageContaining("different");
        // The winner's same known receipt is idempotently observable after its logical commit as well.
        confirmLateReceipt(authority, winner.owner(), sealedLate, "original-sealed-version");
        assertThatThrownBy(() -> authority.observedStage(winner.owner(), unknown)).hasMessageContaining("unknown");
        assertThatThrownBy(() -> contender.beginStage(waiting.owner(), competingLate)).hasMessageContaining("parent moved");
        assertThatThrownBy(() -> contender.reserveStage(waiting.owner(), competingLate.plan(),
                competingLate.plan().root().scope().tableRoot() + "/manifest/stale-new", 1, HASH))
                .hasMessageContaining("parent moved");
        assertThat(new JdbcWriteCommitJournal(db).getReceipt(winner.owner().executionId()).orElseThrow().state())
                .isEqualTo(WriteCommitState.COMMITTED);
        assertThat(new JdbcWriteCommitJournal(db).getEntry(waiting.owner().executionId()).orElseThrow().state())
                .isEqualTo(WriteCommitState.PENDING);
        assertThat(new JdbcWriteCommitJournal(db).getReceipt(waiting.owner().executionId())).isEmpty();
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT h.snapshot_id,
                  (SELECT count(*) FROM paimon_catalog_members WHERE fingerprint=?) AS member_count,
                  (SELECT count(*) FROM paimon_catalog_publications WHERE table_uuid=h.table_uuid) AS publication_count,
                  (SELECT state FROM paimon_reserved_append_objects WHERE reservation=?) AS unknown_state,
                  (SELECT object_version FROM paimon_reserved_append_objects WHERE reservation=?) AS unknown_version
                FROM paimon_catalog_heads h WHERE h.table_uuid=?
                """)) {
            query.setString(1, winner.proposal().fingerprint());
            query.setObject(2, unknown.reservation());
            query.setObject(3, unknown.reservation());
            query.setObject(4, winner.proposal().tableUuid());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("snapshot_id")).isOne();
                assertThat(row.getLong("member_count")).isEqualTo(membershipSize);
                assertThat(row.getLong("publication_count")).isOne();
                assertThat(row.getString("unknown_state")).isEqualTo("STARTED");
                assertThat(row.getString("unknown_version")).isNull();
            }
        }
    }

    private static void advanceStaged(DataSource db, SourceCatalogDeployment deployment,
            JdbcPaimonCatalogAuthority authority, PaimonSnapshotCommitPolicy.Head head,
            PaimonRetainedPublication.Root root, List<CatalogObjectMembership.Receipt> members) throws Exception {
        UUID revision;
        try (var c = db.getConnection(); var query = c.prepareStatement(
                "SELECT reference_revision FROM paimon_catalog_heads WHERE table_uuid=?")) {
            query.setObject(1, head.tableId());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                revision = row.getObject(1, UUID.class);
            }
        }
        var next = new PaimonSnapshotCommitPolicy.Head(head.tableId(), "main", head.tableRoot(),
                head.namespaceId(), revision, 1);
        var successor = candidate(db, deployment, next);
        var secondPlan = new PaimonStagedObject.Plan(root, revision, 1, successor.proposal().fingerprint());
        assertThatThrownBy(() -> authority.reserveStage(successor.owner(), secondPlan, members.get(0).uri(), 4, HASH))
                .hasMessageContaining("already retained");
        var successorRows = objects(next);
        for (var member : successorRows.stream().filter(m -> !members.contains(m)).toList()) {
            var slot = authority.reserveStage(successor.owner(), secondPlan, member.uri(), member.bytes(), member.sha256());
            authority.beginStage(successor.owner(), slot);
            var version = new ExactObjectRevision(slot.provider(), slot.scope(), slot.objectKey(), member.version(),
                    slot.bytes());
            authority.acknowledgeStage(successor.owner(), slot, version);
            authority.confirmStage(successor.owner(), slot, version, member.sha256());
        }
        authority.prepare(successor.owner(), successor.proposal(), successorRows.iterator());
        try (var sdk = new PaimonCatalogWireHarness(authority, successor.owner())) {
            assertThat(sdk.commit(successor.proposal())).isTrue();
        }
    }

    private static boolean startOnce(JdbcPaimonCatalogAuthority authority, ExecutionAnchor owner,
            PaimonStagedObject slot, CyclicBarrier gate) throws Exception {
        gate.await(10, TimeUnit.SECONDS);
        try {
            authority.beginStage(owner, slot);
            return true;
        } catch (IllegalStateException denial) {
            assertThat(denial).hasMessageContaining("resubmit");
            return false;
        }
    }

    private static PaimonRetainedPublicationTests.Held advanceAndVerifyRetention(DataSource db,
            SourceCatalogDeployment deployment, JdbcPaimonCatalogAuthority first,
            PaimonSnapshotCommitPolicy.Head head, List<String> competingParentUuids) throws Exception {
        var retained = PaimonRetainedPublicationTests.verifyBeforeDrop(db, head.tableId());
        var next = new PaimonSnapshotCommitPolicy.Head(head.tableId(), head.branch(), head.tableRoot(),
                head.namespaceId(), retained.version().revision(), retained.version().snapshot());
        var successor = candidate(db, deployment, next);
        var competing = candidate(db, deployment, next);
        String acceptedUuid = originalSdkBase(db, next);
        String staleUuid = competingParentUuids.stream().filter(uuid -> !uuid.equals(acceptedUuid))
                .findFirst().orElseThrow();
        var stale = candidate(db, deployment, next, staleUuid);
        assertThatThrownBy(() -> first.prepare(stale.owner(), stale.proposal(), objects(next).iterator()))
                .hasMessageContaining("SDK base UUID differs");
        assertThat(first.preparedForReplay(stale.owner())).isEmpty();
        var original = first.originalAppendParent(successor.owner(), retained.version().root(),
                next.revision(), next.snapshotId()).orElseThrow();
        assertThat(original.accepted()).isEqualTo(retained.version());
        assertThat(original.original().requestDigest()).isEqualTo(retained.version().requestSha256());
        assertThatThrownBy(() -> first.originalAppendParent(successor.owner(), retained.version().root(),
                UUID.randomUUID(), next.snapshotId())).hasMessageContaining("moved");
        sql(db, "DELETE FROM security_grants WHERE role_name='writer'");
        assertThatThrownBy(() -> first.originalAppendParent(successor.owner(), retained.version().root(),
                next.revision(), next.snapshotId())).hasMessageContaining("revoked");
        sql(db, GRANT);
        var successorRows = objects(next);
        var prior = retained.version();
        var inherited = new org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonRetainedPublications(db)
                .members(prior, retained.owner(), 0, 256);
        stageMembers(first, successor, prior.root(), next, successorRows, inherited);
        first.prepare(successor.owner(), successor.proposal(), successorRows.iterator());
        try (var sdk = new PaimonCatalogWireHarness(first, successor.owner())) {
            assertThat(sdk.commit(successor.proposal())).isTrue();
        }
        assertThatThrownBy(() -> first.originalAppendParent(competing.owner(), retained.version().root(),
                next.revision(), next.snapshotId())).hasMessageContaining("moved");
        return PaimonRetainedPublicationTests.verifyHistoricalAfterAdvance(db, retained);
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
        return candidate(db, d, head, originalSdkBase(db, head));
    }

    private static Candidate candidate(DataSource db, SourceCatalogDeployment d, PaimonSnapshotCommitPolicy.Head head,
            String baseSnapshotUuid) {
        return candidate(db, d, head, baseSnapshotUuid, "");
    }

    private static Candidate candidate(DataSource db, SourceCatalogDeployment d, PaimonSnapshotCommitPolicy.Head head,
            String baseSnapshotUuid, String suffix) {
        var intent = originalIntent(db, d, head, HASH);
        var anchor = intent.owner();
        String fingerprint = intent.fingerprint();
        String delta = deltaName(head, suffix);
        var rows = objects(head, delta);
        var members = PaimonSnapshotCommitPolicy.membership(head, snapshot(head, fingerprint, Map.of(), delta),
                rows.stream().map(CatalogObjectMembership.Receipt::uri).iterator(), rows.iterator());
        var request = new CommitTableRequest(head.tableId().toString(), baseSnapshotUuid,
                snapshot(head, fingerprint, PaimonSnapshotCommitPolicy.properties(head, members), delta), List.of());
        var claim = new PaimonSnapshotCommitPolicy.Claim(fingerprint, PaimonSnapshotCommitPolicy.requestDigest(request));
        return new Candidate(anchor, PaimonSnapshotCommitPolicy.proposal(head, claim, members, request));
    }

    record OriginalIntent(ExecutionAnchor owner, String fingerprint) {}

    static OriginalIntent originalIntent(DataSource db, SourceCatalogDeployment d,
            PaimonSnapshotCommitPolicy.Head head, String schemaFingerprint) {
        return originalIntent(db, d, head, schemaFingerprint, List.of());
    }

    static OriginalIntent originalIntent(DataSource db, SourceCatalogDeployment d,
            PaimonSnapshotCommitPolicy.Head head, String schemaFingerprint, List<String> partitionKeys) {
        var declaration = new SourceCatalogDeclaration(d, "paimon",
                Map.of("warehouse", head.tableRoot().substring(0, head.tableRoot().indexOf("/db/"))),
                Set.of("tenant"));
        return originalIntent(db, declaration, head, schemaFingerprint, partitionKeys);
    }

    static OriginalIntent originalIntent(DataSource db, SourceCatalogDeclaration declaration,
            PaimonSnapshotCommitPolicy.Head head, String schemaFingerprint, List<String> partitionKeys) {
        String id = UUID.randomUUID().toString();
        var anchor = new JdbcExecutionAnchorStore(db).tryAcquire(id, "node", "process", Duration.ofMinutes(10)).orElseThrow();
        byte[] binding = output(declaration, head, schemaFingerprint, partitionKeys);
        var table = new QualifiedTableName("lake", "db", "docs");
        var auth = DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                        AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty())),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                        new WriteDeclarationSnapshot(table, HASH, HASH, false), List.of()))));
        var winners = List.of(new byte[]{42});
        long base = head.snapshotId() == 0 ? -1 : head.snapshotId();
        var fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(id, "tenant", "lake",
                "db.docs", "INSERT", base, binding, "alice", auth, null), winners);
        var entry = new WriteCommitEntry(id, "lake", "db.docs", WriteCommitState.PENDING, System.currentTimeMillis(),
                winners, "INSERT", fingerprint, "tenant", "alice", auth, base, binding, fingerprint,
                anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), null, null, null);
        new JdbcWriteCommitJournal(db).recordIntent(entry);
        return new OriginalIntent(anchor, fingerprint);
    }

    private static byte[] output(SourceCatalogDeclaration declaration, PaimonSnapshotCommitPolicy.Head h,
            String schemaFingerprint, List<String> partitionKeys) {
        UUID allocation = UUID.randomUUID();
        var handle = new PaimonOutputTableHandle("db", "docs", h.tableRoot(), h.tableId().toString(), schemaFingerprint, "{}",
                new PaimonOutputTableHandle.Layout(List.of(), partitionKeys),
                new PaimonOutputTableHandle.WriteSemantics(Map.of(), "INSERT", h.snapshotId() == 0 ? -1 : h.snapshotId(),
                        new PaimonOutputTableHandle.StagedFileNames(allocation, "data-pg-" + allocation + "-",
                                "chg-pg-" + allocation + "-"), Optional.empty(), Optional.empty()));
        var codec = new PaimonOutputHandleCodec();
        byte[] payload = codec.serialize(handle);
        var deployment = declaration.deployment();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider(declaration.provider())
                .setConfigurationFingerprint(org.pangrova.protocol.catalog.CatalogDeploymentFingerprint
                        .checksum(declaration));
        return WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder().setCatalog(catalog)
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setTypeUrl(codec.typeUrl())
                        .setCodecVersion(codec.codecVersion()).setPayload(ByteString.copyFrom(payload))
                        .setPayloadChecksum(ProtocolChecksums.sha256(payload)))).build().toByteArray();
    }

    private static List<CatalogObjectMembership.Receipt> objects(PaimonSnapshotCommitPolicy.Head h) {
        return objects(h, deltaName(h, ""));
    }

    private static String deltaName(PaimonSnapshotCommitPolicy.Head h, String suffix) {
        return "delta-" + (h.snapshotId() + 1) + (suffix.isEmpty() ? "" : "-" + suffix);
    }

    private static List<CatalogObjectMembership.Receipt> objects(PaimonSnapshotCommitPolicy.Head h, String delta) {
        return List.of("data", "manifest/base", "manifest/" + delta, "schema/schema-0").stream().map(name ->
                new CatalogObjectMembership.Receipt(h.namespaceId(), h.tableRoot() + "/" + name, "exact/" + name, 4, HASH))
                .toList();
    }

    private static Snapshot snapshot(PaimonSnapshotCommitPolicy.Head head, String fingerprint,
            Map<String, String> props, String delta) {
        return new Snapshot(head.snapshotId() + 1, 0, "base", 4L, delta, 4L, null, null, null, fingerprint,
                "2.1.1-fixture", 1, Snapshot.CommitKind.APPEND, 100, 1, 1, null, null, null, props, null,
                Snapshot.Operation.WRITE);
    }

    private static List<String> competingUuids(Candidate a, Candidate b) {
        return List.of(candidateSdkUuid(a), candidateSdkUuid(b));
    }

    private static String candidateSdkUuid(Candidate candidate) {
        var req = org.apache.paimon.utils.JsonSerdeUtil.fromJson(
                new String(candidate.proposal().requestWire(), java.nio.charset.StandardCharsets.UTF_8),
                CommitTableRequest.class);
        return req.getSnapshot().uuid();
    }

    private static String originalSdkBase(DataSource db, PaimonSnapshotCommitPolicy.Head head) {
        if (head.snapshotId() == 0) return null;
        try (var c = db.getConnection(); var q = c.prepareStatement("""
                SELECT p.request_wire FROM paimon_catalog_publications a
                JOIN paimon_catalog_preparations p ON p.fingerprint=a.fingerprint
                WHERE a.table_uuid=? AND a.branch=? AND a.reference_revision=? AND a.snapshot_id=?
                """)) {
            q.setObject(1, head.tableId());
            q.setString(2, head.branch());
            q.setObject(3, head.revision());
            q.setLong(4, head.snapshotId());
            try (var rows = q.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("No exact accepted SDK fixture parent");
                var req = org.apache.paimon.utils.JsonSerdeUtil.fromJson(
                        new String(rows.getBytes(1), java.nio.charset.StandardCharsets.UTF_8),
                        CommitTableRequest.class);
                return req.getSnapshot().uuid();
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot restore exact accepted fixture parent", failure);
        }
    }

    private static void sql(DataSource source, String sql) throws SQLException {
        try (var c = source.getConnection(); var st = c.createStatement()) {
            st.execute(sql);
        }
    }
}
