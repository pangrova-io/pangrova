package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceBlobStageInventory.Member;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL stage ledger; SDK and object-store receipt bytes are explicitly fixture evidence. */
class JdbcLanceBlobStagesIntegrationTest {
    private static final String ID = "4a".repeat(32);
    private static final String MANIFEST = "_pangrova/prepared/" + ID + ".manifest";
    private static final String ROOT = "s3://bucket/warehouse/set";
    private static final UUID TX = UUID.fromString("10203040-5060-7080-90a0-b0c0d0e0f001");
    private static final SourceCatalogDeployment DEPLOYMENT = new SourceCatalogDeployment("scope", "instance", 1);
    private static final LanceBlobStageEvidence.Expected GRANT =
            new LanceBlobStageEvidence.Expected(TX, 1234567, 65536, 65536);

    @Test
    void sourceOwnsEveryOriginalMemberAcrossTransactions() throws Exception {
        var dataSource = MigratedPostgres.create();
        var reservation = reservation();
        try (var c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            insertReservation(c, reservation);
            var issued = issue(c, reservation);
            assertThat(issued.firstDispatch()).isTrue();
            assertThat(issue(c, reservation).firstDispatch()).isFalse();
            assertThat(JdbcLanceBlobStages.inventory(c, reservation)).isEmpty();
            c.commit();
        }
        try (var c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            var issued = JdbcLanceBlobStages.reopen(c, reservation).orElseThrow();
            assertThat(issued.firstDispatch()).isFalse();
            var observed = JdbcLanceBlobStages.observe(c, reservation, issued.invocation(), inventory());
            JdbcLanceBlobStages.observe(c, reservation, issued.invocation(), inventory());
            assertThat(observed.inventory().getMembersCount()).isEqualTo(4);
            assertThat(JdbcLanceBlobStages.inventory(c, reservation).orElseThrow().inventory())
                    .isEqualTo(observed.inventory());
            c.commit();
        }
        for (int i = 0; i < 4; i++) {
            try (var c = dataSource.getConnection()) {
                c.setAutoCommit(false);
                assertThat(JdbcLanceBlobStages.progress(c, reservation, i).state())
                        .isEqualTo(CatalogWriteObjectState.RESERVED);
                JdbcLanceBlobStages.start(c, reservation, i);
                c.commit();
            }
            try (var c = dataSource.getConnection()) {
                c.setAutoCommit(false);
                var observed = JdbcLanceBlobStages.inventory(c, reservation).orElseThrow();
                var revision = observed.target(i).acknowledged("original-version-" + i);
                assertThat(JdbcLanceBlobStages.progress(c, reservation, i).state())
                        .isEqualTo(CatalogWriteObjectState.STARTED);
                JdbcLanceBlobStages.acknowledge(c, reservation, i, revision);
                c.commit();
            }
            try (var c = dataSource.getConnection()) {
                c.setAutoCommit(false);
                var observed = JdbcLanceBlobStages.inventory(c, reservation).orElseThrow();
                var revision = JdbcLanceBlobStages.acknowledged(c, reservation, i).orElseThrow();
                assertThat(revision.versionId()).isEqualTo("original-version-" + i);
                assertThat(JdbcLanceBlobStages.progress(c, reservation, i).state())
                        .isEqualTo(CatalogWriteObjectState.ACKNOWLEDGED);
                JdbcLanceBlobStages.confirm(c, reservation, i, revision,
                        HexFormat.of().formatHex(observed.inventory().getMembers(i).getSha256().toByteArray()));
                c.commit();
            }
        }
        try (var c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            var verified = JdbcLanceBlobStages.verified(c, reservation);
            assertThat(verified.manifest().revision().versionId()).isEqualTo("original-version-1");
            assertThat(verified.transaction().revision().versionId()).isEqualTo("original-version-2");
            assertThat(verified.dataAndMedia()).hasSize(2);
            try (var statement = c.createStatement();
                    var rows = statement.executeQuery("SELECT state FROM managed_source_prepare_invocations")) {
                assertThat(rows.next()).isTrue();
                // Complete verified inventory is still not local SDK retirement.
                assertThat(rows.getString(1)).isEqualTo("ISSUED");
            }
            var issued = JdbcLanceBlobStages.reopen(c, reservation).orElseThrow();
            assertThat(JdbcLanceBlobStages.retirement(c, reservation)).isEmpty();
            byte[] proof = retirement(issued.invocation());
            assertThat(JdbcLanceBlobStages.retire(c, reservation, issued.invocation(), proof)).isEqualTo(proof);
            c.commit();
        }
        try (var c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            var issued = JdbcLanceBlobStages.reopen(c, reservation).orElseThrow();
            byte[] proof = retirement(issued.invocation());
            assertThat(JdbcLanceBlobStages.retirement(c, reservation).orElseThrow()).isEqualTo(proof);
            assertThat(JdbcLanceBlobStages.retire(c, reservation, issued.invocation(), proof)).isEqualTo(proof);
            try (var statement = c.createStatement();
                    var rows = statement.executeQuery("SELECT state FROM managed_source_prepare_invocations")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("DRAINED");
            }
            c.commit();
        }
    }

    @Test
    void uncertainStageRetainsItsOriginalAllocationAndStartedMembers() throws Exception {
        var dataSource = MigratedPostgres.create();
        var reservation = reservation();
        try (var c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            insertReservation(c, reservation);
            var issued = issue(c, reservation);
            JdbcLanceBlobStages.observe(c, reservation, issued.invocation(), inventory());
            JdbcLanceBlobStages.start(c, reservation, 0);
            c.commit();
        }
        try (var c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            assertThat(issue(c, reservation).firstDispatch()).isFalse();
            assertThat(JdbcLanceBlobStages.acknowledged(c, reservation, 0)).isEmpty();
            assertThatThrownBy(() -> JdbcLanceBlobStages.start(c, reservation, 0))
                    .hasMessageContaining("already started");
            assertThatThrownBy(() -> JdbcLanceBlobStages.verified(c, reservation))
                    .hasMessageContaining("every original verified member");
            c.commit();
        }
    }

    @Test
    void terminalAbortWithUnknownPutCannotAcquireBlobRetirement() throws Exception {
        var dataSource = MigratedPostgres.create();
        var reservation = reservation().withRevisionAuthority(
                reservation().exactRevisionScopeSha256(), SourcePublicationReservation.WINNER_CHECKSUM_V3);
        try (var c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            insertReservation(c, reservation);
            var issued = issue(c, reservation);
            JdbcLanceBlobStages.observe(c, reservation, issued.invocation(), inventory());
            JdbcLanceBlobStages.start(c, reservation, 0);
            try (var abort = c.prepareStatement(
                    "UPDATE managed_source_publications SET state='ABORTED' WHERE fingerprint=?")) {
                abort.setString(1, reservation.fingerprint());
                assertThat(abort.executeUpdate()).isOne();
            }
            c.commit();
        }
        try (var c = dataSource.getConnection(); var statement = c.createStatement()) {
            try (var rows = statement.executeQuery("""
                    SELECT terminal_state,retired_at,confirmed_at,
                        (SELECT count(*) FROM managed_lance_blob_expirable_members),
                        (SELECT count(*) FROM managed_lance_blob_retirable)
                    FROM managed_lance_blob_retention
                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("ABORTED");
                assertThat(rows.getTimestamp(2)).isNull();
                assertThat(rows.getTimestamp(3)).isNull();
                assertThat(rows.getLong(4)).isZero();
                assertThat(rows.getLong(5)).isZero();
                assertThat(rows.next()).isFalse();
            }
            assertThatThrownBy(() -> statement.executeUpdate("""
                    UPDATE managed_lance_blob_retention
                    SET retired_at=clock_timestamp(),retirement_run='e767f3ce-aee0-45c9-9145-c6d39598df20'
                    """)).isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Blob retirement");
            assertThatThrownBy(() -> statement.executeUpdate("""
                    UPDATE managed_lance_blob_retention SET terminal_at=terminal_at-interval '90 days'
                    """)).isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Blob retirement");
            assertThatThrownBy(() -> statement.executeUpdate("""
                    INSERT INTO managed_lance_blob_absences(fingerprint,ordinal,observed_run,observation,absence_reason)
                    SELECT fingerprint,0,'e767f3ce-aee0-45c9-9145-c6d39598df20','ALREADY_ABSENT','NO_SUCH_KEY'
                    FROM managed_lance_blob_retention
                    """)).isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Blob absence");
            assertThat(JdbcLanceBlobStages.progress(c, reservation, 0).state())
                    .isEqualTo(CatalogWriteObjectState.STARTED);
        }
    }

    private static byte[] retirement(org.pangrova.connector.api.metadata.SourcePrepareInvocation invocation) {
        return LanceBlobStageControlResult.newBuilder().setInvocationId(invocation.invocationId())
                .setRequestSha256(ByteString.copyFrom(invocation.requestSha256()))
                .setState(LanceBlobStageControlResult.State.RETIRED).build().toByteArray();
    }

    private static org.pangrova.protocol.catalog.LanceBlobStageAuthority.StageGrant issue(
            Connection c, SourcePublicationReservation reservation) throws Exception {
        var now = Instant.now();
        var owner = new ExecutionAnchor(reservation.executionId(), "coordinator", "process", 1,
                now, now.plusSeconds(60));
        var digest = bytes("de".repeat(32)).toByteArray();
        if (JdbcLanceBlobStages.reopenLegacyStage(c, reservation).isPresent()) {
            return JdbcLanceBlobStages.issue(c, DEPLOYMENT, reservation, owner, GRANT,
                    "https://worker.invalid", digest);
        }
        assertThatThrownBy(() -> JdbcLanceBlobStages.issue(c, DEPLOYMENT, reservation, owner, GRANT,
                "https://worker.invalid", digest)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("New managed Blob stages require");
        assertThat(JdbcLanceBlobStages.reopenLegacyStage(c, reservation)).isEmpty();
        return HistoricalLanceBlobStageFixture.seed(c, DEPLOYMENT, reservation, owner, GRANT,
                "https://worker.invalid", digest);
    }

    private static SourcePublicationReservation reservation() {
        var base = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")), "id",
                ROOT, 1, 1, 0, 0, bytes("ab".repeat(32)).toByteArray(), new byte[]{1});
        return new SourcePublicationReservation(base, "ordinary", ID, MANIFEST, Optional.empty(), "11".repeat(32));
    }

    private static void insertReservation(Connection c, SourcePublicationReservation reservation) throws Exception {
        try (var insert = c.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,intent_owner_id,
                    intent_owner_incarnation,intent_owner_token,exact_revision_scope_sha256,exact_receipt_protocol)
                VALUES(?,?,'scope','instance',1,'tenant','db','media','id',?,1,1,0,'PREPARING',?,1,
                    decode(repeat('ab',32),'hex'),'coordinator','process',1,?,?)
                """)) {
            insert.setString(1, reservation.fingerprint());
            insert.setString(2, reservation.executionId());
            insert.setString(3, ROOT);
            insert.setString(4, MANIFEST);
            insert.setString(5, reservation.exactRevisionScopeSha256());
            insert.setObject(6, reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3
                    ? reservation.receiptProtocol() : null);
            insert.executeUpdate();
        }
    }

    private static byte[] inventory() {
        return LanceBlobStageInventory.newBuilder().setPublicationIntentSha256(bytes(ID))
                .setTransactionUuid(bytes("102030405060708090a0b0c0d0e0f001")).setTimestampNanos(1234567)
                .setVersion(1).setRows(4).addBlobFieldIds(0).setTotalBytes(40)
                .setInventorySha256(bytes("c6d3d6904d0519156ec59bba8dffb051d67bc5f9e55342cb162e479aef61242e"))
                .setPhysicalSchemaSha256(bytes("ab".repeat(32))).setSemanticSchemaSha256(bytes("ef".repeat(32)))
                .addMembers(member(Member.Role.MEDIA, "_blobs/media", "hello media"))
                .addMembers(member(Member.Role.MANIFEST, MANIFEST, "manifest"))
                .addMembers(member(Member.Role.TRANSACTION, "_transactions/0-" + TX + ".txn", "transaction"))
                .addMembers(member(Member.Role.DATA, "data/part.lance", "lance data")).build().toByteArray();
    }

    private static Member member(Member.Role role, String path, String data) {
        var payload = data.getBytes(StandardCharsets.UTF_8);
        return Member.newBuilder().setRole(role).setRelativePath(path).setSizeBytes(payload.length)
                .setSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(payload))).build();
    }

    private static ByteString bytes(String hex) { return ByteString.copyFrom(HexFormat.of().parseHex(hex)); }
}
