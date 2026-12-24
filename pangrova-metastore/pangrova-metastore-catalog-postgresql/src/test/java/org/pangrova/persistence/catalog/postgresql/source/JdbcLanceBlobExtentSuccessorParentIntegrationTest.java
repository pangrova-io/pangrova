package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal.PriorExtent;
import org.pangrova.protocol.catalog.LanceBlobExtentSuccessorParent;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real catalog transaction and typed retained root; pack contents are synthetic structural fixture evidence. */
class JdbcLanceBlobExtentSuccessorParentIntegrationTest {
    @Test
    void originalS3ExtentParentBeyondLegacyLimitNeverReadsCompleteMembership() throws Exception {
        verify(MigratedPostgres.create(), false);
    }

    @Test
    void originalOssExtentParentBeyondLegacyLimitNeverReadsCompleteMembership() throws Exception {
        verify(MigratedPostgres.create(), true);
    }

    static void verify(DataSource ds, boolean oss) throws Exception {
        String legacy = JdbcSourceJoinedPreparationIntegrationTest.createAcceptedLegacyBlobFixture(ds, oss);
        try (var c = ds.getConnection()) {
            var old = JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, legacy);
            var firstReservation = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, old,
                    "a".repeat(64), "extent-first");
            c.setAutoCommit(false);
            assertThat(JdbcLanceBlobExtentParents.originalIsExtent(c, firstReservation)).isFalse();
            var firstPrior = JdbcLanceBlobExtentParents.originalLegacyOrigins(c, firstReservation).prior();
            c.commit();
            c.setAutoCommit(true);
            var first = append(c, old, "a".repeat(64), "extent-first", 4096 - firstPrior.rows(), firstPrior);
            var secondReservation = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, first,
                    "b".repeat(64), "extent-second");
            c.setAutoCommit(false);
            assertThat(JdbcLanceBlobExtentParents.originalIsExtent(c, secondReservation)).isTrue();
            var firstParent = JdbcLanceBlobExtentParents.originalSuccessor(c, secondReservation, writeCatalog(first));
            assertThat(firstParent.rows()).isEqualTo(4096);
            c.commit();
            c.setAutoCommit(true);
            var second = append(c, first, "b".repeat(64), "extent-second", 2, firstParent.prior());
            var thirdReservation = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, second,
                    "c".repeat(64), "extent-next");
            c.setAutoCommit(false);
            try {
                var probe = JdbcLanceBlobExtentClosureMigrationTest.probe(c);
                assertThat(JdbcLanceBlobExtentParents.originalIsExtent(probe.connection(), thirdReservation)).isTrue();
                var parent = JdbcLanceBlobExtentParents.originalSuccessor(probe.connection(), thirdReservation,
                        writeCatalog(second));
                assertThat(parent.rows()).isEqualTo(4098);
                assertThat(parent.prior().packSha256()).isEqualTo(parent.closure().extentPack().root().getPackSha256());
                assertThat(parent.closure().extentPack().root().getParentPackSha256())
                        .isEqualTo(firstParent.prior().packSha256());
                assertThat(LanceBlobExtentSuccessorParent.decode(parent.wire(), catalog(second),
                        second.datasetUri(), second.exactRevisionScopeSha256()).wire()).isEqualTo(parent.wire());
                assertThat(parent.wire().getReceipts().getObjectsCount()).isZero();
                assertThat(parent.wire().getReceipts().hasCompleteMembershipSha256()).isFalse();
                assertThat(probe.statements()).hasSize(5).noneMatch(sql -> sql.contains("closure_members"));
                assertThatThrownBy(() -> JdbcLanceBlobExtentParents.originalIsExtent(c, secondReservation))
                        .isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> JdbcSourceExactClosures.enrollExtent(c, second.deployment(), secondReservation))
                        .isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> JdbcLanceBlobExtentParents.originalLegacyOrigins(c, thirdReservation))
                        .isInstanceOf(IllegalStateException.class);
            } finally {
                c.rollback();
            }
        }
    }

    private static AcceptedSourceSnapshot append(Connection c, AcceptedSourceSnapshot base, String intent,
            String execution, long delta, PriorExtent prior) throws SQLException {
        var candidate = JdbcLanceBlobExtentClosureMigrationTest.reserve(c, base.membershipId(), intent,
                execution, delta);
        var reservation = JdbcLanceBlobExtentClosureMigrationTest.legacyReservation(c, base, intent, execution);
        c.setAutoCommit(false);
        try {
            JdbcSourceExactClosures.enrollExtent(c, base.deployment(), reservation);
            assertThat(JdbcSourceExactClosures.originalClosureEnrollment(c, reservation)).isEqualTo(2);
            JdbcSourceExactClosures.enrollExtent(c, base.deployment(), reservation);
            c.commit();
        } finally {
            c.rollback();
            c.setAutoCommit(true);
        }
        JdbcLanceBlobExtentClosureMigrationTest.prepareTyped(c, candidate, reservation, prior,
                ByteString.fromHex(Sha256Digests.sha256Hex("synthetic member root " + intent)),
                Sha256Digests.sha256Hex("synthetic pack " + intent));
        return JdbcLanceBlobExtentClosureMigrationTest.acceptedReference(c, intent);
    }

    private static LanceOriginalInputCohort.ExtentWriteCatalog writeCatalog(AcceptedSourceSnapshot reference) {
        return LanceOriginalInputCohort.successorCatalog(WriteOutputBinding.newBuilder()
                .setLance(LanceWriteBinding.newBuilder().setCatalog(catalog(reference))).build().toByteArray());
    }

    private static CatalogExecutionBinding catalog(AcceptedSourceSnapshot snapshot) {
        return CatalogExecutionBinding.newBuilder().setCatalogName(snapshot.deployment().catalog())
                .setConnectorProvider("lance").setCatalogIncarnationId(snapshot.deployment().incarnation())
                .setCatalogRevision(snapshot.deployment().revision())
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[] {1})).build();
    }
}
