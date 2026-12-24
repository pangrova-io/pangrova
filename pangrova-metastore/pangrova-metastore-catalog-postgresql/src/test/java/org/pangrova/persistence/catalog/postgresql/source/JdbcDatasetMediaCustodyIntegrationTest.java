package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.persistence.catalog.postgresql.source.JdbcSourceRevisionReceiptIntegrationTest.completeAfterContenderWaits;
import static org.pangrova.persistence.catalog.postgresql.source.JdbcSourceRevisionReceiptIntegrationTest.seedCleanupRegistrationCompetition;

class JdbcDatasetMediaCustodyIntegrationTest {
    @Test
    void datasetMediaAndCleanupRecheckOriginalCustodyAfterEitherTransactionWins() throws Exception {
        exerciseDatasetCustodyFence(MigratedPostgres.create(), true, true);
        exerciseDatasetCustodyFence(MigratedPostgres.create(), true, false);
        exerciseDatasetCustodyFence(MigratedPostgres.create(), false, true);
        exerciseDatasetCustodyFence(MigratedPostgres.create(), false, false);
    }

    static void exerciseDatasetCustodyFence(DataSource source, boolean cleanupFirst, boolean commitFirst)
            throws Exception {
        var retiring = seedCleanupRegistrationCompetition(source).retiring();
        var revision = JdbcSourceRevisionReceipts.derive(retiring, new SourceObjectPage.ObjectReference(
                "_pangrova/staged/transaction-" + "c".repeat(64) + ".pb", 11, SourceObjectPurpose.WINNER_SIDECAR,
                "shared-version", "c".repeat(64))).orElseThrow();
        var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var first = source.getConnection(); var second = source.getConnection()) {
            first.setAutoCommit(false);
            second.setAutoCommit(false);
            int contender = second.unwrap(org.postgresql.PGConnection.class).getBackendPID();
            java.util.concurrent.Future<?> outcome;
            if (cleanupFirst) {
                assertThat(JdbcSourceObjectCleanup.reserve(first, retiring, true)).isPresent();
                outcome = executor.submit(() -> {
                    if (commitFirst) {
                        assertThatThrownBy(() ->
                                DatasetMediaCleanupAssertions.addDatasetMediaOwner(second, "late", revision, null, true))
                                .hasMessageContaining("Dataset media object version is held by exact cleanup");
                        second.rollback();
                        DatasetMediaCleanupAssertions.addDatasetMediaOwner(second, "other-bucket",
                                revision, "independent-bucket", true);
                        var different = new ExactObjectRevision(revision.provider(), revision.scopeSha256(),
                                revision.objectKey(), "different-version", revision.sizeBytes());
                        DatasetMediaCleanupAssertions.addDatasetMediaOwner(
                                second, "other-version", different, "bucket", true);
                    } else {
                        DatasetMediaCleanupAssertions.addDatasetMediaOwner(second, "rollback", revision, "bucket", true);
                    }
                    return null;
                });
            } else {
                DatasetMediaCleanupAssertions.addDatasetMediaOwner(first, "winner", revision, "bucket", true);
                outcome = executor.submit(() -> {
                    assertThat(JdbcSourceObjectCleanup.reserve(second, retiring, true).isPresent())
                            .isEqualTo(!commitFirst);
                    return null;
                });
            }
            completeAfterContenderWaits(first, contender, commitFirst);
            outcome.get(5, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }
}
