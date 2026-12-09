package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import java.nio.file.Path;

/** Official Paimon JDBC catalog and durable PostgreSQL CDC receipt; local deterministic source records. */
class PaimonCdcJdbcPublicationIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void successiveUpdatesAcrossPollsUseOneOrderedSdkWriterAndRecoverExactReceipt() throws Exception {
        CdcCheckpointPublicationIntegrationTest.verifyPaimonJdbcOrderedUpdates(
                (PGSimpleDataSource) MigratedPostgres.create(), warehouse);
    }

    @ParameterizedTest
    @CsvSource({"INSERT,false", "MERGE,false", "INSERT,true", "MERGE,true"})
    void exactRangePublishesAndRecoversWithIndependentCatalogs(String mode, boolean visible) throws Exception {
        CdcCheckpointPublicationIntegrationTest.verifyPaimonJdbcPublication(
                (PGSimpleDataSource) MigratedPostgres.create(), warehouse, mode, visible);
    }
}
