package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.file.Path;
import java.util.Optional;

@Testcontainers
class CdcKafkaPublicationIntegrationTest extends ContainerTestBase {

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.0")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");

    @TempDir Path warehouse;

    @Test
    void observesActualTargetKeysAndSdkOwnersWithoutQualifyingMultiPartitionPublication() throws Exception {
        CdcTargetOwnershipObservationFixture.verify(warehouse, KAFKA.getBootstrapServers());
    }

    @Test
    void observesOfficialTypedSourceDeclarationsWithoutQualifyingMultiPartitionPublication() throws Exception {
        CdcDeclaredSourceObservationFixture.verify(KAFKA.getBootstrapServers());
    }

    @Test
    void officialKafkaTransactionAcrossPartitionsPublishesPaimonAndRecoversDurableCheckpoint() throws Exception {
        CdcTypedJsonPublicationIntegrationTest.verifyPaimonKafkaPublication(
                (PGSimpleDataSource) MigratedPostgres.create(), warehouse, KAFKA.getBootstrapServers());
    }

    @Test
    void officialKafkaTransactionAcrossPartitionsPublishesIcebergAndRecoversDurableCheckpoint() throws Exception {
        CdcTypedJsonPublicationIntegrationTest.verifyIcebergKafkaPublication(
                (PGSimpleDataSource) MigratedPostgres.create(), warehouse, KAFKA.getBootstrapServers());
    }
    @Test
    void officialNumericMapKafkaTransactionPublishesPaimonAndRecoversCheckpoint() throws Exception {
        CdcNumericMapPublicationIntegrationTest.verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }

    @Test
    void officialNumericMapKafkaTransactionPublishesIcebergAndRecoversCheckpoint() throws Exception {
        CdcNumericMapPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }
    @Test
    void officialTimeOfDayKafkaPublishesPaimonAndRecoversCheckpoint() throws Exception {
        CdcTemporalPublicationIntegrationTest.verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }

    @Test
    void officialTimeOfDayKafkaPublishesIcebergAndRecoversCheckpoint() throws Exception {
        CdcTemporalPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }
    @Test
    void officialZonedTimestampKafkaPublishesPaimonAndRecoversCheckpoint() throws Exception {
        CdcZonedTimestampPublicationIntegrationTest.verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }

    @Test
    void officialZonedTimestampKafkaPublishesIcebergAndRecoversCheckpoint() throws Exception {
        CdcZonedTimestampPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }
    @Test
    void officialCanalBinaryKafkaPublishesPaimonAndRecoversCheckpoint() throws Exception {
        CdcCanalBinaryPublicationIntegrationTest.verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }

    @Test
    void officialCanalBinaryKafkaPublishesIcebergAndRecoversCheckpoint() throws Exception {
        CdcCanalBinaryPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }
    @Test
    void officialCanalCalendarKafkaPublishesPaimonAndRecoversCheckpoint() throws Exception {
        CdcCanalCalendarPublicationIntegrationTest.verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }

    @Test
    void officialCanalCalendarKafkaPublishesIcebergAndRecoversCheckpoint() throws Exception {
        CdcCanalCalendarPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialFloatMapKafkaTransactionRequiresDistinctTargetPaimonKeys(boolean reject) throws Exception {
        CdcFloatMapPublicationIntegrationTest.verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()), reject);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialFloatMapKafkaTransactionRequiresDistinctTargetIcebergKeys(boolean reject) throws Exception {
        CdcFloatMapPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()), reject);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialIntegralDecimalKafkaPublishesPaimonAndRecoversCheckpoint(boolean reject) throws Exception {
        CdcIntegralDecimalPublicationIntegrationTest.verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()), reject);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialIntegralDecimalKafkaPublishesIcebergAndRecoversCheckpoint(boolean reject) throws Exception {
        CdcIntegralDecimalPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()), reject);
    }
    @Test
    void officialNestedDefaultsKafkaPublishesIcebergAndRecoversCheckpoint() throws Exception {
        CdcNestedDefaultPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialDeclaredFloatingKafkaPublishesPaimonOnlyWithoutImplicitDecimalRounding(boolean reject)
            throws Exception {
        CdcDeclaredFloatingPublicationIntegrationTest.verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()), reject);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialDeclaredFloatingKafkaPublishesIcebergOnlyWithoutImplicitDecimalRounding(boolean reject)
            throws Exception {
        CdcDeclaredFloatingPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()), reject);
    }
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialCanalFloatingKafkaPublishesPaimonOnlyWithoutImplicitDecimalRounding(boolean reject)
            throws Exception {
        CdcDeclaredFloatingPublicationIntegrationTest.verifyCanalPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()), reject);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void officialCanalFloatingKafkaPublishesIcebergOnlyWithoutImplicitDecimalRounding(boolean reject)
            throws Exception {
        CdcDeclaredFloatingPublicationIntegrationTest.verifyCanalIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()), reject);
    }

    @Test
    void officialCanalBitKafkaPublishesPaimonAndRecoversCheckpoint() throws Exception {
        CdcCanalBitPublicationIntegrationTest.verifyPaimon((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }

    @Test
    void officialCanalBitKafkaPublishesIcebergAndRecoversCheckpoint() throws Exception {
        CdcCanalBitPublicationIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                warehouse, Optional.of(KAFKA.getBootstrapServers()));
    }
}
