package org.pangrova.testing.integration.e2e.streaming;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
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

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Real committed Kafka MERGE, original SDK Worker lifecycle and durable successor publication. */
@Testcontainers
class CdcKafkaPreparedSdkRecoveryIntegrationTest extends ContainerTestBase {
    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.0")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void recoverCommittedKafkaMergeAfterOriginalWorkerReleasesCatalog(boolean published, @TempDir Path directory)
            throws Exception {
        verify((PGSimpleDataSource) MigratedPostgres.create(), directory, published, KAFKA.getBootstrapServers());
    }

    @Test
    void independentWorkersKeepBothSlotsUsefulAndPublishOriginalDurablePlanOrder(@TempDir Path directory)
            throws Exception {
        CdcMultiPartitionSdkPublicationFixture.verify((PGSimpleDataSource) MigratedPostgres.create(),
                directory, KAFKA.getBootstrapServers());
    }

    @Test
    void ordinaryShortKafkaPollsShareOneBoundedAppendBatchWithoutChangingDurableCoverage(@TempDir Path directory)
            throws Exception {
        CdcMultiPartitionSdkPublicationFixture.verifyShortPolls((PGSimpleDataSource) MigratedPostgres.create(),
                directory, KAFKA.getBootstrapServers());
    }

    @Test
    void icebergShortPollBatchesPublishOneDurableOriginalCohort(@TempDir Path directory) throws Exception {
        CdcMultiPartitionSdkPublicationFixture.verifyIcebergShortPolls((PGSimpleDataSource) MigratedPostgres.create(),
                directory, KAFKA.getBootstrapServers());
    }

    @Test
    void localPaimonShortPollsKeepOriginalBoundedPublicationAndOffsets(@TempDir Path directory) throws Exception {
        CdcMultiPartitionSdkPublicationFixture.verifyLocalShortPolls((PGSimpleDataSource) MigratedPostgres.create(),
                directory, KAFKA.getBootstrapServers());
    }

    @Test
    void localIcebergShortPollsKeepOriginalBoundedPublicationAndOffsets(@TempDir Path directory) throws Exception {
        CdcMultiPartitionSdkPublicationFixture.verifyLocalIcebergShortPolls(
                (PGSimpleDataSource) MigratedPostgres.create(), directory, KAFKA.getBootstrapServers());
    }

    @Test
    void realPaimonWorkersPublishTheOriginalCanalBinaryIntegerValue(@TempDir Path directory) throws Exception {
        CdcMultiPartitionSdkPublicationFixture.verifyPaimonCanalFloating(
                (PGSimpleDataSource) MigratedPostgres.create(), directory, KAFKA.getBootstrapServers());
    }

    @Test
    void realIcebergWorkersPublishTheOriginalCanalBinaryIntegerValue(@TempDir Path directory) throws Exception {
        CdcMultiPartitionSdkPublicationFixture.verifyIcebergCanalFloating(
                (PGSimpleDataSource) MigratedPostgres.create(), directory, KAFKA.getBootstrapServers());
    }

    @Test
    void localPaimonMergeStagesOneOrderedSessionAcrossRealKafkaPolls(@TempDir Path directory) throws Exception {
        CdcPreparedSdkRecoveryIntegrationTest.verifyLocalMerge((PGSimpleDataSource) MigratedPostgres.create(),
                directory, produceMerge(KAFKA.getBootstrapServers()));
    }

    @Test
    void localIcebergMergeStagesOneOrderedSessionAcrossRealKafkaPolls(@TempDir Path directory) throws Exception {
        CdcPreparedSdkRecoveryIntegrationTest.verifyLocalIcebergMerge(
                (PGSimpleDataSource) MigratedPostgres.create(), directory, produceMerge(KAFKA.getBootstrapServers()));
    }

    @Test
    void localPaimonMergeNormalizesExactCanalIntegerImages(@TempDir Path directory) throws Exception {
        CdcPreparedSdkRecoveryIntegrationTest.verifyLocalExactMerge((PGSimpleDataSource) MigratedPostgres.create(),
                directory, produceExactMerge(KAFKA.getBootstrapServers()));
    }

    @Test
    void localIcebergMergeNormalizesExactCanalIntegerImages(@TempDir Path directory) throws Exception {
        CdcPreparedSdkRecoveryIntegrationTest.verifyLocalIcebergExactMerge(
                (PGSimpleDataSource) MigratedPostgres.create(), directory, produceExactMerge(KAFKA.getBootstrapServers()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void declaredSourceKeysTraverseTheOriginalLocalJournalAndSdk(boolean iceberg, @TempDir Path directory)
            throws Exception {
        CdcPreparedSdkRecoveryIntegrationTest.verifyDeclaredKeyMerge((PGSimpleDataSource) MigratedPostgres.create(),
                directory, KAFKA.getBootstrapServers(), iceberg, true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void declaredSourceKeysTraverseTheOriginalWorkerAndSuccessorJournal(boolean iceberg, @TempDir Path directory)
            throws Exception {
        CdcPreparedSdkRecoveryIntegrationTest.verifyDeclaredKeyMerge((PGSimpleDataSource) MigratedPostgres.create(),
                directory, KAFKA.getBootstrapServers(), iceberg, false);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void recoverIcebergCommittedKafkaMergeAfterOriginalWorkerReleasesCatalog(boolean published, @TempDir Path directory)
            throws Exception {
        CdcPreparedSdkRecoveryIntegrationTest.verifyIceberg((PGSimpleDataSource) MigratedPostgres.create(),
                directory, published, produceMerge(KAFKA.getBootstrapServers()));
    }

    static void verify(PGSimpleDataSource db, Path directory, boolean published, String bootstrap) throws Exception {
        CdcPreparedSdkRecoveryIntegrationTest.verify(db, directory, published, produceMerge(bootstrap));
    }

    static Map<String, String> produceMerge(String bootstrap) throws Exception {
        return produceMerge(bootstrap, false);
    }

    static Map<String, String> produceExactMerge(String bootstrap) throws Exception {
        return produceMerge(bootstrap, true);
    }

    private static Map<String, String> produceMerge(String bootstrap, boolean exactNumerics) throws Exception {
        String topic = "cdc-worker-recovery-" + UUID.randomUUID();
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "transactional.id", "fixture-" + UUID.randomUUID(),
                "key.serializer", ByteArraySerializer.class.getName(),
                "value.serializer", ByteArraySerializer.class.getName()))) {
            producer.initTransactions();
            producer.beginTransaction();
            if (exactNumerics) {
                send(producer, topic, (byte) 3, exactFixture("insert"));
                send(producer, topic, (byte) 3, exactFixture("update"));
            } else {
                send(producer, topic, (byte) 1, """
                        {"type":"UPDATE","database":"raw","table":"events","es":1700000000000,
                         "data":[{"id":1,"region":"q","value":9}],"old":[{"region":"x","value":4}]}
                        """);
                send(producer, topic, (byte) 2, """
                        {"type":"DELETE","database":"raw","table":"events","es":1700000001000,
                         "data":[{"id":2,"region":"x","value":8}]}
                        """);
            }
            producer.commitTransaction();
        }
        return Map.of("bootstrap.servers", bootstrap, "topic", topic, "auto.offset.reset", "earliest",
                "max.poll.records", "1");
    }

    // Generated with released Canal 1.1.8 FlatMessage's binary REAL/DOUBLE string representation.
    private static String exactFixture(String change) throws java.io.IOException {
        String path = "/cdc/canal-merge-exact-" + change + ".json";
        try (var bytes = java.util.Objects.requireNonNull(
                CdcKafkaPreparedSdkRecoveryIntegrationTest.class.getResourceAsStream(path))) {
            return new String(bytes.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static void send(KafkaProducer<byte[], byte[]> producer, String topic, byte key, String value)
            throws Exception {
        producer.send(new ProducerRecord<>(topic, 0, new byte[] {key}, value.getBytes(StandardCharsets.UTF_8)))
                .get(30, TimeUnit.SECONDS);
    }
}
