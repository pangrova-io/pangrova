package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;

/** Real official SDK stage across the Worker process boundary, PG issuance and SDK publication. */
@Isolated
class PaimonIndependentCompactionWireTest {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(240)
    void s3WorkerUsesExactOriginalAuthority(boolean multiplePartitions) throws Exception {
        exerciseS3(createWorkerRecoveryDatabase(), directory, multiplePartitions);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(240)
    void ossWorkerUsesExactOriginalAuthority(boolean multiplePartitions) throws Exception {
        exerciseOss(createWorkerRecoveryDatabase(), directory, multiplePartitions);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(240)
    void unsubmittedMetadataRetiresWithoutPublishing(boolean replace) throws Exception {
        exerciseS3Unsubmitted(createWorkerRecoveryDatabase(), directory, replace);
    }

    static void exerciseS3Unsubmitted(DataSource db, Path directory, boolean replace) throws Exception {
        exerciseS3(db, directory, true, replace
                ? PaimonRetainedCompactionStageProbe.Completion.ABANDON_WITH_REPLACEMENT
                : PaimonRetainedCompactionStageProbe.Completion.ABANDON_BEFORE_METADATA);
    }

    private static DataSource createWorkerRecoveryDatabase() throws Exception {
        // The distributed role's retirement check observes the canonical shuffle schema, whose
        // independently owned migrations share the control chain's fixed public identities.
        return MigratedPostgres.createCoLocatedWithShuffle("worker-recovery");
    }

    static void exerciseS3(DataSource db, Path directory, boolean multiplePartitions) throws Exception {
        exerciseS3(db, directory, multiplePartitions, PaimonRetainedCompactionStageProbe.Completion.PUBLISH);
    }

    private static void exerciseS3(DataSource db, Path directory, boolean multiplePartitions,
            PaimonRetainedCompactionStageProbe.Completion completion) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        S3SdkWireFixture.exercise(directory, "session-test", fixture -> {
            var storage = new S3FormatSdkWireIntegrationTest.OfficialS3(fixture);
            var coordinator = Files.createDirectory(directory.resolve("coordinator"));
            Path workerTrust = directory.resolve("s3-wire-trust.jks");
            fixture.wire().writeTrustStore(workerTrust, "test-fixture".toCharArray());
            PaimonSdkSessionTests.exerciseCompactionAdmission(db, coordinator, storage, fixture.wire().endpoint(),
                    "us-west-1", workerTrust, () -> {}, multiplePartitions, completion);
        });
    }

    static void exerciseOss(DataSource db, Path directory, boolean multiplePartitions) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        // Generated-value validation reopens the persisted declaration through a fresh serving connector.
        OssSdkWireFixture.exerciseDefaultTrust(directory, "paimon-compact-wire", fixture -> {
            var storage = new PaimonOssSdkWireTest.OfficialOss(fixture);
            var coordinator = Files.createDirectory(directory.resolve("coordinator"));
            PaimonSdkSessionTests.exerciseCompactionAdmission(db, coordinator, storage, fixture.wire().endpoint(),
                    "cn-hangzhou", fixture.root(), () -> {}, multiplePartitions);
        });
    }
}
