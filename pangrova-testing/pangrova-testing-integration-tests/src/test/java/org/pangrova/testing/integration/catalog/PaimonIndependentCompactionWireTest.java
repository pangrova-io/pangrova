package org.pangrova.testing.integration.catalog;

import org.flywaydb.core.Flyway;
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

    private static DataSource createWorkerRecoveryDatabase() throws Exception {
        DataSource source = MigratedPostgres.create();
        // The distributed role's retirement check observes the canonical shuffle
        // schema, whose independently owned migrations are applied by the service.
        Flyway.configure().dataSource(source).schemas("shuffle").defaultSchema("shuffle")
                .locations("classpath:org/pangrova/shuffle/migration").load().migrate();
        return source;
    }

    static void exerciseS3(DataSource db, Path directory, boolean multiplePartitions) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        S3SdkWireFixture.exercise(directory, "session-test", fixture -> {
            var storage = new S3FormatSdkWireIntegrationTest.OfficialS3(fixture);
            var coordinator = Files.createDirectory(directory.resolve("coordinator"));
            Path workerTrust = directory.resolve("s3-wire-trust.jks");
            fixture.wire().writeTrustStore(workerTrust, "test-fixture".toCharArray());
            PaimonSdkSessionTests.exerciseCompactionAdmission(db, coordinator, storage, fixture.wire().endpoint(),
                    "us-west-1", workerTrust, () -> {}, multiplePartitions);
        });
    }

    static void exerciseOss(DataSource db, Path directory, boolean multiplePartitions) throws Exception {
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        OssSdkWireFixture.exercise(directory, "paimon-compact-wire", fixture -> {
            var storage = new PaimonOssSdkWireTest.OfficialOss(fixture);
            var coordinator = Files.createDirectory(directory.resolve("coordinator"));
            PaimonSdkSessionTests.exerciseCompactionAdmission(db, coordinator, storage, fixture.wire().endpoint(),
                    "cn-hangzhou", fixture.root(), () -> {}, multiplePartitions);
        });
    }
}
