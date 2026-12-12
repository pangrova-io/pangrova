package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.common.enums.StorageType;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import java.nio.file.Path;

/** Official SDK stage, independent in-process Worker drain and exact PostgreSQL publication. */
class PaimonCompactionAdmissionIntegrationTest {
    @TempDir Path scratch;

    @ParameterizedTest
    @EnumSource(value = StorageType.class, names = {"S3", "OSS"})
    void publishesExactCompletedRetainedCompaction(StorageType provider) throws Exception {
        var db = MigratedPostgres.create();
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        PaimonSdkSessionTests.exerciseCompactionAdmission(db, scratch, provider);
    }

    @ParameterizedTest
    @EnumSource(value = StorageType.class, names = {"S3", "OSS"})
    void publishesExactCompactionAcrossIndependentlyDrainedPages(StorageType provider) throws Exception {
        var db = MigratedPostgres.create();
        PaimonCatalogAuthorityIntegrationTest.installSecurity(db);
        PaimonSdkSessionTests.exercisePagedCompactionAdmission(db, scratch, provider);
    }
}
