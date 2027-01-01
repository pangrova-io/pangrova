package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Actual official SDK receipt bytes for both providers with no internal metadata store. */
class PaimonCatalogAuthorityIntegrationTest {
    @ParameterizedTest
    @ValueSource(strings = {"s3", "oss"})
    void retainedSdkFilesUseTheOriginalMetaExecution(String provider) throws Exception {
        PaimonSdkSessionTests.exerciseProvider(provider);
    }
}
