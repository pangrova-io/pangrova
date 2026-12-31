package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/**
 * Direct JUnit entrypoints for the existing Meta Dataset publication/export fixtures. Each case uses
 * the real MetaServer process and original lifecycle, jobs, holds and receipt authorities.
 */
class MetaDatasetExportContractsTest {

    @Test
    void genericPublicationRetainsOriginalReportReadRangesAndRetirement(@TempDir Path directory) throws Exception {
        MetaDatasetPublicationContract.run(directory, false);
    }

    @Test
    void exactRevisionPublicationRetainsProviderVersionsAndRetirement(@TempDir Path directory) throws Exception {
        MetaDatasetPublicationContract.run(directory, true);
    }

    @Test
    void featureViewRejectsMultipleOutputsAndForeignModelRevision(@TempDir Path directory) throws Exception {
        MetaFeatureExportContract.run(directory);
    }

    @Test
    void mixedRetainedSourcesKeepOnlyTheirOwnFrozenLocalScan(@TempDir Path directory) throws Exception {
        MetaMixedExportContract.run(directory);
    }

    @Test
    void cancelledPublicationKeepsCompleteOriginalsWithoutInventingAManifest(@TempDir Path directory) throws Exception {
        MetaDatasetExportFixture.verifyCancelledOriginals(directory);
    }

    @Test
    void failedPageKeepsOriginalReceiptsAndBlocksShellRetirementUntilReclaimed(@TempDir Path directory) throws Exception {
        MetaDatasetExportFixture.verifyFailedOriginals(directory);
    }

    @Test
    void privateTypedPublicationRequiresIndependentQualificationAuthorization(@TempDir Path directory) throws Exception {
        MetaDatasetExportFixture.verifyPrivateTypedLease(directory);
    }

    @Test
    void qualifiedOssOrderedReportRecoversAcrossReopenAndPublishesOriginalReceipt(@TempDir Path directory)
            throws Exception {
        MetaDatasetExportFixture.verifyOssReportedCandidate(directory);
    }
}
