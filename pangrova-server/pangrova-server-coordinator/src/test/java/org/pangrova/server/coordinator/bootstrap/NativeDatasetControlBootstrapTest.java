package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.types.enums.PangrovaType;

import java.nio.file.Path;
import java.util.List;

/**
 * Original schema authority, elected Native Worker, public SQL, physical sidecars and explicit
 * replay.
 */
class NativeDatasetControlBootstrapTest extends ContainerTestBase {
    @TempDir Path directory;
    private static final List<ConnectorTableMetadata.Column> COLUMNS =
            List.of(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER));

    @Test
    void originalMetaCatalogSchemaCommandRequiresALiveWorkerCredentialAndOriginalSdkEvidence()
            throws Exception {
        NativeDatasetMetaSchemaCheck.check(directory, COLUMNS);
    }

    @Test
    void lateBindingPublicationAndCloseFollowRealServiceLifecycle() throws Exception {
        NativeDatasetPublicationContract.run(directory, true);
    }

    @Test
    void oneElectedNativeWinnerSurvivesLostReplyAndTwoReplaysWithoutNewObjectsOrVersions()
            throws Exception {
        // Both replays recover the exact same SQL receipt, Native winner and immutable sidecar.
        // Sending two SDK preparations for one fingerprint would violate the V17 write-once
        // contract.
        NativeDatasetPublicationContract.run(directory, false);
    }
}
