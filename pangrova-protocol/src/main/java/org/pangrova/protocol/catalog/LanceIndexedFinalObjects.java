package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

import java.util.List;

/** Original bounded INDEX object ledger, not part of the ordinary connector SPI. */
@Internal
public interface LanceIndexedFinalObjects extends MaintenanceStageObjectAuthority.Session {
    List<MaintenanceStageObjectAuthority.Recorded> reserveIndexedAll(
            LanceCompactionIndexCandidate.CompleteInventory proposal);

    List<MaintenanceStageObjectAuthority.Recorded> reopenIndexedFinalOutputs();
}
