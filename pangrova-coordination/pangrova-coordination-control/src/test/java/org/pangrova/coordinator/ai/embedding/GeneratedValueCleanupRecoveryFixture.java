package org.pangrova.coordinator.ai.embedding;

import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.generation.api.generatedvalue.GeneratedValueSnapshotPin.Reservation;

/** Replays the real connector step of an interrupted original cleanup, before its ledger acknowledgement. */
public final class GeneratedValueCleanupRecoveryFixture {
    private GeneratedValueCleanupRecoveryFixture() {}

    /** Releases only the actual claimed connector owner without recording its ledger completion. */
    public static void releaseBeforeFinalization(Reservation original, CatalogRegistry catalogs) {
        GeneratedValueRetainedSource.release(original, catalogs);
    }
}
