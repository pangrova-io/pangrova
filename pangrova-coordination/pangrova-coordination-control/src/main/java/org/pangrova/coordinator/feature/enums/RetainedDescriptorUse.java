package org.pangrova.coordinator.feature.enums;

import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;

/** Descriptor domain selection derived from one exact retained source observation. */
public enum RetainedDescriptorUse {
    COVERAGE,
    PHYSICAL_LOCATOR;

    /** Selects the descriptor belonging to this retained-source observation. */
    public DataSplit fromPaimon(PaimonRetainedFileRead file) {
        return switch (this) {
            case COVERAGE -> file.candidate().descriptor();
            case PHYSICAL_LOCATOR -> file.submissionSplit();
        };
    }
}
