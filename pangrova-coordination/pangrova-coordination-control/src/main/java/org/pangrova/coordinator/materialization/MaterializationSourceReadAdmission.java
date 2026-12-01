package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.materialization.api.exception.MaterializationException;

/** Retention acquisition is not sufficient to grant a source's Native CTAS execution path. */
final class MaterializationSourceReadAdmission {
    private MaterializationSourceReadAdmission() {}

    static void requireNativeCtas(SourceRef source) {
        if ("lance".equals(source.connectorId())) {
            throw MaterializationException.capabilityUnavailable(
                    "Lance materialization requires protected exact accepted-source CTAS dispatch");
        }
    }
}
