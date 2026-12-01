package org.pangrova.coordinator.materialization;

import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.materialization.api.exception.MaterializationException;

/** Retention acquisition is not sufficient to grant a source's Native CTAS execution path. */
final class MaterializationSourceReadAdmission {
    private MaterializationSourceReadAdmission() {}

    static void requireNativeCtas(SourceRef source, SourceSnapshotRef snapshot) {
        if ("lance".equals(source.connectorId())) {
            throw MaterializationException.capabilityUnavailable(
                    "Lance materialization requires protected exact accepted-source CTAS dispatch");
        }
        if (snapshot.isEmptySource()) {
            // A first commit can occur after describing the empty table. The ordinary Native
            // CTAS session only carries positive snapshot selectors, so omission would read latest.
            throw MaterializationException.capabilityUnavailable(
                    "Native materialization requires an exact empty-source selection for " + source.canonicalName());
        }
    }
}
