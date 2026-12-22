package org.pangrova.connector.api.metadata.table;

import java.util.Objects;

/** Metadata-only selection for the governed Worker COMPACT host, not an execution grant. */
public record WorkerCompactionSource(TableIdentity identity, TableVersionToken version,
        boolean recordedPlannerRequired) {
    public WorkerCompactionSource {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(version, "version");
    }
}
