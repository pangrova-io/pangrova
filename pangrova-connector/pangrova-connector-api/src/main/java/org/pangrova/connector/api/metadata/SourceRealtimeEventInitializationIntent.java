package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.security.MessageDigest;
import java.util.Objects;

/** Original one-time initialization of an already accepted empty event table, not a second catalog. */
@Experimental
public record SourceRealtimeEventInitializationIntent(String executionId, SourceSnapshot base,
        SourceTableState target) {
    public SourceRealtimeEventInitializationIntent {
        Objects.requireNonNull(base);
        Objects.requireNonNull(target);
        if (executionId == null || executionId.isBlank()) {
            throw new IllegalArgumentException("Realtime initialization requires its original execution");
        }
        var prior = base.table();
        var accepted = base.reference();
        if (prior.version() != 1 || prior.rows() != 0 || accepted.version() != 1
                || accepted.exactRevisionScopeSha256().isEmpty()
                || !prior.key().equals(target.key()) || !prior.tableId().equals(target.tableId())
                || !prior.datasetUri().equals(target.datasetUri()) || prior.generation() != target.generation()
                || target.version() != 2 || target.rows() != 0
                || target.revision() != Math.addExact(prior.revision(), 1L)
                || !MessageDigest.isEqual(prior.schemaSha256(), target.schemaSha256())
                || MessageDigest.isEqual(prior.payload(), target.payload())) {
            throw new IllegalArgumentException("Realtime initialization must preserve the original empty table");
        }
    }
}
