package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.security.MessageDigest;
import java.util.List;
import java.util.Objects;

/** Exact bounded stable-ID deletion selected by a protected query against one accepted version. */
@Experimental
public record SourceRowDeletionIntent(String executionId, SourceSnapshot base, SourceTableState target,
        List<Long> stableRowIds) {
    public static final int MAX_SELECTED_ROWS = 4096;

    public SourceRowDeletionIntent {
        Objects.requireNonNull(base);
        Objects.requireNonNull(target);
        stableRowIds = List.copyOf(stableRowIds).stream().sorted(Long::compareUnsigned).toList();
        if (executionId == null || executionId.isBlank() || executionId.length() > 1024
                || stableRowIds.isEmpty() || stableRowIds.size() > MAX_SELECTED_ROWS
                || stableRowIds.stream().distinct().count() != stableRowIds.size()) {
            throw new IllegalArgumentException("Row deletion requires its exact bounded selected stable IDs");
        }
        requireAcceptedBase(base);
        requireTarget(base.table(), target, stableRowIds.size());
    }

    private static void requireAcceptedBase(SourceSnapshot base) {
        var table = base.table();
        var reference = base.reference();
        if (table.version() <= 0 || table.version() != reference.version()
                || table.generation() != reference.generation()
                || !table.key().tenant().equals(reference.tenant()) || !table.tableId().equals(reference.tableId())
                || !table.datasetUri().equals(reference.datasetUri())
                || !MessageDigest.isEqual(table.schemaSha256(), reference.schemaSha256())
                || reference.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Row deletion requires its exact accepted physical source");
        }
    }

    private static void requireTarget(SourceTableState base, SourceTableState target, int selected) {
        if (!base.key().equals(target.key()) || !base.tableId().equals(target.tableId())
                || !base.datasetUri().equals(target.datasetUri()) || base.generation() != target.generation()
                || target.version() != Math.addExact(base.version(), 1)
                || target.revision() != Math.addExact(base.revision(), 1)
                || selected > base.rows() || target.rows() != base.rows() - selected
                || !MessageDigest.isEqual(base.schemaSha256(), target.schemaSha256())
                || MessageDigest.isEqual(base.payload(), target.payload())) {
            throw new IllegalArgumentException("Row deletion may change only original row visibility and version");
        }
    }
}
