package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.Objects;

/** Original private initial-input definition selected by the existing admitted Query owner. */
@Internal
public record OriginalInputDefinitionScope(String executionId, String tenant, QualifiedTableName table) {
    public OriginalInputDefinitionScope {
        if (executionId == null || executionId.isBlank() || tenant == null || tenant.isBlank()) {
            throw new IllegalArgumentException("Original definition requires its actual execution and tenant");
        }
        Objects.requireNonNull(table);
    }
}
