package org.pangrova.persistence.generation.api.generatedvalue;

import org.pangrova.common.api.annotation.Internal;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Original authenticated actor and exact table for existing generated work maintenance. */
@Internal
public record GeneratedValueMaintenanceTarget(String tenantId, String principal,
        String catalogName, String schemaName, String tableName) {
    public GeneratedValueMaintenanceTarget {
        requireText(tenantId, "tenant");
        requireText(principal, "principal");
        requireText(catalogName, "catalog");
        requireText(schemaName, "schema");
        requireText(tableName, "table");
    }
}
