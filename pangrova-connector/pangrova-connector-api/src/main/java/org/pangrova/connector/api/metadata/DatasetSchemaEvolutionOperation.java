package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

/**
 * Metadata-only schema evolution operations on a published Native dataset.
 * These operations never rewrite data files.
 */
@Experimental
public enum DatasetSchemaEvolutionOperation {
    DROP_COLUMN,
    RENAME_COLUMN,
    ADD_NULL_COLUMN
}
