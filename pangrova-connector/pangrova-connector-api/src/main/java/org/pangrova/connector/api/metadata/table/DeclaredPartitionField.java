package org.pangrova.connector.api.metadata.table;

import org.pangrova.common.api.annotation.Experimental;

/**
 * One partition field of the format-assigned default partition spec.
 *
 * <p>Every component is the format's own value; a caller must never substitute a default
 * identifier or transform for a spec the connector did not publish.</p>
 */
@Experimental
public record DeclaredPartitionField(int sourceId, int fieldId, String name, String transform) {
}
