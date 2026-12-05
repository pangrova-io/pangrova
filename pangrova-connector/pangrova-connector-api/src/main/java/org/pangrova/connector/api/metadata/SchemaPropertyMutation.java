package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.List;

/**
 * Result of one schema property mutation applied by the connector that owns the schema.
 *
 * <p>{@code updated} and {@code removed} report the keys the connector actually changed;
 * {@code missing} reports requested removals that did not exist. A caller must never infer
 * success from the request alone.</p>
 */
@Experimental
public record SchemaPropertyMutation(List<String> updated, List<String> removed, List<String> missing) {

    public SchemaPropertyMutation {
        updated = List.copyOf(updated);
        removed = List.copyOf(removed);
        missing = List.copyOf(missing);
    }
}
