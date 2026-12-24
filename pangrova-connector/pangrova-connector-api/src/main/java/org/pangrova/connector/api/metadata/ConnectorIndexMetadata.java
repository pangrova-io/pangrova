package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Optional;

/**
 * Index-specific metadata operations for a connector.
 *
 * <p>Extracted from {@link ConnectorMetadata} per Interface Segregation Principle.
 * Connectors that do not support indexing need not implement these methods
 * beyond the default empty stubs.</p>
 */
@Experimental
public interface ConnectorIndexMetadata {

    /** The only index capability admitted by a current authenticated connector session. */
    default Optional<ConnectorIndexCapabilities> getScopedIndexSupport(ConnectorSession session) {
        return Optional.empty();
    }

}
