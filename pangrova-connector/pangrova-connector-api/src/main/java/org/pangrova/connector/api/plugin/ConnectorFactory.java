package org.pangrova.connector.api.plugin;

import org.pangrova.connector.api.enums.ConnectorRole;

import org.pangrova.common.api.annotation.Stable;
import org.pangrova.common.client.query.PublicQuerySettingSchema;

import java.util.Map;
import java.util.Set;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;

/**
 * Factory for creating {@link Connector} instances.
 *
 * <p>Each connector plugin registers a {@code ConnectorFactory} via
 * {@link java.util.ServiceLoader}. The engine discovers factories at startup
 * and uses them to create connector instances for configured catalogs.</p>
 */
@Stable(since = "1.0")
public interface ConnectorFactory {

    /**
     * Returns the unique name of this connector type.
     *
     * <p>This name is used in catalog configuration to select the connector
     * implementation (e.g., {@code "hive"}, {@code "iceberg"}, {@code "memory"}).</p>
     *
     * @return the connector name, never null
     */
    String getName();

    /** Contract version implemented by this factory; the runtime rejects unknown versions. */
    int apiVersion();

    /** Process roles in which this connector may be loaded. */
    Set<ConnectorRole> roles();

    /**
     * Immutable, role-independent storage routing declaration, available before catalog creation.
     * The revision changes when the connector's routing semantics change.
     */
    ConnectorStorageContract storageContract();

    /**
     * Immutable public nonsecret query setting rules supplied by this actual connector role.
     * No arbitrary key/value forwarding: explicitly return an empty declaration if no real setting is supported.
     * Bounds come from the selected qualified operator policy and this method grants no catalog access.
     */
    Map<String, PublicQuerySettingSchema.Rule> publicQuerySettings(
            PublicQuerySettingSchema.CatalogResourceBounds bounds);

    /** Validates catalog configuration before any connector resource is created. */
    void validateConfiguration(Map<String, String> config);

    /**
     * Creates a new connector instance for the given catalog.
     *
     * @param catalogName the name of the catalog being created
     * @param config      the catalog configuration properties
     * @param context     the connector initialization context
     * @return a new connector instance, never null
     */
    Connector create(String catalogName, Map<String, String> config, ConnectorContext context);
}
