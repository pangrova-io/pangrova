package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

/**
 * Schema-level metadata operations for a connector.
 *
 * <p>Extracted from {@link ConnectorMetadata} per Interface Segregation Principle. Every connector
 * states its own schema lifecycle explicitly: creation is mandatory because a caller must be able
 * to prove what happened to the declared properties, while removal and property mutation stay
 * default-unsupported for connectors whose format has no such capability. An unsupported default
 * is a permanent contract, never a silent success.</p>
 *
 * <p>Absence and conflict are typed: {@link SchemaNotFoundException},
 * {@link SchemaAlreadyExistsException} and {@link SchemaNotEmptyException}. A connector that
 * cannot prove one of those outcomes must fail instead of reporting the other.</p>
 */
@Experimental
public interface ConnectorSchemaMetadata {

    /**
     * Lists all schema names available in this connector.
     *
     * @param session the current session context
     * @return a list of schema names, never null
     */
    List<String> listSchemaNames(ConnectorSession session);

    /**
     * Proves that this exact spelling is a visible schema without listing the catalog.
     * Returns false when a named lookup is unsupported or cannot establish a match.
     */
    default boolean hasExactSchemaName(ConnectorSession session, String schemaName) {
        return false;
    }

    /**
     * Lists tables in the specified schema, or all schemas if not specified.
     *
     * @param session    the current session context
     * @param schemaName the schema to list tables from, or empty for all schemas
     * @return a list of schema-qualified table names, never null
     */
    List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName);

    /**
     * Creates a new schema/namespace/database with exactly the declared properties.
     *
     * <p>A connector that cannot persist properties must reject a non-empty declaration instead of
     * dropping it. An existing schema is reported through {@link SchemaAlreadyExistsException};
     * a connector that cannot create schemas throws {@link UnsupportedOperationException}.</p>
     *
     * @param session    the current session context
     * @param schemaName the name of the schema to create
     * @param properties the properties to persist with the schema, never null
     */
    void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties);

    /**
     * Removes one schema that owns no objects.
     *
     * @throws SchemaNotFoundException when the schema does not exist
     * @throws SchemaNotEmptyException when the schema still owns tables
     * @throws UnsupportedOperationException when the connector has no schema removal capability
     */
    default void dropSchema(ConnectorSession session, String schemaName) {
        throw new UnsupportedOperationException("dropSchema not supported");
    }

    /**
     * Reads the properties the connector itself published for one schema.
     *
     * <p>Every connector answers this call, because a caller cannot distinguish an absent schema
     * from an unpublished property set unless the connector proves which one it observed.</p>
     *
     * @return empty when this connector publishes no schema properties at all, and
     *         {@code Optional.of(Map.of())} when it publishes an empty property set
     * @throws SchemaNotFoundException when the schema does not exist
     */
    Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName);

    /**
     * Applies property updates and removals to one existing schema through the connector that owns it.
     *
     * @throws SchemaNotFoundException when the schema does not exist
     * @throws UnsupportedOperationException when the connector has no schema property capability
     */
    default SchemaPropertyMutation alterSchemaProperties(
            ConnectorSession session,
            String schemaName,
            Map<String, String> updates,
            List<String> removals) {
        throw new UnsupportedOperationException("alterSchemaProperties not supported");
    }
}
