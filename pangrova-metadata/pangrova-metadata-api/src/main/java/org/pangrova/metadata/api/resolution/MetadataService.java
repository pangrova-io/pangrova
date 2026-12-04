package org.pangrova.metadata.api.resolution;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.metadata.api.session.MetadataSessionContext;

import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.object.TableMetadata;
import org.pangrova.metadata.api.schema.SchemaChange;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Top-level metadata operations: catalog lifecycle, schema browsing, table resolution, and DDL.
 */
@Experimental
public interface MetadataService {

    void createCatalog(MetadataSessionContext session, CatalogDescriptor descriptor);

    void dropCatalog(MetadataSessionContext session, String catalogName, boolean cascade);

    List<String> listCatalogs(MetadataSessionContext session);

    /**
     * Lists serving catalogs from the durable deployment authority, so a coordinator reports a
     * catalog another coordinator registered even before it has loaded that deployment locally.
     * Query planning keeps the coordinator-local view of {@link #listCatalogs(MetadataSessionContext)}.
     */
    List<String> listDurableCatalogs(MetadataSessionContext session);

    /** Reads current deployment authority. Empty means the catalog is absent. */
    Optional<CatalogDescriptor> getCatalogDescriptor(String catalogName);

    /**
     * Reads exactly one historical deployment. Empty means that revision does not exist.
     * Propagate lookup failures and reject unavailable history explicitly.
     */
    Optional<CatalogDescriptor> findCatalogDescriptorRevision(
            String catalogName, String incarnationId, long revision);

    List<String> listSchemas(MetadataSessionContext session, String catalogName);

    /**
     * Lists the tables of exactly one schema. A catalog-wide or schema-less listing is
     * intentionally unavailable so callers cannot substitute a single-table resolution
     * or an unbounded scan for an authoritative schema inventory.
     */
    List<org.pangrova.connector.api.metadata.table.SchemaTableName> listTables(
            MetadataSessionContext session, String catalogName, String schemaName);

    /**
     * Creates one schema through the catalog's connector with exactly the declared properties.
     * A connector that cannot persist properties rejects a non-empty declaration.
     */
    void createSchema(MetadataSessionContext session, String catalogName, String schemaName,
            Map<String, String> properties);

    /**
     * Removes one schema that owns no objects. A typed schema absence is reported before any
     * connector mutation starts; an uncertain mutation outcome remains a failure.
     */
    void dropSchema(MetadataSessionContext session, String catalogName, String schemaName);

    /**
     * Reads the properties the connector published for one existing schema. Empty means the
     * connector publishes no schema properties at all; an absent schema is a typed failure.
     */
    Optional<Map<String, String>> schemaProperties(
            MetadataSessionContext session, String catalogName, String schemaName);

    /**
     * Mutates properties of one existing schema through the connector that owns it. Removals are
     * applied by the same owner as updates; the result reports which requested removals existed.
     */
    org.pangrova.connector.api.metadata.SchemaPropertyMutation alterSchemaProperties(
            MetadataSessionContext session, String catalogName, String schemaName,
            Map<String, String> updates, List<String> removals);

    /**
     * Mutates connector properties of the caller's tenant-visible catalog deployment.
     * Removals are applied by the same owner as updates; the result reports which
     * requested removals actually existed.
     */
    CatalogPropertyMutation alterCatalogProperties(MetadataSessionContext session, String catalogName,
            Map<String, String> updates, List<String> removals);

    ResolvedTable resolveTable(MetadataSessionContext session, QualifiedTableRef tableRef);

    /**
     * Creates a new table and emits a {@code TableCreatedEvent} to downstream consumers.
     *
     * @param session  metadata session context
     * @param tableRef qualified table reference (catalog.schema.table)
     * @param metadata table metadata including columns, partitioning, and properties
     */
    void createTable(MetadataSessionContext session, QualifiedTableRef tableRef, TableMetadata metadata);

    /**
     * Drops an existing table and emits a {@code TableDroppedEvent} to downstream consumers.
     *
     * @param session  metadata session context
     * @param tableRef qualified table reference (catalog.schema.table)
     */
    /**
     * Drops a table. A typed table or catalog absence is reported only before
     * connector mutation starts; an uncertain mutation outcome remains a failure.
     */
    void dropTable(MetadataSessionContext session, QualifiedTableRef tableRef);

    void alterTable(MetadataSessionContext session, QualifiedTableRef tableRef, List<SchemaChange> changes);

    /**
     * Begins a query-level metadata transaction across all catalogs.
     * Delegates to each registered connector's {@code beginQuery}.
     *
     * @param session the real authenticated session carrying its issued query lifetime
     */
    void beginQuery(MetadataSessionContext session);

    /**
     * Cleans up query-level metadata resources across all catalogs.
     * Delegates to each registered connector's {@code cleanupQuery}.
     *
     * @param authority the same closed query lifetime retained during begin
     */
    void cleanupQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority);

    // ── Column governance tags (delegated to ColumnTagService) ──

    /**
     * Assigns a governance tag to a column. Emits a {@code TagChangedEvent}
     * so listeners (e.g. TagBasedSecurityPolicy) can activate auto-masking
     * or audit policies.
     * The default service resolves the actual canonical column and declared PII
     * type with this caller's connector session and validates current physical ownership.
     *
     * <p>Default implementation throws {@link UnsupportedOperationException}
     * — implementations that do not wire a ColumnTagService can keep it.</p>
     *
     * @param session    metadata session context
     * @param tableRef   qualified table reference
     * @param columnName column name receiving the tag
     * @param tagKey     tag key being assigned
     * @param value      tag value
     */
    default void setTag(MetadataSessionContext session, QualifiedTableRef tableRef,
                        String columnName, String tagKey, String value) {
        throw new UnsupportedOperationException(
                "setTag not supported by this MetadataService implementation");
    }

    /**
     * Removes a previously assigned governance tag from a column. Emits a
     * {@code TagChangedEvent} on success.
     * The default service resolves the canonical column and current physical ownership
     * using the caller's connector session before removing the captured owner's binding.
     *
     * @param session    metadata session context
     * @param tableRef   qualified table reference
     * @param columnName column name losing the tag
     * @param tagKey     tag key being removed
     */
    default void unsetTag(MetadataSessionContext session, QualifiedTableRef tableRef,
                          String columnName, String tagKey) {
        throw new UnsupportedOperationException(
                "unsetTag not supported by this MetadataService implementation");
    }

    /**
     * Lists all governance tags currently assigned to a column.
     *
     * @param session    metadata session context
     * @param tableRef   qualified table reference
     * @param columnName column name to inspect
     * @return map of tagKey → value (may be empty); never null
     */
    default Map<String, String> listTags(MetadataSessionContext session,
                                         QualifiedTableRef tableRef, String columnName) {
        return Map.of();
    }

    /**
     * Removes every governance tag previously assigned to a table. Called when
     * the control record retires, so name-keyed policy cannot outlive it.
     *
     * @return the number of tag entries removed
     */
    default int clearTableTags(MetadataSessionContext session, java.util.UUID tableId) {
        return 0;
    }

    /**
     * Moves every governance tag from one table name to another so name-keyed
     * policy follows an {@code ALTER TABLE ... RENAME}. Derived policy (for
     * example tag-based masks) is re-emitted at the new name and withdrawn from
     * the old one.
     *
     * @return the number of tag entries moved
     */
    default int renameTableTags(MetadataSessionContext session, QualifiedTableRef from,
                                QualifiedTableRef to) {
        return 0;
    }

}
