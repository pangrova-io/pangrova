package org.pangrova.server.coordinator.http.endpoint.catalog;

import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.List;
import java.util.Optional;

/**
 * One authoritative metadata-read decision for the REST catalog boundary.
 *
 * <p>The decision validates the current authenticated tenant and principal, the exact
 * catalog deployment and, when supplied, the stable table identity against fresh Meta
 * authority. A table target always requires base-table SELECT; a resolved identity also
 * requires the table's current unfiltered-metadata policy (no row filter and no
 * applicable column mask).</p>
 *
 * <p>{@code identity} is {@code null} for catalog/schema metadata and for the pre-resolve
 * table visibility check; a non-null identity authorizes the resolved table metadata.</p>
 */
public interface CatalogMetadataReadAuthority {

    void requireMetadataRead(UserIdentity user, String tenant, CatalogDescriptor catalog,
            String schema, String table, TableIdentity identity);

    /** Visible names for a Meta deployment whose namespaces have no connector properties. */
    Optional<List<String>> visibleSchemas(UserIdentity user, String tenant, CatalogDescriptor catalog);

    /** A schema-scoped reader for formats whose data connector requires a live SQL owner. */
    Optional<Declarations> declarations(UserIdentity user, String tenant, CatalogDescriptor catalog, String schema);

    /** Both operations enforce current, unfiltered metadata visibility without issuing a data read. */
    interface Declarations {
        List<String> visibleTables();
        Declaration describe(String table);
    }

    record Declaration(ConnectorTableMetadata metadata, TableIdentity identity, int schemaId) {
        public Declaration {
            if (schemaId < 0 || !identity.hasFormatUuid() || identity.location().isBlank()
                    || identity.schemaFingerprint().isBlank()
                    || metadata.identity().isPresent() && !identity.equals(metadata.identity().get())) {
                throw new AccessDeniedException("Unconfirmed catalog declaration identity");
            }
        }
    }
}
