package org.pangrova.server.coordinator.http.endpoint.catalog;

import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.security.api.identity.UserIdentity;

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
}
