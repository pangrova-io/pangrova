package org.pangrova.metadata.api.catalog;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.metastore.api.MetadataReadSchema;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Exact current catalog/namespace/table visibility and authorization authority
 * selected by the Coordinator deployment. In explicit Meta mode the only
 * implementation reads the authenticated SourceAuthority protocol; no local
 * catalog projection or JDBC policy is consulted as a fallback.
 */
@Experimental
public interface CatalogMetadataAuthority {
    MetadataReadSchema VISIBLE_NAMESPACES_SCHEMA = new MetadataReadSchema("catalog", "visible-namespaces", 1);
    MetadataReadSchema VISIBLE_TABLES_SCHEMA = new MetadataReadSchema("catalog", "visible-tables", 1);

    /** Reads one fresh authoritative view for the authenticated session identity. */
    CatalogAccess read(String tenantId, String principal);

    /** Public current catalog identity used to verify the local deployment projection. */
    record CatalogSnapshot(String name, String incarnationId, long revision, String descriptorSha256,
                           String provider, String catalogType, String catalogState,
                           String deploymentUse, Set<String> allowedTenants) {
        public CatalogSnapshot {
            allowedTenants = allowedTenants == null ? Set.of() : Set.copyOf(allowedTenants);
        }

        /** Exact local projection identity check against the current Meta descriptor summary. */
        public boolean matches(CatalogDescriptor descriptor) {
            return descriptor != null
                    && name.equals(descriptor.name())
                    && incarnationId.equals(descriptor.incarnationId())
                    && revision == descriptor.revision()
                    && provider.equals(descriptor.provider())
                    && catalogType.equals(descriptor.type().name())
                    && catalogState.equals(descriptor.state().name())
                    && deploymentUse.equals(descriptor.deploymentUse().name())
                    && allowedTenants.equals(descriptor.allowedTenants());
        }
    }

    /** Check all rows of one authorized result against one acknowledged deployment roster. */
    @FunctionalInterface
    interface CatalogProjection {
        void requireCurrent(String tenantId, List<CatalogSnapshot> authorized);
    }

    /** One immutable authoritative ACL view. Every decision uses this exact snapshot. */
    interface CatalogAccess {
        /** Recheck the original observation lifetime and readiness after materializing a listing. */
        void requireLive();

        /** Tenant-visible serving catalogs authorized for catalog SELECT access. */
        List<String> visibleCatalogNames();

        /** Tenant-visible serving catalog identity, independent of ACL grant filtering. */
        Optional<CatalogSnapshot> catalog(String name);

        boolean canAccessCatalog(String catalog);

        boolean canAccessSchema(String catalog, String schema);

        boolean canShowSchemas(String catalog);

        boolean canShowTables(String catalog, String schema);

        boolean canShowColumns(String catalog, String schema, String table);

        boolean canSelectTable(String catalog, String schema, String table);
    }
}
