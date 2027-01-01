package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetadataReadSchema;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.VisibleNamespacesResult;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.VisibleTablesResult;

import java.time.Instant;

/** Registered complete name lists for the already selected catalog reader. */
@Internal
public abstract sealed class MetadataCatalogListRequest<R>
        extends MetadataBoundedListRequest<R, RuntimeException> {
    private static final MetadataReadSchema VISIBLE_NAMESPACES =
            new MetadataReadSchema("catalog", "visible-namespaces", 1);
    private static final MetadataReadSchema VISIBLE_TABLES =
            new MetadataReadSchema("catalog", "visible-tables", 1);

    private final String tenant;
    private final String principal;
    private final String catalog;
    private final String incarnation;
    private final long catalogRevision;
    private final long authorizationRevision;

    private MetadataCatalogListRequest(MetadataReadSchema schema, String tenant, String principal,
            String catalog, String incarnation, long catalogRevision, long authorizationRevision) {
        super(schema);
        this.tenant = tenant;
        this.principal = principal;
        this.catalog = catalog;
        this.incarnation = incarnation;
        this.catalogRevision = catalogRevision;
        this.authorizationRevision = authorizationRevision;
    }

    /** Complete bounded list of visible namespace names in the selected catalog. */
    public static NamespaceNames visibleNamespaces(MetadataReadSchema schema, String tenant, String principal,
            String catalog, String incarnation, long catalogRevision, long authorizationRevision) {
        if (!VISIBLE_NAMESPACES.equals(schema)) {
            throw new IllegalArgumentException("Unsupported visible namespace read schema");
        }
        return new NamespaceNames(schema, tenant, principal, catalog, incarnation, catalogRevision,
                authorizationRevision);
    }

    /** Complete bounded list of visible table names in the selected namespace. */
    public static TableNames visibleTables(MetadataReadSchema schema, String tenant, String principal,
            String catalog, String namespace, String incarnation, long catalogRevision, long authorizationRevision) {
        if (!VISIBLE_TABLES.equals(schema)) {
            throw new IllegalArgumentException("Unsupported visible table read schema");
        }
        return new TableNames(schema, tenant, principal, catalog, namespace, incarnation, catalogRevision,
                authorizationRevision);
    }

    public static final class NamespaceNames extends MetadataCatalogListRequest<VisibleNamespacesResult> {
        private NamespaceNames(MetadataReadSchema schema, String tenant, String principal,
                String catalog, String incarnation, long catalogRevision, long authorizationRevision) {
            super(schema, tenant, principal, catalog, incarnation, catalogRevision, authorizationRevision);
        }

        VisibleNamespacesResult readOn(ManagedIcebergCatalogAuthorityClient selected,
                Instant deadline, MetaCallDeadline workflow) {
            return selected.visibleNamespaces(super.tenant, super.principal, super.catalog, super.incarnation,
                    super.catalogRevision, super.authorizationRevision, deadline, workflow);
        }
    }

    public static final class TableNames extends MetadataCatalogListRequest<VisibleTablesResult> {
        private final String namespace;

        private TableNames(MetadataReadSchema schema, String tenant, String principal,
                String catalog, String namespace, String incarnation, long catalogRevision,
                long authorizationRevision) {
            super(schema, tenant, principal, catalog, incarnation, catalogRevision, authorizationRevision);
            this.namespace = namespace;
        }

        VisibleTablesResult readOn(ManagedIcebergCatalogAuthorityClient selected,
                Instant deadline, MetaCallDeadline workflow) {
            return selected.visibleTables(super.tenant, super.principal, super.catalog, namespace, super.incarnation,
                    super.catalogRevision, super.authorizationRevision, deadline, workflow);
        }
    }
}
