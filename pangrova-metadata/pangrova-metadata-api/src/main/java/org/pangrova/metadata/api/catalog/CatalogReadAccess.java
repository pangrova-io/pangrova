package org.pangrova.metadata.api.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.table.api.ownership.TableReadAuthority;

/** Borrowed catalog handles and ownership checks for authenticated table resolution. */
@Internal
public interface CatalogReadAccess {
    /** Returns the current handle or throws when the catalog is absent or unavailable. */
    CatalogHandle getCatalog(String name);

    /** Returns metadata retained by the session's query lifetime, when it carries one. */
    ConnectorMetadata metadataForQuery(String catalog, ConnectorSession session);

    TableReadAuthority tableControl();

    default java.util.Optional<org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot> externalIcebergHint(
            QualifiedTableName key, ConnectorSession session,
            org.pangrova.connector.api.metadata.ConnectorReadDiscovery.SelectCheck check) {
        return java.util.Optional.empty();
    }

    /** Read the protected immutable Paimon declaration before any catalog lookup. */
    default java.util.Optional<ConnectorReadSelection> externalRegistrationDeclaration(
            QualifiedTableName key, ConnectorSession session, SelectCheck check) {
        return java.util.Optional.empty();
    }

    /** Resolve the original V161 declaration without ordinary serving metadata. */
    default ConnectorReadSelection bindExternalIcebergDeclaration(QualifiedTableName key, ConnectorSession session,
            SelectCheck check, ExternalIcebergReadSnapshot selected) {
        throw new UnsupportedOperationException("External Iceberg requires its qualified original planning route");
    }

    /** Exact metadata-only catalog proof is a separate read scope, never an ordinary serving fallback. */
    default TableReadAuthority retainedMetadataTableControl(QualifiedTableName table,
            SourceCatalogDeployment deployment, String tenant) {
        throw new IllegalStateException("Exact metadata-only table authority is unavailable: " + table);
    }
}
