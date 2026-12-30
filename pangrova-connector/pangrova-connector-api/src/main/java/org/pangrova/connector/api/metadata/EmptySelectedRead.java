package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;

/** Exact no-snapshot source selected under one live original query; never a scan grant. */
@Internal
public interface EmptySelectedRead {
    String tenant();
    String principal();
    long authorizationRevision();
    SourceCatalogDeployment deployment();
    QualifiedTableName name();
    TableIdentity identity();
    void requireBinding(ConnectorReadSelection binding);
}
