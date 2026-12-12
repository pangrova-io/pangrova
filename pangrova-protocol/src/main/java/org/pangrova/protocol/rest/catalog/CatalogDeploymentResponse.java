package org.pangrova.protocol.rest.catalog;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonInclude;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;

import java.util.Map;
import java.util.Set;

/** Exact unresolved catalog revision fetched by an authenticated Worker. */
public record CatalogDeploymentResponse(
        @JsonProperty("catalog_name") String catalogName,
        @JsonProperty("connector_provider") String connectorProvider,
        @JsonProperty("catalog_incarnation_id") String catalogIncarnationId,
        @JsonProperty("catalog_revision") long catalogRevision,
        @JsonProperty("properties") Map<String, String> properties,
        @JsonProperty("allowed_tenants") Set<String> allowedTenants,
        @JsonProperty("storage_contract") @JsonInclude(JsonInclude.Include.NON_NULL)
        ConnectorStorageContract storageContract) {

    /** Exact v1 deployment with no independent storage seal. */
    public CatalogDeploymentResponse(String catalogName, String connectorProvider, String catalogIncarnationId,
            long catalogRevision, Map<String, String> properties, Set<String> allowedTenants) {
        this(catalogName, connectorProvider, catalogIncarnationId, catalogRevision, properties, allowedTenants, null);
    }

    public CatalogDeploymentResponse {
        if (storageContract != null && !storageContract.provider().equals(connectorProvider)) {
            throw new IllegalArgumentException("Storage contract does not belong to the deployment provider");
        }
        properties = properties == null ? Map.of() : Map.copyOf(properties);
        allowedTenants = allowedTenants == null ? Set.of() : Set.copyOf(allowedTenants);
    }
}
