package org.pangrova.server.coordinator.http.endpoint.catalog;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogDeploymentLookup;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;

/** Authenticated internal endpoint for exact catalog revision deployment. */
@Path("/v1/internal/catalog-deployments")
@Produces(MediaType.APPLICATION_JSON)
public final class CatalogDeploymentResource {

    private final CatalogDeploymentLookup catalogDeployments;

    public CatalogDeploymentResource(CatalogDeploymentLookup catalogDeployments) {
        this.catalogDeployments = java.util.Objects.requireNonNull(catalogDeployments, "catalogDeployments");
    }

    /** Returns deployment information for a catalog. */
    @GET
    @Path("/{catalog}")
    public CatalogDeploymentResponse get(
            @PathParam("catalog") String catalog,
            @QueryParam("incarnation") String incarnation,
            @QueryParam("revision") long revision,
            @Context ContainerRequestContext context) {
        AuthenticationFilter.requireInternalServiceIdentity(context);
        if (catalog == null || catalog.isBlank()
                || incarnation == null || incarnation.isBlank() || revision <= 0) {
            throw new NotFoundException();
        }
        CatalogDescriptor descriptor = catalogDeployments.findCatalogDescriptorRevision(
                catalog, incarnation, revision).orElseThrow(NotFoundException::new);
        return new CatalogDeploymentResponse(
                descriptor.name(), descriptor.provider(), descriptor.incarnationId(),
                descriptor.revision(), descriptor.properties(), descriptor.allowedTenants(),
                descriptor.storageContract());
    }
}
