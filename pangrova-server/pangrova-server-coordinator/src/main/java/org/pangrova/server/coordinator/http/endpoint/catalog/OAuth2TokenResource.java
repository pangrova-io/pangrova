package org.pangrova.server.coordinator.http.endpoint.catalog;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

/**
 * The REST catalog token endpoint.
 *
 * <p>Pangrova does not mint catalog access tokens: the Coordinator verifies tokens issued by the
 * configured identity provider and holds no signing authority of its own, so no grant type can
 * produce a token this API would accept. The route therefore rejects every request explicitly
 * instead of returning a token that no request could use. Callers present a bearer token issued
 * by their identity provider.</p>
 */
@Path("/v1/oauth/tokens")
@Produces(MediaType.APPLICATION_JSON)
public final class OAuth2TokenResource {

    private static final int HTTP_STATUS_NOT_IMPLEMENTED = 501;

    /**
     * Rejects every token request, because no grant type can yield a token this API would accept.
     *
     * @return an OAuth2 error response with status 501
     */
    @POST
    @Consumes(MediaType.APPLICATION_FORM_URLENCODED)
    public Response token() {
        return Response.status(HTTP_STATUS_NOT_IMPLEMENTED)
                .entity(new OAuth2ErrorResponse("unsupported_grant_type",
                        "Pangrova does not mint catalog access tokens; present a bearer token "
                                + "issued by the configured identity provider"))
                .build();
    }

    record OAuth2ErrorResponse(String error, String error_description) {}
}
