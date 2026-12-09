package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestErrors;

import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.common.client.error.ErrorDetail;

/**
 * Renders a request failure that a filter detects before any resource method runs.
 *
 * <p>A filter aborts the request instead of throwing, so the exception mapper never sees it.
 * The body shape therefore has to be chosen here: the REST catalog routes require the Iceberg
 * {@code {"error":{...}}} contract, every other route keeps the flat coordinator {@link ErrorDetail}.
 * Without this single decision point an unauthenticated or rate-limited catalog request would
 * receive a body an official Iceberg client cannot classify.</p>
 */
final class RequestFailureResponses {

    private RequestFailureResponses() {
    }

    /**
     * Builds the abort response for a rejected request.
     *
     * @param context   the rejected request
     * @param status    the HTTP status to return
     * @param errorCode the flat coordinator error code used for non-catalog routes
     * @param errorType the flat coordinator error type used for non-catalog routes
     * @param message   the client-visible message
     * @return the response the filter aborts with
     */
    static Response of(ContainerRequestContext context, int status,
                       String errorCode, String errorType, String message) {
        if (CatalogRestErrors.isCatalogPath(context.getUriInfo().getPath())) {
            return CatalogRestErrors.error(status, message);
        }
        return Response.status(status)
                .type(MediaType.APPLICATION_JSON_TYPE)
                .entity(new ErrorDetail(errorCode, errorType, message))
                .build();
    }
}
