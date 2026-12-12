package org.pangrova.server.coordinator.http.endpoint.catalog.response;

import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.metadata.api.exception.CatalogNotFoundException;
import org.pangrova.metadata.api.exception.TableNotFoundException;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.ErrorBody;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.ErrorResponse;

/**
 * Single owner of the REST catalog error contract.
 *
 * <p>An official Iceberg REST client classifies a failure from the HTTP status and from the
 * {@code type} field of the {@code {"error":{"message","type","code"}}} body. A body without that
 * shape degrades every type-sensitive branch and turns the whole payload into the error message,
 * so every failure on a catalog route is rendered here rather than by the general coordinator
 * mapper.</p>
 *
 * <p>The {@code type} value is the Iceberg exception name the client is expected to reconstruct;
 * it is never an internal Pangrova class name.</p>
 */
public final class CatalogRestErrors {

    private static final String CONFIG_PATH = "v1/config";
    private static final String NAMESPACE_PATH = "v1/namespaces";

    private static final int HTTP_STATUS_BAD_REQUEST = 400;
    private static final int HTTP_STATUS_UNAUTHORIZED = 401;
    private static final int HTTP_STATUS_FORBIDDEN = 403;
    private static final int HTTP_STATUS_NOT_FOUND = 404;
    private static final int HTTP_STATUS_CONFLICT = 409;
    private static final int HTTP_STATUS_NOT_IMPLEMENTED = 501;
    private static final int HTTP_STATUS_SERVICE_UNAVAILABLE = 503;
    private static final int HTTP_STATUS_INTERNAL_ERROR = 500;

    private CatalogRestErrors() {
    }

    /** A catalog failure already resolved to the status and Iceberg type the client expects. */
    public record Failure(int status, String type, String message) {
    }

    /** True when the request path belongs to the REST catalog surface rather than another v1 API. */
    public static boolean isCatalogPath(String path) {
        if (path == null) {
            return false;
        }
        String normalized = path.startsWith("/") ? path.substring(1) : path;
        return normalized.equals(CONFIG_PATH) || normalized.equals(NAMESPACE_PATH)
                || normalized.startsWith(NAMESPACE_PATH + "/");
    }

    /** Resolves the status and Iceberg type for a failure raised while serving a catalog route. */
    public static Failure failure(Exception exception, String message) {
        if (exception instanceof WebApplicationException webApplication) {
            int status = webApplication.getResponse().getStatus();
            return new Failure(status, typeForStatus(status), message);
        }
        if (exception instanceof AuthenticationRequiredException) {
            return new Failure(HTTP_STATUS_UNAUTHORIZED, "NotAuthorizedException", message);
        }
        if (exception instanceof AccessDeniedException) {
            return new Failure(HTTP_STATUS_FORBIDDEN, "ForbiddenException", message);
        }
        if (exception instanceof SchemaNotFoundException || exception instanceof CatalogNotFoundException) {
            return new Failure(HTTP_STATUS_NOT_FOUND, "NoSuchNamespaceException", message);
        }
        if (exception instanceof TableNotFoundException) {
            return new Failure(HTTP_STATUS_NOT_FOUND, "NoSuchTableException", message);
        }
        if (exception instanceof SchemaAlreadyExistsException) {
            return new Failure(HTTP_STATUS_CONFLICT, "AlreadyExistsException", message);
        }
        if (exception instanceof SchemaNotEmptyException) {
            return new Failure(HTTP_STATUS_CONFLICT, "NamespaceNotEmptyException", message);
        }
        if (exception instanceof UnsupportedOperationException) {
            return new Failure(HTTP_STATUS_NOT_IMPLEMENTED, "UnsupportedOperationException", message);
        }
        if (exception instanceof IllegalArgumentException) {
            return new Failure(HTTP_STATUS_BAD_REQUEST, "IllegalArgumentException", message);
        }
        if (exception instanceof PangrovaException domain) {
            return failureForCode(domain.getErrorCode(), message);
        }
        if (exception.getClass().getSimpleName().contains("NotFoundException")) {
            return new Failure(HTTP_STATUS_NOT_FOUND, "NotFoundException", message);
        }
        return new Failure(HTTP_STATUS_INTERNAL_ERROR, "ServiceFailureException", message);
    }

    /** Builds the specification error body for an already resolved failure. */
    public static ErrorResponse body(Failure failure) {
        return new ErrorResponse(new ErrorBody(failure.message(), failure.type(), failure.status()));
    }

    /** Builds a complete error response for a catalog route that detects the failure itself. */
    public static Response error(int status, String type, String message) {
        return Response.status(status).entity(body(new Failure(status, type, message))).build();
    }

    /** Builds a complete error response for a catalog route that only knows the rejected status. */
    public static Response error(int status, String message) {
        return error(status, typeForStatus(status), message);
    }

    private static Failure failureForCode(PangrovaErrorCode code, String message) {
        return new Failure(statusForCode(code), typeForCode(code), message);
    }

    private static int statusForCode(PangrovaErrorCode code) {
        return switch (code) {
            case CONNECTOR_SCHEMA_NOT_FOUND, METADATA_CATALOG_NOT_FOUND -> HTTP_STATUS_NOT_FOUND;
            case METADATA_TABLE_NOT_FOUND -> HTTP_STATUS_NOT_FOUND;
            case METADATA_FILE_SPACE_NOT_FOUND, FILE_OBJECT_NOT_FOUND -> HTTP_STATUS_NOT_FOUND;
            case METADATA_CATALOG_ACCESS_DENIED -> HTTP_STATUS_FORBIDDEN;
            case CONNECTOR_SCHEMA_ALREADY_EXISTS, CONNECTOR_SCHEMA_NOT_EMPTY -> HTTP_STATUS_CONFLICT;
            case FILE_PATH_INVALID, PARSER_SYNTAX_ERROR, PARSER_UNSUPPORTED_FEATURE -> HTTP_STATUS_BAD_REQUEST;
            case FILE_STORAGE_UNAVAILABLE, FILE_STORAGE_NOT_CONFIGURED -> HTTP_STATUS_SERVICE_UNAVAILABLE;
            default -> HTTP_STATUS_INTERNAL_ERROR;
        };
    }

    private static String typeForCode(PangrovaErrorCode code) {
        return switch (code) {
            case CONNECTOR_SCHEMA_NOT_FOUND, METADATA_CATALOG_NOT_FOUND -> "NoSuchNamespaceException";
            case METADATA_TABLE_NOT_FOUND -> "NoSuchTableException";
            case METADATA_FILE_SPACE_NOT_FOUND, FILE_OBJECT_NOT_FOUND -> "NotFoundException";
            case METADATA_CATALOG_ACCESS_DENIED -> "ForbiddenException";
            case CONNECTOR_SCHEMA_ALREADY_EXISTS -> "AlreadyExistsException";
            case CONNECTOR_SCHEMA_NOT_EMPTY -> "NamespaceNotEmptyException";
            case FILE_PATH_INVALID, PARSER_SYNTAX_ERROR, PARSER_UNSUPPORTED_FEATURE -> "ValidationException";
            case FILE_STORAGE_UNAVAILABLE, FILE_STORAGE_NOT_CONFIGURED -> "ServiceUnavailableException";
            default -> "ServiceFailureException";
        };
    }

    private static String typeForStatus(int status) {
        return switch (status) {
            case HTTP_STATUS_BAD_REQUEST -> "BadRequestException";
            case HTTP_STATUS_UNAUTHORIZED -> "NotAuthorizedException";
            case HTTP_STATUS_FORBIDDEN -> "ForbiddenException";
            case HTTP_STATUS_NOT_FOUND -> "NotFoundException";
            case HTTP_STATUS_CONFLICT -> "AlreadyExistsException";
            case HTTP_STATUS_NOT_IMPLEMENTED -> "UnsupportedOperationException";
            case HTTP_STATUS_SERVICE_UNAVAILABLE -> "ServiceUnavailableException";
            default -> status >= HTTP_STATUS_INTERNAL_ERROR ? "ServiceFailureException" : "RESTException";
        };
    }
}
