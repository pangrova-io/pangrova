package org.pangrova.server.coordinator.http.endpoint.catalog;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HEAD;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.server.coordinator.http.endpoint.AuthenticationFilter;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.ErrorBody;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.ErrorResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.ConfigResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.ListNamespacesResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.ListTablesResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.ListViewsResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.TableIdentifier;

import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * REST Catalog API resource implementing the open table format REST catalog specification.
 *
 * <p>Endpoint paths follow the REST catalog specification v1:</p>
 * <ul>
 *   <li>{@code /v1/namespaces} — namespace CRUD</li>
 *   <li>{@code /v1/namespaces/{ns}/tables} — table CRUD within a namespace</li>
 *   <li>{@code /v1/namespaces/{ns}/views} — view listing within a namespace</li>
 * </ul>
 *
 * <p>Every namespace and table operation runs under the authenticated request identity and the
 * tenant resolved from it. A multi-level namespace is encoded with the specification's unit
 * separator inside a single path segment.</p>
 */
@Path("/v1")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public final class CatalogRestResource {

    /** Whitelist pattern for namespace and table identifiers: alphanumeric, underscore, dot, dash. */
    private static final Pattern SAFE_IDENTIFIER = Pattern.compile("[a-zA-Z0-9_.\\-]{1,256}");

    private static final int HTTP_STATUS_BAD_REQUEST = 400;
    private static final int HTTP_STATUS_NOT_FOUND = 404;

    /**
     * Every route this resource really serves, in the REST catalog endpoint notation.
     *
     * <p>An official client replaces its own defaults with this list as soon as it is non-empty, so a
     * route that is not implemented must stay absent: committing a table is not served and is therefore
     * not advertised. The literal {@code {prefix}} segment is part of the notation and is compared
     * against the client's own endpoint constants, never against a request path.</p>
     */
    private static final List<String> ADVERTISED_ENDPOINTS = List.of(
            "GET /v1/{prefix}/namespaces",
            "POST /v1/{prefix}/namespaces",
            "GET /v1/{prefix}/namespaces/{namespace}",
            "HEAD /v1/{prefix}/namespaces/{namespace}",
            "DELETE /v1/{prefix}/namespaces/{namespace}",
            "POST /v1/{prefix}/namespaces/{namespace}/properties",
            "GET /v1/{prefix}/namespaces/{namespace}/tables",
            "POST /v1/{prefix}/namespaces/{namespace}/tables",
            "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
            "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
            "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
            "GET /v1/{prefix}/namespaces/{namespace}/views");

    private final CatalogRestOperations operations;
    private final TenantResolver tenants;

    public CatalogRestResource(CatalogRestOperations operations, TenantResolver tenants) {
        this.operations = checkNotNull(operations, "operations must not be null");
        this.tenants = checkNotNull(tenants, "tenants must not be null");
    }

    /**
     * Validates that a path parameter matches the safe identifier pattern.
     * Rejects overly long or specially crafted identifiers to prevent
     * injection or resource exhaustion attacks.
     *
     * @param identifier the path parameter value
     * @param paramName  human-readable name for error messages
     * @return the validated identifier
     */
    static String validateIdentifier(String identifier, String paramName) {
        if (identifier == null || identifier.isBlank()) {
            throw new IllegalArgumentException(paramName + " must not be null or blank");
        }
        if (!SAFE_IDENTIFIER.matcher(identifier).matches()) {
            throw new IllegalArgumentException(
                    paramName + " contains invalid characters or exceeds length limit: " + identifier);
        }
        return identifier;
    }

    /** Validates every level of a possibly multi-level namespace path segment. */
    private static String validateNamespace(String namespace) {
        CatalogRestOperations.namespaceLevels(namespace);
        return namespace;
    }

    /**
     * Resolves the authenticated caller and its active tenant. A request without an authenticated
     * identity never falls back to a service actor.
     */
    private CatalogRestOperations.Actor actor(ContainerRequestContext context) {
        Object property = context == null ? null
                : context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY);
        if (!(property instanceof UserIdentity user) || user.principal() == null || user.principal().isBlank()) {
            throw new AuthenticationRequiredException("REST catalog requires an authenticated principal");
        }
        var tenant = tenants.resolve(user).filter(ResolvedTenantContext::isActive)
                .orElseThrow(() -> new AuthorizationDeniedException("Active tenant membership is required"));
        return new CatalogRestOperations.Actor(user, tenant.tenantId());
    }

    // ─── Configuration ───────────────────────────────────────────────────────────

    @GET
    @Path("/config")
    public Response getConfig() {
        ConfigResponse config = new ConfigResponse(Map.of(), Map.of(), ADVERTISED_ENDPOINTS);
        return Response.ok(config).build();
    }

    // ─── Namespace Operations ────────────────────────────────────────────────────

    @GET
    @Path("/namespaces")
    public Response listNamespaces(@QueryParam("parent") String parent,
            @Context ContainerRequestContext context) {
        List<List<String>> namespaces = operations.listNamespaces(actor(context), parent);
        return Response.ok(new ListNamespacesResponse(namespaces)).build();
    }

    /** Creates a new namespace with optional properties. */
    @POST
    @Path("/namespaces")
    public Response createNamespace(CreateNamespaceRequest request, @Context ContainerRequestContext context) {
        if (request == null || request.namespace() == null || request.namespace().isEmpty()) {
            return errorResponse(HTTP_STATUS_BAD_REQUEST, "BadRequestException",
                    "Namespace identifier is required");
        }
        var result = operations.createNamespace(actor(context), request.namespace(), request.properties());
        return Response.ok(result).build();
    }

    /** Loads a single namespace's metadata. */
    @GET
    @Path("/namespaces/{namespace}")
    public Response getNamespace(@PathParam("namespace") String namespace,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        var result = operations.getNamespace(actor(context), namespace);
        if (result == null) {
            return errorResponse(HTTP_STATUS_NOT_FOUND, "NoSuchNamespaceException",
                    "Namespace does not exist: " + namespace);
        }
        return Response.ok(result).build();
    }

    /** Checks whether a namespace exists. */
    @HEAD
    @Path("/namespaces/{namespace}")
    public Response namespaceExists(@PathParam("namespace") String namespace,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        boolean exists = operations.namespaceExists(actor(context), namespace);
        if (!exists) {
            return Response.status(HTTP_STATUS_NOT_FOUND).build();
        }
        return Response.noContent().build();
    }

    /** Drops an existing namespace. */
    @DELETE
    @Path("/namespaces/{namespace}")
    public Response dropNamespace(@PathParam("namespace") String namespace,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        boolean dropped = operations.dropNamespace(actor(context), namespace);
        if (!dropped) {
            return errorResponse(HTTP_STATUS_NOT_FOUND, "NoSuchNamespaceException",
                    "Namespace does not exist: " + namespace);
        }
        return Response.noContent().build();
    }

    /** Updates (adds/removes) properties on an existing namespace. */
    @POST
    @Path("/namespaces/{namespace}/properties")
    public Response updateNamespaceProperties(
            @PathParam("namespace") String namespace,
            UpdateNamespacePropertiesRequest request,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        var result = operations.updateNamespaceProperties(actor(context), namespace,
                request == null ? List.of() : request.removals(),
                request == null ? Map.of() : request.updates());
        if (result == null) {
            return errorResponse(HTTP_STATUS_NOT_FOUND, "NoSuchNamespaceException",
                    "Namespace does not exist: " + namespace);
        }
        return Response.ok(result).build();
    }

    // ─── Table Operations ────────────────────────────────────────────────────────

    /** Lists all tables within a namespace. */
    @GET
    @Path("/namespaces/{namespace}/tables")
    public Response listTables(@PathParam("namespace") String namespace,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        List<TableIdentifier> tables = operations.listTables(actor(context), namespace);
        if (tables == null) {
            return errorResponse(HTTP_STATUS_NOT_FOUND, "NoSuchNamespaceException",
                    "Namespace does not exist: " + namespace);
        }
        return Response.ok(new ListTablesResponse(tables)).build();
    }

    /** Creates a new table within a namespace. */
    @POST
    @Path("/namespaces/{namespace}/tables")
    public Response createTable(
            @PathParam("namespace") String namespace,
            CreateTableRequest request,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        if (request == null || request.name() == null || request.name().isBlank()) {
            return errorResponse(HTTP_STATUS_BAD_REQUEST, "BadRequestException",
                    "Table name is required");
        }
        validateIdentifier(request.name(), "table");
        var result = operations.createTable(actor(context), namespace, request);
        if (result == null) {
            return errorResponse(HTTP_STATUS_NOT_FOUND, "NoSuchNamespaceException",
                    "Namespace does not exist: " + namespace);
        }
        return Response.ok(result).build();
    }

    /** Loads a table's metadata. */
    @GET
    @Path("/namespaces/{namespace}/tables/{table}")
    public Response loadTable(
            @PathParam("namespace") String namespace,
            @PathParam("table") String table,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        validateIdentifier(table, "table");
        var result = operations.loadTable(actor(context), namespace, table);
        if (result == null) {
            return errorResponse(HTTP_STATUS_NOT_FOUND, "NoSuchTableException",
                    "Table does not exist: " + namespace + "." + table);
        }
        return Response.ok(result).build();
    }

    /** Checks whether a table exists. */
    @HEAD
    @Path("/namespaces/{namespace}/tables/{table}")
    public Response tableExists(
            @PathParam("namespace") String namespace,
            @PathParam("table") String table,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        validateIdentifier(table, "table");
        boolean exists = operations.tableExists(actor(context), namespace, table);
        if (!exists) {
            return Response.status(HTTP_STATUS_NOT_FOUND).build();
        }
        return Response.noContent().build();
    }

    /** Drops an existing table. */
    @DELETE
    @Path("/namespaces/{namespace}/tables/{table}")
    public Response dropTable(
            @PathParam("namespace") String namespace,
            @PathParam("table") String table,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        validateIdentifier(table, "table");
        boolean dropped = operations.dropTable(actor(context), namespace, table);
        if (!dropped) {
            return errorResponse(HTTP_STATUS_NOT_FOUND, "NoSuchTableException",
                    "Table does not exist: " + namespace + "." + table);
        }
        return Response.noContent().build();
    }

    // ─── View Operations ─────────────────────────────────────────────────────────

    /** Lists all views within a namespace. */
    @GET
    @Path("/namespaces/{namespace}/views")
    public Response listViews(@PathParam("namespace") String namespace,
            @Context ContainerRequestContext context) {
        validateNamespace(namespace);
        List<TableIdentifier> views = operations.listViews(actor(context), namespace);
        if (views == null) {
            return errorResponse(HTTP_STATUS_NOT_FOUND, "NoSuchNamespaceException",
                    "Namespace does not exist: " + namespace);
        }
        return Response.ok(new ListViewsResponse(views)).build();
    }

    // ─── Helpers ─────────────────────────────────────────────────────────────────

    private static Response errorResponse(int status, String type, String message) {
        ErrorResponse error = new ErrorResponse(new ErrorBody(message, type, status));
        return Response.status(status).entity(error).build();
    }
}
