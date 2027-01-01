package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.persistence.catalog.api.source.LanceSnapshotRegistry;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * JAX-RS resource exposing external Lance snapshot registration.
 *
 * <p>Provides two endpoints:
 * register a new external snapshot (POST) and list registered snapshots for a dataset (GET).</p>
 */
@Path("/v1/lance/snapshots")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class LanceSnapshotResource {

    private final Function<UserIdentity, LanceSnapshotRegistry> registry;

    public LanceSnapshotResource(Function<UserIdentity, LanceSnapshotRegistry> registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    private LanceSnapshotRegistry authorized(ContainerRequestContext context) {
        if (context == null || !(context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY)
                instanceof UserIdentity user) || user.principal() == null || user.principal().isBlank()) {
            throw new ForbiddenException("Authenticated snapshot producer required");
        }
        return registry.apply(user);
    }

    /** Lists registered snapshots for a dataset. */
    @GET
    public Response listSnapshots(@QueryParam("dataset") String dataset, @Context ContainerRequestContext context) {
        if (dataset == null || dataset.isBlank()) {
            throw new IllegalArgumentException("dataset query parameter is required");
        }
        var snapshots = authorized(context).listByDataset(dataset);
        return Response.ok(SnapshotListResponse.from(snapshots)).build();
    }

    /**
     * Registers an external Lance snapshot.
     *
     * <p>Invalid field values and a conflicting registration propagate: the exception mapper owns
     * the status-to-error-code mapping, so a client receives the same flat error body here as on
     * every other endpoint instead of a resource-local shape it has to special-case.</p>
     */
    @POST
    public Response registerSnapshot(SnapshotRegistrationRequest request, @Context ContainerRequestContext context) {
        if (request == null) {
            throw new IllegalArgumentException("request body is required");
        }
        LanceSnapshotRegistry.RegisteredSnapshot snapshot = LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                request.datasetUri(), request.version(), request.manifestPath(),
                request.manifestSha256(), request.schemaSha256());
        LanceSnapshotRegistry.RegisteredSnapshot persisted = authorized(context).register(snapshot);
        return Response.status(Response.Status.CREATED)
                .entity(SnapshotResponse.from(persisted)).build();
    }

    public record SnapshotRegistrationRequest(String datasetUri, long version, String manifestPath,
            String manifestSha256, String schemaSha256) {}

    public record SnapshotResponse(String datasetUri, long version, String manifestPath,
            String manifestSha256, String schemaSha256, long registeredAtMs) {
        static SnapshotResponse from(LanceSnapshotRegistry.RegisteredSnapshot s) {
            return new SnapshotResponse(s.datasetUri(), s.version(), s.manifestPath(),
                    s.manifestSha256(), s.schemaSha256(), s.registeredAtMs());
        }
    }

    public record SnapshotListResponse(List<SnapshotResponse> results) {
        public SnapshotListResponse {
            results = List.copyOf(results);
        }

        static SnapshotListResponse from(List<LanceSnapshotRegistry.RegisteredSnapshot> snapshots) {
            return new SnapshotListResponse(snapshots.stream().map(SnapshotResponse::from).toList());
        }
    }
}
