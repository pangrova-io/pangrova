package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.persistence.catalog.api.exception.LanceSnapshotConflictException;
import org.pangrova.persistence.catalog.api.source.LanceSnapshotRegistry;

import java.util.List;
import java.util.Map;
import java.util.Objects;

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

    private final LanceSnapshotRegistry registry;

    public LanceSnapshotResource(LanceSnapshotRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    /** Lists registered snapshots for a dataset. */
    @GET
    public Response listSnapshots(@QueryParam("dataset") String dataset) {
        if (dataset == null || dataset.isBlank()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"error\":\"dataset is required\"}")
                    .build();
        }
        var snapshots = registry.listByDataset(dataset);
        return Response.ok(SnapshotListResponse.from(snapshots)).build();
    }

    /** Registers an external Lance snapshot. */
    @POST
    public Response registerSnapshot(SnapshotRegistrationRequest request) {
        if (request == null) {
            return Response.status(Response.Status.BAD_REQUEST).entity(Map.of("error", "request is required")).build();
        }
        LanceSnapshotRegistry.RegisteredSnapshot snapshot;
        try {
            snapshot = LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                    request.datasetUri(), request.version(), request.manifestPath(),
                    request.manifestSha256(), request.schemaSha256());
        } catch (IllegalArgumentException invalid) {
            return Response.status(Response.Status.BAD_REQUEST).entity(Map.of("error", invalid.getMessage())).build();
        }
        LanceSnapshotRegistry.RegisteredSnapshot persisted;
        try {
            persisted = registry.register(snapshot);
        } catch (LanceSnapshotConflictException conflict) {
            return Response.status(Response.Status.CONFLICT).entity(Map.of("error", conflict.getMessage())).build();
        }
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
