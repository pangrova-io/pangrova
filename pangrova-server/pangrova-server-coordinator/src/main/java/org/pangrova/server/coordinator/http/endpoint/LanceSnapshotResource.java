package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import java.util.List;
import java.util.Objects;
import org.pangrova.server.coordinator.http.endpoint.exception.SnapshotConflictException;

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
        if (request == null || !request.isValid()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"error\":\"datasetUri, version, manifestPath, "
                            + "manifestSha256 and schemaSha256 are required\"}")
                    .build();
        }
        var snapshot = LanceSnapshotRegistry.RegisteredSnapshot.fromExternal(
                request.datasetUri, request.version, request.manifestPath,
                request.manifestSha256, request.schemaSha256);
        LanceSnapshotRegistry.RegisteredSnapshot persisted;
        try {
            persisted = registry.register(snapshot);
        } catch (SnapshotConflictException conflict) {
            return Response.status(Response.Status.CONFLICT)
                    .entity("{\"error\":\"" + conflict.getMessage().replace("\"", "'") + "\"}")
                    .build();
        }
        return Response.status(Response.Status.CREATED)
                .entity(SnapshotResponse.from(persisted)).build();
    }

    public record SnapshotRegistrationRequest(String datasetUri, long version, String manifestPath,
            String manifestSha256, String schemaSha256) {
        boolean isValid() {
            return datasetUri != null && !datasetUri.isBlank()
                    && version > 0
                    && manifestPath != null && !manifestPath.isBlank()
                    && manifestSha256 != null && !manifestSha256.isBlank()
                    && schemaSha256 != null && !schemaSha256.isBlank();
        }
    }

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
