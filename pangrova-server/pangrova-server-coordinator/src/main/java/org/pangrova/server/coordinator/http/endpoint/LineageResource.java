package org.pangrova.server.coordinator.http.endpoint;

import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.persistence.query.api.lineage.LineageQueryRepository;
import org.pangrova.query.api.lineage.QueryLineageFact;

import java.util.List;
import java.util.Objects;

/**
 * JAX-RS resource exposing query lineage lookups.
 *
 * <p>Provides three read-only endpoints over the durable lineage outbox:
 * lookup by query identity, by source dataset, and by target dataset.</p>
 */
@Path("/v1/lineage")
@Produces(MediaType.APPLICATION_JSON)
public final class LineageResource {

    private final LineageQueryRepository repository;
    private final String namespace;

    public LineageResource(LineageQueryRepository repository, String namespace) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.namespace = Objects.requireNonNull(namespace, "namespace");
    }

    /** Looks up the lineage fact for a query. */
    @GET
    @Path("/query")
    public Response findByQueryId(@QueryParam("query_id") String queryId) {
        if (queryId == null || queryId.isBlank()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"error\":\"query_id is required\"}")
                    .build();
        }
        var fact = repository.findByQueryId(namespace, queryId);
        if (fact.isEmpty()) {
            return Response.status(Response.Status.NOT_FOUND)
                    .entity("{\"error\":\"No lineage found for query \" + queryId + \"\"}")
                    .build();
        }
        return Response.ok(LineageResponse.from(fact.orElseThrow())).build();
    }

    /** Lists lineage facts that read from a dataset. */
    @GET
    @Path("/source")
    public Response findBySourceDataset(@QueryParam("dataset") String dataset,
            @QueryParam("limit") @DefaultValue("20") int limit) {
        if (dataset == null || dataset.isBlank()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"error\":\"dataset is required\"}")
                    .build();
        }
        var facts = repository.findBySourceDataset(namespace, dataset, limit);
        return Response.ok(LineageListResponse.from(facts)).build();
    }

    /** Lists lineage facts that write to a dataset. */
    @GET
    @Path("/target")
    public Response findByTargetDataset(@QueryParam("dataset") String dataset,
            @QueryParam("limit") @DefaultValue("20") int limit) {
        if (dataset == null || dataset.isBlank()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity("{\"error\":\"dataset is required\"}")
                    .build();
        }
        var facts = repository.findByTargetDataset(namespace, dataset, limit);
        return Response.ok(LineageListResponse.from(facts)).build();
    }

    public record LineageResponse(String queryId, String phase, long timestampMs, String sql,
            List<DatasetRef> inputs, List<DatasetRef> outputs) {
        public LineageResponse {
            inputs = List.copyOf(inputs);
            outputs = List.copyOf(outputs);
        }

        static LineageResponse from(QueryLineageFact fact) {
            var lineage = fact.lineage();
            return new LineageResponse(fact.queryId(), fact.phase().name(), fact.timestampMs(), fact.sql(),
                    lineage.inputs().stream().map(DatasetRef::from).toList(),
                    lineage.outputs().stream().map(DatasetRef::from).toList());
        }
    }

    public record LineageListResponse(List<LineageResponse> results) {
        public LineageListResponse {
            results = List.copyOf(results);
        }

        static LineageListResponse from(List<QueryLineageFact> facts) {
            return new LineageListResponse(facts.stream().map(LineageResponse::from).toList());
        }
    }

    public record DatasetRef(String namespace, String name, List<ColumnRef> columns) {
        public DatasetRef {
            columns = List.copyOf(columns);
        }

        static DatasetRef from(org.pangrova.query.api.lineage.QueryLineageMetadata.Dataset dataset) {
            return new DatasetRef(dataset.namespace(), dataset.name(),
                    dataset.columns().stream()
                            .map(c -> new ColumnRef(c.name(), c.derivation().name()))
                            .toList());
        }
    }

    public record ColumnRef(String name, String derivation) {}
}
