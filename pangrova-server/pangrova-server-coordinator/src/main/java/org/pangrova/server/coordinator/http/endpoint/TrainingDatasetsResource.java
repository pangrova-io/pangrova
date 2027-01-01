package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.common.client.dataset.DatasetPhysicalRead;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import com.fasterxml.jackson.annotation.JsonInclude;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.pangrova.ai.control.feature.DatasetExternalMediaAnnotation;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.coordinator.feature.DatasetExternalMediaWindowBatch;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SqlSessionIdempotencyKeys;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.coordinator.feature.TrainingDatasetStatementService;
import org.pangrova.coordinator.feature.TrainingDatasetTensorLayout;
import org.pangrova.coordinator.feature.TrainingDatasetVariableTensorLayout;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.exception.AuthenticationRequiredException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ActiveTenantResolver;

import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionException;

/** Authenticated manifest discovery and range admission; actual rows travel over Worker Flight. */
@Path("/v1/training-datasets")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public final class TrainingDatasetsResource {
    private static final int MAX_PHYSICAL_PROJECTION_COLUMNS = 4096;
    private static final int MAX_PHYSICAL_COLUMN_NAME = 256;
    private static final String RANGE_NOT_READABLE = "Training Dataset version is not readable";
    private static final String SNAPSHOT_NOT_READABLE = "Dataset snapshot version is not readable";
    private final TrainingDatasetReadService reads;
    private final ActiveTenantResolver tenants;
    private final ExecutionTraceContextFactory traces;
    private final Clock clock;
    private final boolean physicalQualificationEnabled;
    private final DatasetMediaResponseBudget mediaResponses;

    private final Optional<MergeReceipts> mergeReceipts;
    private final HistoryDirectory historySources;
    private final java.util.function.BiFunction<QuerySession, String, Optional<HistoryProgress>> historyProgress;

    /** Binds authenticated Dataset reads, optional qualification and the original stream journal lookup. */
    public TrainingDatasetsResource(TrainingDatasetReadService reads, ActiveTenantResolver tenants,
            ExecutionTraceContextFactory traces, Clock clock, boolean physicalQualificationEnabled,
            HistoryDirectory historySources,
            java.util.function.BiFunction<QuerySession, String, Optional<HistoryProgress>> historyProgress) {
        this(reads, tenants, traces, clock, physicalQualificationEnabled, historySources, historyProgress,
                Optional.empty(), new DatasetMediaResponseBudget());
    }

    /** Attach the existing authenticated query routing owner when installing the HTTP resources. */
    public TrainingDatasetsResource withQueryReceipts(java.util.function.Supplier<QueryOwnerEndpoint> owner,
            QueryPeerRouting peers) {
        return new TrainingDatasetsResource(reads, tenants, traces, clock, physicalQualificationEnabled,
                historySources, historyProgress, Optional.of(new MergeReceipts(owner, peers)), mediaResponses);
    }

    private TrainingDatasetsResource(TrainingDatasetReadService reads, ActiveTenantResolver tenants,
            ExecutionTraceContextFactory traces, Clock clock, boolean physicalQualificationEnabled,
            HistoryDirectory historySources,
            java.util.function.BiFunction<QuerySession, String, Optional<HistoryProgress>> historyProgress,
            Optional<MergeReceipts> mergeReceipts, DatasetMediaResponseBudget mediaResponses) {
        this.mergeReceipts = mergeReceipts;
        this.mediaResponses = mediaResponses;
        this.historyProgress = java.util.Objects.requireNonNull(historyProgress);
        this.historySources = java.util.Objects.requireNonNull(historySources);
        this.physicalQualificationEnabled = physicalQualificationEnabled;
        this.reads = java.util.Objects.requireNonNull(reads);
        this.tenants = java.util.Objects.requireNonNull(tenants);
        this.traces = java.util.Objects.requireNonNull(traces);
        this.clock = java.util.Objects.requireNonNull(clock);
    }

    public record VersionMetadata(String catalog, String schema, String name, long version, String state,
            String generation, String manifestSha256, String schemaSha256, List<String> columns,
            Map<String, Long> splitRowCounts, String orderVersion, Integer epoch, long retentionUntilEpochMs,
            String jobId, String readStrategy, String readCapability,
            List<TrainingDatasetStatementService.SourceVersion> sourceVersions,
            @JsonInclude(JsonInclude.Include.NON_NULL) TrainingDatasetLifecycleStore.PublishedArrowSchema arrowSchema,
            @JsonInclude(JsonInclude.Include.NON_NULL) DatasetPhysicalRead physicalRead,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) List<TrainingDatasetTensorLayout> tensorColumns,
            @JsonInclude(JsonInclude.Include.NON_EMPTY)
            List<TrainingDatasetVariableTensorLayout> variableTensorColumns) {
        public VersionMetadata(String catalog, String schema, String name, long version, String state,
                String generation, String manifestSha256, String schemaSha256, List<String> columns,
                Map<String, Long> splitRowCounts, String orderVersion, Integer epoch, long retentionUntilEpochMs,
                String jobId, String readStrategy, String readCapability,
                List<TrainingDatasetStatementService.SourceVersion> sourceVersions,
                TrainingDatasetLifecycleStore.PublishedArrowSchema arrowSchema) {
            this(catalog, schema, name, version, state, generation, manifestSha256, schemaSha256, columns,
                    splitRowCounts, orderVersion, epoch, retentionUntilEpochMs, jobId, readStrategy, readCapability,
                    sourceVersions, arrowSchema, null, List.of(), List.of());
        }
        public VersionMetadata {
            columns = List.copyOf(columns);
            tensorColumns = List.copyOf(tensorColumns);
            variableTensorColumns = List.copyOf(variableTensorColumns);
            if (!tensorColumns.isEmpty() || !variableTensorColumns.isEmpty()) {
                var tensorNames = java.util.stream.Stream.concat(
                        tensorColumns.stream().map(TrainingDatasetTensorLayout::column),
                        variableTensorColumns.stream().map(TrainingDatasetVariableTensorLayout::column)).toList();
                for (var layout : variableTensorColumns) {
                    if (!columns.contains(layout.shapeColumn())) {
                        throw new IllegalArgumentException("Missing published variable tensor shape projection");
                    }
                }
                if (!"PUBLISHED".equals(state) || !"SNAPSHOT".equals(readStrategy)
                        || new java.util.HashSet<>(tensorNames).size() != tensorNames.size()
                        || !columns.containsAll(tensorNames)) {
                    throw new IllegalArgumentException(
                            "Published tensor metadata requires its exact snapshot projection");
                }
            }
            splitRowCounts = splitRowCounts == null ? null : Map.copyOf(splitRowCounts);
            sourceVersions = List.copyOf(sourceVersions);
            if (sourceVersions.isEmpty()) {
                throw new IllegalArgumentException("Dataset metadata requires enrolled source versions");
            }
        }
    }

    /** Default discovery preserves its original shape; wire schema is explicitly requested. */
    @GET
    @Path("/{catalog}/{schema}/{name}/versions/{version}")
    public Response version(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version,
            @QueryParam("includeArrowSchema") boolean includeArrowSchema, @Context ContainerRequestContext context) {
        var session = session(context);
        var dataset = key(session, catalog, schema, name, version);
        var result = includeArrowSchema ? reads.describeEmptyResult(dataset, session)
                : reads.describeVersion(dataset, session);
        var physical = includeArrowSchema ? Optional.<DatasetPhysicalRead>empty()
                : reads.describePhysicalRead(dataset, session, result);
        return noStore(Response.ok(metadata(result, physical.orElse(null)))).build();
    }

    /** Discovers one bounded immutable range without issuing a Worker task or read lease. */
    @POST
    @Path("/next-page")
    public Response nextPage(JsonNode request, @Context ContainerRequestContext context) {
        var range = parseRange(request);
        var session = session(context);
        requireReadableVersion(range, session);
        return noStore(Response.ok(reads.nextPage(range, session))).build();
    }

    /** Opens the exact requested page or fails without issuing a truncated range. */
    @POST
    @Path("/open-range")
    public void open(JsonNode request, @Context ContainerRequestContext context,
            @Suspended AsyncResponse response) {
        var range = parseRange(request);
        var session = session(context);
        // Preflight status is not read authority. The admitted dispatch rechecks the
        // same identity and acquires a durable lease against retirement.
        requireReadableVersion(range, session);
        reads.open(range, session).whenComplete((result, failure) -> {
            if (failure == null) {
                resumeRange(response, result, clock,
                        () -> reads.close(session.tenantId(), result.readId(), session.userIdentity().principal()));
            } else {
                response.resume(failure instanceof CompletionException && failure.getCause() != null
                        ? failure.getCause() : failure);
            }
        });
    }

    /** Ordinary snapshot stream. No dense row count, ordering or resume cursor is implied. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/open-snapshot")
    public void openSnapshot(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        String manifestSha = requestManifest(request);
        var session = session(context);
        var key = key(session, catalog, schema, name, version);
        var selected = reads.describe(key, session);
        if (selected.definition().strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || selected.state() != TrainingDatasetState.PUBLISHED
                || !selected.definition().retentionUntil().isAfter(clock.instant())
                || !selected.readManifestSha256().filter(manifestSha::equals).isPresent()) {
            throw new WebApplicationException(SNAPSHOT_NOT_READABLE, Response.Status.CONFLICT);
        }
        var route = mergeReceipts.orElseThrow(() -> new IllegalStateException("No Dataset snapshot owner route"));
        Object issued = context.getProperty(AuthenticationFilter.FOREGROUND_PROOF_PROPERTY);
        if (!(issued instanceof org.pangrova.security.api.authentication.ForegroundAuthenticationProof proof)) {
            throw new jakarta.ws.rs.ForbiddenException("Dataset snapshot requires its authenticated request");
        }
        String fingerprint = TrainingDatasetReadService.snapshotRequestFingerprint(key, manifestSha);
        String principal = session.userIdentity().principal();
        reads.openSnapshot(key, manifestSha, session, id -> {
            var receipt = new QueryAcceptanceRequest(principal,
                    MergeReceipts.digest(List.of("dataset-snapshot-execution-v1", id)), fingerprint,
                    route.peers().issue(route.owner().get(), id, principal), false);
            proof.bindRequest(new org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundQueryRequest(
                    id, principal, Optional.empty(), fingerprint));
            return new TrainingDatasetReadService.FlightAcceptance(receipt, proof);
        }).whenComplete((result, failure) -> {
            if (failure == null) {
                resumeSnapshot(response, result, clock,
                        () -> reads.close(session.tenantId(), result.readId(), session.userIdentity().principal()));
            } else {
                response.resume(failure instanceof CompletionException && failure.getCause() != null
                        ? failure.getCause() : failure);
            }
        });
    }

    static void resumeSnapshot(AsyncResponse response, TrainingDatasetReadService.OpenedSnapshot result,
            Clock clock, Runnable close) {
        resumeAdmittedRead(response, result, result.admissionDeadlineEpochMs(), clock, SNAPSHOT_NOT_READABLE, close);
    }

    static void resumeRange(AsyncResponse response, TrainingDatasetReadService.OpenedRange result,
            Clock clock, Runnable close) {
        resumeAdmittedRead(response, result, result.expiresAtEpochMs(), clock, RANGE_NOT_READABLE, close);
    }

    static void resumePhysicalPage(AsyncResponse response, TrainingDatasetReadService.OpenedPhysicalPage result,
            Clock clock, Runnable close) {
        resumeAdmittedRead(response, result, result.read().admissionDeadlineEpochMs(), clock,
                SNAPSHOT_NOT_READABLE, close);
    }

    private static void resumeAdmittedRead(AsyncResponse response, Object originalReceipt, long deadlineEpochMs,
            Clock clock, String unreadable, Runnable close) {
        // The original issued lease can expire after activation or while its success callback waits to deliver.
        if (deadlineEpochMs <= clock.millis()) {
            var expired = new WebApplicationException(unreadable,
                    noStore(Response.status(Response.Status.CONFLICT)).build());
            ResourceCloser.closeAll(expired, close);
            response.resume(expired);
            return;
        }
        if (!response.resume(noStore(Response.ok(originalReceipt)).build())) {
            // The exact receipt was not delivered. Persist only its original close intent, not a drain.
            close.run();
        }
    }

    private TrainingDatasetReadService.RetainedHistoryAccess history() {
        return reads.retainedHistoryAccess().orElseThrow(
                () -> new jakarta.ws.rs.NotFoundException("Retained event history is unavailable"));
    }

    public record HistorySource(String stream, String catalog, String schema, String table, long baseSnapshotId,
            String originalCommitExecutionId) {}

    /** Counts cover the selected commit alone. The base may already include exactly this batch. */
    public record HistoryProgress(HistorySource source, long committedRows, long committedStages,
            long committedBytes, long baseVersion, long baseRowCount,
            @JsonInclude(JsonInclude.Include.ALWAYS) Long mergedIntoVersion) {
        /** Bind public metrics to the source selected by the same authorized read. */
        public HistoryProgress(HistorySource source, TrainingDatasetReadService.CommittedProgress progress) {
            this(source, progress.committedRows(), progress.committedStages(), progress.committedBytes(),
                    progress.baseVersion(), progress.baseRowCount(),
                    progress.baseVersion() == source.baseSnapshotId() ? null : progress.baseVersion());
            if (source.baseSnapshotId() != progress.batch().baseSnapshotId()
                    || !source.originalCommitExecutionId().equals(progress.batch().executionId())) {
                throw new IllegalArgumentException("Progress differs from the authorized original commit");
            }
        }
    }

    @FunctionalInterface
    public interface HistoryDirectory {
        List<HistorySource> select(QuerySession caller, String stream, Optional<HistoryInterval> interval);
    }

    /** Inclusive endpoints from authorized history discovery. Omit first to start at the original commit. */
    public record HistoryInterval(Optional<String> first, String last) {}

    public record HistoryBatch(int ordinal, HistorySource source) {}

    public record HistoryRange(int batchCount, List<HistoryBatch> batches) {
        public HistoryRange {
            batches = List.copyOf(batches);
            if (batchCount != batches.size()) {
                throw new IllegalArgumentException("History batch count differs from the selected range");
            }
        }
    }

    /** Returns an inclusive, bounded list of authorized batches from a single stream incarnation. */
    @POST
    @Path("/retained-history/sources/{stream}/range")
    public Response historyRange(@PathParam("stream") String stream, JsonNode request,
            @Context ContainerRequestContext context) {
        var caller = session(context);
        history();
        requireStream(stream);
        var bounds = historyInterval(request);
        var selected = historySources.select(caller, stream, Optional.of(bounds));
        return noStore(Response.ok(historyRange(bounds, selected))).build();
    }

    static HistoryRange historyRange(HistoryInterval bounds, List<HistorySource> selected) {
        if (selected.isEmpty()
                || bounds.first().filter(id -> !id.equals(selected.get(0).originalCommitExecutionId())).isPresent()
                || !bounds.last().equals(selected.get(selected.size() - 1).originalCommitExecutionId())) {
            throw new jakarta.ws.rs.NotFoundException("No matching committed event range is available");
        }
        return new HistoryRange(selected.size(), java.util.stream.IntStream.range(0, selected.size())
                .mapToObj(index -> new HistoryBatch(index, selected.get(index))).toList());
    }

    static HistoryInterval historyInterval(JsonNode request) {
        if (request == null || !request.isObject() || request.size() != (request.has("firstExecutionId") ? 2 : 1)
                || !request.has("lastExecutionId")) {
            throw new IllegalArgumentException("Expected only original event commit endpoints");
        }
        return new HistoryInterval(Optional.ofNullable(request.get("firstExecutionId"))
                .map(TrainingDatasetsResource::executionId), executionId(request.get("lastExecutionId")));
    }

    private static String executionId(JsonNode value) {
        String execution = value.textValue();
        if (execution == null || execution.isBlank() || !execution.equals(execution.strip())
                || execution.length() > 256) {
            throw new IllegalArgumentException("Invalid original commit execution ID");
        }
        return execution;
    }

    /** Authenticated discovery returns no offsets, provider configuration or physical object identities. */
    @GET
    @Path("/retained-history/sources/{stream}")
    public Response historySource(@PathParam("stream") String stream, @Context ContainerRequestContext context) {
        var caller = session(context);
        history();
        return noStore(Response.ok(committedSource(caller, stream))).build();
    }

    /** Latest committed data batch and the exact active base. This does not open a read or freeze a dataset. */
    @GET
    @Path("/retained-history/sources/{stream}/progress")
    public Response historyProgress(@PathParam("stream") String stream, @Context ContainerRequestContext context) {
        var caller = session(context);
        history();
        requireStream(stream);
        var progress = historyProgress.apply(caller, stream).orElseThrow(
                () -> new jakarta.ws.rs.NotFoundException("No committed event progress is available"));
        return noStore(Response.ok(progress)).build();
    }

    private static void requireStream(String stream) {
        if (stream == null || stream.isBlank() || stream.length() > 256) {
            throw new IllegalArgumentException("Invalid event stream");
        }
    }

    private HistorySource committedSource(QuerySession caller, String stream) {
        requireStream(stream);
        var selected = historySources.select(caller, stream, Optional.empty());
        if (selected.size() != 1) throw new jakarta.ws.rs.NotFoundException("No committed event source is available");
        return selected.get(0);
    }

    record HistoryEnrollment(String executionId, String definition) {}

    static HistoryEnrollment parseHistoryEnrollment(JsonNode request) {
        if (request == null || !request.isObject() || request.size() != 2
                || !request.path("originalCommitExecutionId").isTextual() || !request.path("definition").isObject()) {
            throw new IllegalArgumentException("Expected the original commit execution ID and Dataset definition");
        }
        return new HistoryEnrollment(executionId(request.get("originalCommitExecutionId")),
                request.get("definition").toString());
    }

    /** Resolves the committed source in the journal. Clients cannot supply a selector or a physical source. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/retained-history")
    public void enrollHistory(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        var session = session(context);
        var access = history();
        publishHistory(catalog, schema, name, version, session, access, parseHistoryEnrollment(request),
                historyRequest(context, session))
                .whenComplete((result, failure) -> resumeMetadata(response, result, failure));
    }

    /** Pin the latest committed batch at the journal lookup, even if a successor commits during planning. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/retained-history/head/{stream}")
    public void pinRealtimeHead(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, @PathParam("stream") String stream,
            JsonNode request, @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        var session = session(context);
        var access = history();
        var source = committedSource(session, stream);
        publishHistory(catalog, schema, name, version, session, access, headEnrollment(request, source),
                historyRequest(context, session))
                .thenApply(published -> Map.of("source", source, "history", published))
                .whenComplete((result, failure) -> resumeMetadata(response, result, failure));
    }

    static HistoryEnrollment headEnrollment(JsonNode request, HistorySource source) {
        if (request == null || !request.isObject() || request.size() != 1
                || !(request.get("definition") instanceof com.fasterxml.jackson.databind.node.ObjectNode definition)
                || definition.has("source_snapshots")) {
            throw new IllegalArgumentException("Expected a head definition without a source selector");
        }
        var selected = definition.deepCopy();
        selected.putObject("source_snapshots").put(String.join(".", source.catalog(), source.schema(), source.table()),
                Long.toString(source.baseSnapshotId()));
        return new HistoryEnrollment(source.originalCommitExecutionId(), selected.toString());
    }

    private static java.util.concurrent.CompletionStage<HistoryPublication> publishHistory(
            String catalog, String schema, String name, long version, QuerySession session,
            TrainingDatasetReadService.RetainedHistoryAccess access, HistoryEnrollment enrollment,
            TrainingDatasetReadService.HistoryRequest request) {
        var statement = new CreateTrainingDatasetStatement(Identifier.of(catalog, schema, name), version,
                true, enrollment.definition());
        return access.enroll(statement, session, enrollment.executionId(), request).thenApply(published -> {
            var definition = published.definition();
            return new HistoryPublication(catalog, schema, name, version, published.readManifestSha256().orElseThrow(),
                    definition.columns(), definition.outputSchemaSha256(), definition.retentionUntil().toEpochMilli());
        });
    }

    record HistoryPublication(String catalog, String schema, String name, long version, String manifestSha256,
            List<String> columns, String outputSchemaSha256, long retentionUntilEpochMs) {}

    record HistoryStage(TrainingDatasetReadService.OpenedSnapshot read, String checkpointToken,
            NativeRealtimeHistoryReadCodec.IndexProgress indexProgress) {}

    static String requestManifest(JsonNode request) {
        var digest = request == null ? null : request.path("manifestSha256").textValue();
        if (!Sha256Digests.isSha256Hex(digest) || request.size() != 1) {
            throw new IllegalArgumentException("Expected only the published manifestSha256");
        }
        return digest;
    }

    static boolean asynchronousMerge(String preference, String key) {
        if (preference == null && key == null) return false;
        if (!"respond-async".equalsIgnoreCase(preference)) {
            throw new IllegalArgumentException("Explicit asynchronous maintenance requires Prefer: respond-async");
        }
        SqlSessionIdempotencyKeys.requireValid(key);
        return true;
    }

    record MergeReceipts(java.util.function.Supplier<QueryOwnerEndpoint> owner, QueryPeerRouting peers) {
        private static final byte MERGE_KEY_PREFIX = (byte) 0xfe;

        QueryAcceptanceRequest issue(String principal, String queryId, Key dataset, String manifest, String key) {
            var ticket = peers.issue(owner.get(), queryId, principal);
            String keyDigest = digest(List.of("retained-merge-key-v1", key));
            String request = TrainingDatasetReadService.mergeRequestFingerprint(dataset, manifest);
            return new QueryAcceptanceRequest(principal, keyDigest, request, ticket);
        }

        private static String digest(List<String> fields) {
            var digest = Sha256Digests.sha256();
            // Ordinary explicit SQL keys are UTF-8. Fresh query keys start with 0xff.
            digest.update(MERGE_KEY_PREFIX);
            for (String field : fields) Sha256Digests.updateUtf8Frame(digest, field);
            return java.util.HexFormat.of().formatHex(digest.digest());
        }
    }

    private static org.pangrova.security.api.authentication.ForegroundAuthenticationProof historyProof(
            ContainerRequestContext context, QuerySession session) {
        if (!(context.getProperty(AuthenticationFilter.FOREGROUND_PROOF_PROPERTY)
                instanceof org.pangrova.security.api.authentication.ForegroundAuthenticationProof proof)
                || !session.userIdentity().equals(proof.identity())) {
            throw new jakarta.ws.rs.ForbiddenException("History requires the original authenticated actor");
        }
        return proof;
    }

    private TrainingDatasetReadService.HistoryRequest historyRequest(ContainerRequestContext context,
            QuerySession session) {
        var proof = historyProof(context, session);
        var route = mergeReceipts.orElseThrow(
                () -> new jakarta.ws.rs.ServiceUnavailableException("Signed query receipts are unavailable"));
        String principal = session.userIdentity().principal();
        return new TrainingDatasetReadService.HistoryRequest(proof, (id, fingerprint) ->
                new QueryAcceptanceRequest(principal, MergeReceipts.digest(List.of("retained-history-execution-v1", id)),
                        fingerprint, route.peers().issue(route.owner().get(), id, principal), false));
    }

    /** Explicit private maintenance of the source already bound to the retained dataset. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/retained-history/merge-base")
    public void mergeHistoryBase(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        var session = session(context);
        var history = history();
        var dataset = key(session, catalog, schema, name, version);
        var manifest = requestManifest(request);
        String idempotency = context.getHeaderString("Idempotency-Key");
        if (!asynchronousMerge(context.getHeaderString("Prefer"), idempotency)) {
            history.mergeBase(dataset, manifest, session, historyRequest(context, session))
                    .whenComplete((result, failure) -> resumeMetadata(response, result, failure));
            return;
        }
        var receipts = mergeReceipts.orElseThrow(
                () -> new jakarta.ws.rs.ServiceUnavailableException("Signed query receipts are unavailable"));
        var acceptance = new TrainingDatasetReadService.HistoryRequest(historyProof(context, session),
                (id, fingerprint) -> receipts.issue(session.userIdentity().principal(), id, dataset, manifest, idempotency));
        history.submitMergeBase(dataset, manifest, session, acceptance).thenApply(QueryResponseMapper::submission)
                .whenComplete((receipt, failure) -> {
                    if (failure == null) {
                        response.resume(noStore(Response.accepted(receipt))
                                .header("Preference-Applied", "respond-async").build());
                    } else {
                        resumeFailure(response, failure);
                    }
                });
    }

    static PhysicalRequest parseHistoryStage(JsonNode request, boolean completed) {
        var scope = parsePhysical(request, false);
        var checkpoint = scope.checkpoint();
        if (completed && checkpoint.isEmpty() || checkpoint.isPresent()
                && (checkpoint.get().confirmedPosition() != -1 || checkpoint.get().exhausted() != completed)) {
            throw new IllegalArgumentException("Expected a whole retained event stage checkpoint");
        }
        return scope;
    }

    /** Opens the first or an explicitly selected immutable stage on its admitted Worker Flight endpoint. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/retained-history/open-stage")
    public void openHistoryStage(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        var session = session(context);
        var access = history();
        var scope = parseHistoryStage(request, false);
        access.openStage(key(session, catalog, schema, name, version), scope.manifestSha256(), scope.checkpoint(),
                session, historyRequest(context, session)).whenComplete((result, failure) -> {
                    if (failure != null) {
                        resumeFailure(response, failure);
                        return;
                    }
                    var receipt = new HistoryStage(result.read(), result.stage().token(), result.indexProgress());
                    resumeHistoryStage(response, receipt, clock, () -> access.close(result.read().readId(), session));
                });
    }

    static void resumeHistoryStage(AsyncResponse response, HistoryStage result, Clock clock, Runnable close) {
        resumeAdmittedRead(response, result, result.read().admissionDeadlineEpochMs(), clock,
                SNAPSHOT_NOT_READABLE, close);
    }

    /** Finds a successor in the original sealed manifest without opening another read. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/retained-history/next-stage")
    public void nextHistoryStage(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        var session = session(context);
        var access = history();
        var scope = parseHistoryStage(request, true);
        access.nextStage(key(session, catalog, schema, name, version), scope.manifestSha256(),
                scope.checkpoint().orElseThrow(), session, historyRequest(context, session))
                .whenComplete((result, failure) -> resumeMetadata(response, result, failure));
    }

    private static void resumeMetadata(AsyncResponse response, Object result, Throwable failure) {
        if (failure == null) response.resume(noStore(Response.ok(result)).build());
        else resumeFailure(response, failure);
    }

    private static void resumeFailure(AsyncResponse response, Throwable failure) {
        response.resume(failure instanceof CompletionException && failure.getCause() != null
                ? failure.getCause() : failure);
    }

    /** Private deployment qualification, never advertised by ordinary Dataset capability metadata. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/qualification/physical-member")
    public void discoverPhysicalMember(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requirePhysicalQualification();
        var scope = parsePhysical(request, false);
        var session = session(context);
        reads.discoverPhysicalMember(key(session, catalog, schema, name, version), scope.manifestSha256(),
                scope.checkpoint(), session).whenComplete((result, failure) -> {
                    if (failure == null) response.resume(noStore(Response.ok(result)).build());
                    else response.resume(failure instanceof CompletionException && failure.getCause() != null
                            ? failure.getCause() : failure);
                });
    }

    /** This route uses the original private Dataset qualification gate, not public serving admission. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/qualification/blob-window")
    public void readBlobWindow(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requirePhysicalQualification();
        var scope = parseBlobWindow(request);
        var caller = session(context);
        reads.readRetainedBlob(key(caller, catalog, schema, name, version), scope.manifestSha256(),
                scope.window(), caller).thenApply(BlobWindowResponse::from)
                .whenComplete((result, failure) -> resumeMetadata(response, result, failure));
    }

    /** Opens a bounded Blob window from a public snapshot under current Dataset and source authority. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/blob-window")
    public void readPublicBlobWindow(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        var scope = parseBlobWindow(request);
        var caller = session(context);
        if (!reads.publicBlobWindowEnabled()) {
            throw new jakarta.ws.rs.NotFoundException("Public Dataset Blob window is unavailable");
        }
        reads.readPublicRetainedBlob(key(caller, catalog, schema, name, version), scope.manifestSha256(),
                scope.window(), caller).thenApply(BlobWindowResponse::from)
                .whenComplete((result, failure) -> resumeMetadata(response, result, failure));
    }

    /** Opens one binary result at the original Worker, without moving bytes through this resource. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/blob-flight")
    public void openPublicBlobFlight(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        if (!reads.publicBlobFlightEnabled()) {
            throw new jakarta.ws.rs.NotFoundException("Public Dataset Blob Flight is unavailable");
        }
        var scope = parseBlobWindow(request);
        var caller = session(context);
        var selected=key(caller,catalog,schema,name,version);var window=scope.window();
        java.util.function.Function<String,TrainingDatasetReadService.FlightAcceptance> endpoint=null;
        if(reads.requiresOriginalFlightAcceptance()){
            var routing=mergeReceipts.orElseThrow(()->new IllegalStateException("No original Dataset Flight owner route"));
            var raw=org.pangrova.protocol.catalog.DatasetBlobFlightTask.request(caller.tenantId(),catalog,schema,name,version,
                    com.google.protobuf.ByteString.fromHex(scope.manifestSha256()),window.column(),window.rowId(),window.offset(),window.length());
            Object issued=context.getProperty(AuthenticationFilter.FOREGROUND_PROOF_PROPERTY);
            if(!(issued instanceof org.pangrova.security.api.authentication.ForegroundAuthenticationProof proof))
                throw new jakarta.ws.rs.ForbiddenException("No original authenticated Dataset Flight request");
            endpoint=id->{
                String principal=caller.userIdentity().principal();String fingerprint=java.util.HexFormat.of().formatHex(raw.toByteArray());
                var receipt=new QueryAcceptanceRequest(principal,MergeReceipts.digest(List.of("dataset-blob-flight-execution-v1",id)),fingerprint,
                        routing.peers().issue(routing.owner().get(),id,principal),false);
                proof.bindRequest(new org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundQueryRequest(id,principal,Optional.empty(),fingerprint));
                return new TrainingDatasetReadService.FlightAcceptance(receipt,proof);
            };
        }
        reads.openPublicBlobFlight(selected, scope.manifestSha256(),
                window, caller,endpoint).whenComplete((result, failure) -> {
                    if (failure != null) {
                        resumeFailure(response, failure);
                    } else {
                        resumeSnapshot(response, result, clock,
                                () -> reads.close(caller.tenantId(), result.readId(),
                                        caller.userIdentity().principal()));
                    }
                });
    }

    /** Inspect the original owner's durable bounded intake and verification progress. */
    @GET
    @Path("/{catalog}/{schema}/{name}/versions/{version}/external-media/declaration")
    public void mediaDeclarationProgress(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requireExternalMedia();
        var caller = session(context);
        reads.mediaDeclarationProgress(key(caller, catalog, schema, name, version), caller)
                .whenComplete((result, failure) -> resumeMetadata(response, result, failure));
    }

    /** Upload exactly one immutable declaration page; a page is metadata, never a provider access grant. */
    @PUT
    @Path("/{catalog}/{schema}/{name}/versions/{version}/external-media/declaration/{ordinal}")
    public void appendMediaDeclaration(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, @PathParam("ordinal") int ordinal,
            JsonNode request, @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requireExternalMedia();
        var page = parseMediaDeclaration(ordinal, request);
        var caller = session(context);
        reads.appendMediaDeclaration(key(caller, catalog, schema, name, version), page, caller)
                .whenComplete((result, failure) -> {
                    if (failure != null) {
                        resumeFailure(response, failure);
                    } else {
                        response.resume(noStore(Response.ok(result)).build());
                    }
                });
    }

    static DatasetMediaPageDeclaration.Page parseMediaDeclaration(int ordinal, JsonNode request) {
        if (request == null || !request.isObject()
                || !(request.size() == 2 || (request.size() == 3 && request.has("quality")))
                || !request.path("declaration").isObject()
                || !request.path("declaration").path("members").isArray()
                || request.path("declaration").path("members").size() > DatasetExternalMediaManifest.MAX_PAGE_MEMBERS
                || !request.path("siblings").isArray()
                || request.path("siblings").size() > DatasetMediaPageDeclaration.MAX_PROOF_DEPTH) {
            throw new IllegalArgumentException("Invalid bounded Dataset media declaration page request");
        }
        var siblings = new java.util.ArrayList<String>();
        request.path("siblings").forEach(item -> {
            if (!item.isTextual()) throw new IllegalArgumentException("Invalid declaration sibling digest");
            siblings.add(item.textValue());
        });
        var declaration = DatasetExternalMediaManifest.Declaration.readExact(request.path("declaration").toString());
        var quality = request.has("quality") ? DatasetPagedMediaQualityDeclaration.readPage(request.get("quality"))
                : null;
        return new DatasetMediaPageDeclaration.Page(ordinal, declaration, siblings, quality);
    }

    /** Discover authorized external Dataset members without storage coordinates or a bearer capability. */
    @GET
    @Path("/{catalog}/{schema}/{name}/versions/{version}/external-media")
    public void externalMedia(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version,
            @QueryParam("manifestSha256") String manifestSha256, @QueryParam("page") Integer page,
            @QueryParam("mediaRootSha256") String mediaRootSha256, @Context ContainerRequestContext context,
            @Suspended AsyncResponse response) {
        requireExternalMedia();
        if (!Sha256Digests.isSha256Hex(manifestSha256)) {
            throw new IllegalArgumentException("Original Dataset manifest digest is required");
        }
        var caller = session(context);
        reads.describeExternalMedia(key(caller, catalog, schema, name, version), manifestSha256,
                        page == null ? 0 : page, mediaRootSha256, caller)
                .whenComplete((result, failure) -> resumeMetadata(response, result, failure));
    }

    /** Read one bounded response from the original immutable Stage member under live authorization. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/external-media/window")
    public void externalMediaWindow(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requireExternalMedia();
        var selected = parseExternalMediaWindow(request);
        var caller = session(context);
        mediaResponses.submit(caller.tenantId(), selected.window().length(), 1, response,
                stopped -> reads.readExternalMedia(key(caller, catalog, schema, name, version),
                        selected.manifestSha256(), selected.mediaRootSha256(), selected.memberId(),
                        selected.window(), caller, stopped),
                result -> noStore(Response.ok(result)).build());
    }

    /** Coalesces only overlapping or adjacent original ranges of the same protected Dataset member. */
    @POST
    @Produces(DatasetMediaWindowEnvelope.MEDIA_TYPE)
    @Path("/{catalog}/{schema}/{name}/versions/{version}/external-media/windows")
    public void externalMediaWindows(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requireExternalMedia();
        var selected = parseExternalMediaWindows(request);
        var caller = session(context);
        int bytes = selected.windows().stream().mapToInt(window -> window.request().window().length()).sum();
        mediaResponses.submit(caller.tenantId(), bytes, selected.windows().size(), response,
                stopped -> reads.readExternalMediaWindows(key(caller, catalog, schema, name, version),
                        selected.manifestSha256(), selected.mediaRootSha256(), selected.windows(), caller, stopped),
                TrainingDatasetsResource::encodeExternalMediaWindows);
    }

    private static Response encodeExternalMediaWindows(TrainingDatasetReadService.ExternalMediaWindows result) {
        try {
            var envelope = DatasetMediaWindowEnvelope.create(result);
            return noStore(Response.ok(envelope.output(), DatasetMediaWindowEnvelope.MEDIA_TYPE))
                    .header("Content-Length", envelope.length()).build();
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    record ExternalMediaWindowsRequest(String manifestSha256, String mediaRootSha256,
            java.util.List<DatasetExternalMediaWindowBatch.SelectedRequest> windows) {}

    static ExternalMediaWindowsRequest parseExternalMediaWindows(JsonNode request) {
        if (request == null || !request.isObject() || request.size() != 3
                || !request.path("manifestSha256").isTextual()
                || !Sha256Digests.isSha256Hex(request.path("manifestSha256").textValue())
                || !request.path("mediaRootSha256").isTextual()
                || !Sha256Digests.isSha256Hex(request.path("mediaRootSha256").textValue())) {
            throw new IllegalArgumentException("Invalid external Dataset media window batch");
        }
        var windows = request.path("windows");
        if (!windows.isArray() || windows.isEmpty() || windows.size() > DatasetExternalMediaWindowBatch.MAX_WINDOWS) {
            throw new IllegalArgumentException("Invalid external Dataset media window count");
        }
        var parsed = new java.util.ArrayList<DatasetExternalMediaWindowBatch.SelectedRequest>();
        windows.forEach(window -> parsed.add(parseExternalMediaBatchWindow(window)));
        return new ExternalMediaWindowsRequest(request.path("manifestSha256").textValue(),
                request.path("mediaRootSha256").textValue(),
                DatasetExternalMediaWindowBatch.validatedSelection(parsed));
    }

    private static DatasetExternalMediaWindowBatch.SelectedRequest parseExternalMediaBatchWindow(JsonNode window) {
        if (!window.isObject() || window.size() != 4 || !window.path("memberId").isTextual()
                || !window.path("requestId").isTextual()
                || !window.path("offset").isIntegralNumber() || !window.path("offset").canConvertToLong()
                || !window.path("length").isIntegralNumber() || !window.path("length").canConvertToInt()) {
            throw new IllegalArgumentException("Invalid external Dataset media batch window");
        }
        var range = new DatasetExternalMediaWindowBatch.Request(window.path("requestId").textValue(),
                new StageObjectRetention.Window(window.path("offset").longValue(), window.path("length").intValue()));
        return new DatasetExternalMediaWindowBatch.SelectedRequest(window.path("memberId").textValue(), range);
    }

    /** Records one authenticated human review decision without storing any external label bytes. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/external-media/annotation-events")
    public void appendExternalMediaAnnotation(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requireExternalMedia();
        var caller = session(context);
        var command = parseExternalMediaAnnotation(request);
        reads.appendExternalMediaAnnotation(key(caller, catalog, schema, name, version), command, caller)
                .whenComplete((result, failure) -> {
                    if (failure != null) {
                        resumeFailure(response, failure);
                    } else {
                        response.resume(noStore(Response.ok(result)).build());
                    }
                });
    }

    static DatasetExternalMediaAnnotation.Command parseExternalMediaAnnotation(JsonNode request) {
        if (request == null || !request.isObject() || request.size() != (request.has("withdrawalOf") ? 7 : 6)
                || !request.has("predecessor")) {
            throw new IllegalArgumentException("Invalid external Dataset annotation event");
        }
        var target = request.path("target");
        if (!target.isObject() || target.size() != 6
                || !target.path("offset").isIntegralNumber() || !target.path("offset").canConvertToLong()
                || !target.path("length").isIntegralNumber() || !target.path("length").canConvertToLong()) {
            throw new IllegalArgumentException("Invalid external Dataset annotation target");
        }
        var prior = request.path("predecessor").isNull() ? null : annotationUuid(request, "predecessor");
        var exactTarget = new DatasetExternalMediaAnnotation.Target(annotationText(target, "manifestSha256"),
                annotationText(target, "mediaRootSha256"), annotationText(target, "memberId"),
                target.path("offset").longValue(), target.path("length").longValue(),
                annotationText(target, "taxonomySha256"));
        return new DatasetExternalMediaAnnotation.Command(annotationUuid(request, "eventId"),
                annotationUuid(request, "annotationId"), prior,
                DatasetExternalMediaAnnotation.Action.valueOf(annotationText(request, "action")), exactTarget,
                annotationText(request, "annotationSha256"),
                request.has("withdrawalOf") ? annotationUuid(request, "withdrawalOf") : null);
    }

    private static UUID annotationUuid(JsonNode value, String field) {
        var text = annotationText(value, field);
        var id = UUID.fromString(text);
        if (!id.toString().equals(text)) {
            throw new IllegalArgumentException("External Dataset annotation IDs require canonical UUID");
        }
        return id;
    }

    private static String annotationText(JsonNode value, String field) {
        if (!value.path(field).isTextual()) {
            throw new IllegalArgumentException("Invalid external Dataset annotation text field");
        }
        return value.path(field).textValue();
    }

    /** Describes only the immutable passing evidence for this exact retained Dataset. */
    @GET
    @Path("/{catalog}/{schema}/{name}/versions/{version}/external-media/quality")
    public void externalMediaQuality(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version,
            @QueryParam("manifestSha256") String manifestSha256, @QueryParam("mediaRootSha256") String mediaRootSha256,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requireExternalMedia();
        var caller = session(context);
        reads.externalMediaQuality(key(caller, catalog, schema, name, version), manifestSha256, mediaRootSha256, caller)
                .whenComplete((result, failure) -> {
                    if (failure != null) {
                        resumeFailure(response, failure);
                    } else {
                        if (result.decision().isEmpty() && result.totalPages() > 0) {
                            response.resume(noStore(Response.status(Response.Status.ACCEPTED).entity(java.util.Map.of(
                                    "manifestSha256", manifestSha256, "authorizationGeneration", result.generation(),
                                    "authorizationCheckedPages", result.checkedPages(),
                                    "totalPages", result.totalPages()))).build());
                        } else {
                            response.resume(externalMediaQualityResponse(manifestSha256, result.decision()));
                        }
                    }
                });
    }

    static Response externalMediaQualityResponse(String manifestSha256,
            Optional<org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision> decision) {
        if (decision.isEmpty()) {
            return noStore(Response.status(Response.Status.NOT_FOUND)).build();
        }
        return noStore(Response.ok(java.util.Map.of(
                "manifestSha256", manifestSha256, "decision", decision.orElseThrow()))).build();
    }

    private void requireExternalMedia() {
        if (!reads.externalMediaEnabled()) {
            throw new jakarta.ws.rs.NotFoundException("External retained Dataset media is unavailable");
        }
    }

    record ExternalMediaRequest(String manifestSha256, String mediaRootSha256, String memberId,
            StageObjectRetention.Window window) {}

    static ExternalMediaRequest parseExternalMediaWindow(JsonNode request) {
        if (request == null || !request.isObject() || request.size() != 5
                || !request.path("manifestSha256").isTextual()
                || !Sha256Digests.isSha256Hex(request.path("manifestSha256").textValue())
                || !request.path("mediaRootSha256").isTextual()
                || !Sha256Digests.isSha256Hex(request.path("mediaRootSha256").textValue())
                || !request.path("memberId").isTextual()
                || !request.path("offset").isIntegralNumber() || !request.path("offset").canConvertToLong()
                || !request.path("length").isIntegralNumber() || !request.path("length").canConvertToInt()) {
            throw new IllegalArgumentException("Invalid external Dataset media window");
        }
        return new ExternalMediaRequest(request.path("manifestSha256").textValue(),
                request.path("mediaRootSha256").textValue(), request.path("memberId").textValue(),
                new StageObjectRetention.Window(request.path("offset").longValue(),
                        request.path("length").intValue()));
    }

    /** REST keeps its existing wire shape; the retained source returns joined binary, not JSON. */
    record BlobWindowResponse(String manifestSha256, String sourceManifestSha256, boolean isNull,
            Long sizeBytes, String dataBase64) {
        static BlobWindowResponse from(TrainingDatasetReadService.RetainedBlobWindow result) {
            var window = result.window();
            return new BlobWindowResponse(result.manifestSha256(), window.sourceManifestSha256(), window.isNull(),
                    window.sizeBytes().orElse(null), window.bytes().map(bytes ->
                            java.util.Base64.getEncoder().encodeToString(bytes.toByteArray())).orElse(null));
        }
    }

    record BlobWindowRequest(String manifestSha256,
            org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow window) {}

    static BlobWindowRequest parseBlobWindow(JsonNode request) {
        if (request == null || !request.isObject() || request.size() != 5
                || !request.path("manifestSha256").isTextual()
                || !Sha256Digests.isSha256Hex(request.path("manifestSha256").asText())
                || !request.path("column").isTextual() || request.path("column").textValue().length() > 256
                || !request.path("rowId").isIntegralNumber() || !request.path("rowId").canConvertToLong()
                || !request.path("offset").isIntegralNumber() || !request.path("offset").canConvertToLong()
                || !request.path("length").isIntegralNumber() || !request.path("length").canConvertToInt()) {
            throw new IllegalArgumentException("Invalid retained Dataset Blob window");
        }
        return new BlobWindowRequest(request.path("manifestSha256").textValue(),
                new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow(
                        request.path("column").textValue(), request.path("rowId").longValue(),
                        request.path("offset").longValue(), request.path("length").intValue()));
    }

    /** Bounded member starts for external parallel qualification; no read authority is returned. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/qualification/physical-members")
    public void discoverPhysicalMembers(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requirePhysicalQualification();
        physicalMembers(catalog, schema, name, version, request, context, response, false);
    }

    /** Explicit bounded public preparation/discovery, guarded by the actual release policy. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/physical-members")
    public void discoverPublicPhysicalMembers(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        physicalMembers(catalog, schema, name, version, request, context, response, true);
    }

    private void physicalMembers(String catalog, String schema, String name, long version, JsonNode request,
            ContainerRequestContext context, AsyncResponse response, boolean publicSupply) {
        var scope = parsePhysicalMembers(request);
        var session = session(context);
        var key = key(session, catalog, schema, name, version);
        var stage = publicSupply
                ? reads.discoverPublicPhysicalMembers(
                        key, scope.manifestSha256(), scope.after(), scope.limit(), session)
                : reads.discoverPhysicalMembers(key, scope.manifestSha256(), scope.after(), scope.limit(), session);
        stage.whenComplete((result, failure) -> {
            if (failure == null) response.resume(noStore(Response.ok(result)).build());
            else response.resume(failure instanceof CompletionException && failure.getCause() != null
                    ? failure.getCause() : failure);
        });
    }

    record PhysicalMembersRequest(String manifestSha256, Optional<DatasetPhysicalSplitPlan.MetadataCursor> after,
            int limit) { }

    static PhysicalMembersRequest parsePhysicalMembers(JsonNode request) {
        if (request == null || !request.isObject() || request.size() != 3
                || !request.path("manifestSha256").isTextual()
                || !Sha256Digests.isSha256Hex(request.path("manifestSha256").asText())
                || !request.has("after") || !request.path("limit").isIntegralNumber()
                || !request.path("limit").canConvertToInt()) {
            throw new IllegalArgumentException("Invalid physical Dataset member page");
        }
        int limit = request.path("limit").intValue();
        if (limit <= 0 || limit > org.pangrova.ai.control.feature.DatasetPhysicalManifest.MAX_PAGE_MEMBERS) {
            throw new IllegalArgumentException("Invalid physical Dataset member page limit");
        }
        var after = request.get("after");
        Optional<DatasetPhysicalSplitPlan.MetadataCursor> cursor = Optional.empty();
        if (!after.isNull()) {
            if (!after.isObject() || after.size() != 2 || !after.path("planSha256").isTextual()
                    || !after.path("lastMemberId").isTextual()) {
                throw new IllegalArgumentException("Invalid physical Dataset metadata cursor");
            }
            cursor = Optional.of(new DatasetPhysicalSplitPlan.MetadataCursor(
                    after.path("planSha256").asText(), after.path("lastMemberId").asText()));
        }
        return new PhysicalMembersRequest(request.path("manifestSha256").asText(), cursor, limit);
    }

    /** Opens a bounded physical page for private deployment qualification. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/qualification/physical-page")
    public void openPhysicalPage(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        requirePhysicalQualification();
        physicalPage(catalog, schema, name, version, request, context, response, false);
    }

    /** Public source-occurrence page: ordinary auth and current exact release policy both apply. */
    @POST
    @Path("/{catalog}/{schema}/{name}/versions/{version}/physical-page")
    public void openPublicPhysicalPage(@PathParam("catalog") String catalog, @PathParam("schema") String schema,
            @PathParam("name") String name, @PathParam("version") long version, JsonNode request,
            @Context ContainerRequestContext context, @Suspended AsyncResponse response) {
        physicalPage(catalog, schema, name, version, request, context, response, true);
    }

    private void physicalPage(String catalog, String schema, String name, long version, JsonNode request,
            ContainerRequestContext context, AsyncResponse response, boolean publicSupply) {
        var scope = parsePhysical(request, true);
        var session = session(context);
        var key = key(session, catalog, schema, name, version);
        var stage = publicSupply
                ? reads.openPublicPhysicalPage(key, scope.manifestSha256(), scope.checkpoint().orElseThrow(),
                        scope.maxRows(), scope.columns(), session)
                : reads.openPhysicalPage(key, scope.manifestSha256(), scope.checkpoint().orElseThrow(),
                        scope.maxRows(), scope.columns(), session);
        stage.whenComplete((result, failure) -> {
            if (failure == null) {
                resumePhysicalPage(response, result, clock, () ->
                        reads.close(session.tenantId(), result.read().readId(), session.userIdentity().principal()));
            } else {
                response.resume(failure instanceof CompletionException && failure.getCause() != null
                        ? failure.getCause() : failure);
            }
        });
    }

    private void requirePhysicalQualification() {
        if (!physicalQualificationEnabled) {
            throw new jakarta.ws.rs.NotFoundException("Physical Dataset qualification is unavailable");
        }
    }

    record PhysicalRequest(String manifestSha256, Optional<DatasetPhysicalSplitPlan.Checkpoint> checkpoint,
            int maxRows, Optional<List<String>> columns) { }

    static PhysicalRequest parsePhysical(JsonNode request, boolean page) {
        var fields = new java.util.HashSet<String>();
        if (request != null && request.isObject()) request.fieldNames().forEachRemaining(fields::add);
        boolean projected = page && fields.remove("columns");
        var expected = page ? java.util.Set.of("manifestSha256", "checkpointToken", "maxRows")
                : java.util.Set.of("manifestSha256", "checkpointToken");
        if (!fields.equals(expected) || !request.path("manifestSha256").isTextual()
                || !Sha256Digests.isSha256Hex(request.path("manifestSha256").asText())) {
            throw new IllegalArgumentException(
                    "Physical Dataset qualification requires the exact manifest and checkpoint");
        }
        var checkpoint = parsePhysicalCheckpoint(request.path("checkpointToken"), page);
        int maxRows = page ? parsePhysicalRows(request.path("maxRows"), checkpoint.orElseThrow()) : 0;
        var columns = projected ? Optional.of(parsePhysicalProjection(request.path("columns")))
                : Optional.<List<String>>empty();
        return new PhysicalRequest(request.path("manifestSha256").asText(), checkpoint, maxRows, columns);
    }

    private static Optional<DatasetPhysicalSplitPlan.Checkpoint> parsePhysicalCheckpoint(JsonNode token, boolean page) {
        if ((!token.isNull() && !token.isTextual()) || (page && token.isNull())) {
            throw new IllegalArgumentException("Invalid physical Dataset checkpoint");
        }
        return token.isNull() ? Optional.empty()
                : Optional.of(DatasetPhysicalSplitPlan.Checkpoint.fromToken(token.asText()));
    }

    private static int parsePhysicalRows(JsonNode rows, DatasetPhysicalSplitPlan.Checkpoint checkpoint) {
        if (!rows.isIntegralNumber() || !rows.canConvertToInt() || rows.intValue() <= 0 || checkpoint.exhausted()) {
            throw new IllegalArgumentException("Invalid physical Dataset page");
        }
        return rows.intValue();
    }

    private static List<String> parsePhysicalProjection(JsonNode array) {
        if (!array.isArray() || array.isEmpty() || array.size() > MAX_PHYSICAL_PROJECTION_COLUMNS) {
            throw new IllegalArgumentException("Invalid physical Dataset output projection");
        }
        var values = new java.util.ArrayList<String>(array.size());
        for (var node : array) {
            if (!node.isTextual() || node.asText().isBlank() || node.asText().length() > MAX_PHYSICAL_COLUMN_NAME) {
                throw new IllegalArgumentException("Invalid physical Dataset output column");
            }
            values.add(node.textValue());
        }
        if (new java.util.HashSet<>(values).size() != values.size()) {
            throw new IllegalArgumentException("Physical Dataset output columns must be unique");
        }
        return List.copyOf(values);
    }

    private void requireReadableVersion(TrainingDatasetReadService.Range range, QuerySession session) {
        var version = reads.describe(key(session, range.catalog(), range.schema(), range.name(), range.version()),
                session);
        if (version.definition().strategy() != TrainingDatasetReadStrategy.MATERIALIZED
                || version.state() != TrainingDatasetState.PUBLISHED
                    || !version.definition().retentionUntil().isAfter(clock.instant())
                || !version.published().orElseThrow().manifestSha256().equals(range.manifestSha256())) {
            throw new WebApplicationException(RANGE_NOT_READABLE, Response.Status.CONFLICT);
        }
    }

    static TrainingDatasetReadService.Range parseRange(JsonNode request) {
        var fields = java.util.Set.of("catalog", "schema", "name", "version", "manifestSha256",
                "split", "epoch", "orderVersion", "start", "stop", "columns");
        var actual = new java.util.HashSet<String>();
        if (request == null || !request.isObject()) throw new IllegalArgumentException("Training range is required");
        request.fieldNames().forEachRemaining(actual::add);
        if (!fields.equals(actual) || !request.get("columns").isArray()) {
            throw new IllegalArgumentException("Training range fields differ from the exact version contract");
        }
        var columns = new java.util.ArrayList<String>();
        request.get("columns").forEach(node -> {
            if (!node.isTextual()) throw new IllegalArgumentException("Training column must be text");
            columns.add(node.textValue());
        });
        if (integer(request, "epoch") != 0) throw new IllegalArgumentException("Unknown training epoch");
        return new TrainingDatasetReadService.Range(text(request, "catalog"), text(request, "schema"),
                text(request, "name"), integer(request, "version"), text(request, "manifestSha256"),
                text(request, "split"), 0,
                text(request, "orderVersion"), integer(request, "start"), integer(request, "stop"), columns);
    }

    private static String text(JsonNode body, String name) {
        JsonNode value = body.get(name);
        if (!value.isTextual()) throw new IllegalArgumentException("Training range field must be text: " + name);
        return value.textValue();
    }

    private static long integer(JsonNode body, String name) {
        JsonNode value = body.get(name);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException("Training range field must be an integer: " + name);
        }
        return value.longValue();
    }

    /** Accepts a close intent without claiming physical Worker drain. */
    @DELETE
    @Path("/reads/{readId}")
    public Response close(@PathParam("readId") String readId, @Context ContainerRequestContext context) {
        if (!UUID.fromString(readId).toString().equals(readId)) {
            throw new IllegalArgumentException("Invalid training read identity");
        }
        var session = session(context);
        reads.close(session.tenantId(), readId, session.userIdentity().principal());
        return noStore(Response.noContent()).build();
    }

    private QuerySession session(ContainerRequestContext context) {
        Object property = context == null ? null : context.getProperty(AuthenticationFilter.USER_IDENTITY_PROPERTY);
        if (!(property instanceof UserIdentity user) || user.principal() == null || user.principal().isBlank()) {
            throw new AuthenticationRequiredException("Training Dataset requires an authenticated principal");
        }
        String tenant = tenants.requireActiveTenant(user);
        return new QuerySession(UUID.randomUUID().toString(), Map.of(), user, tenant,
                Optional.empty(), traces.capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static Key key(QuerySession session, String catalog, String schema, String name, long version) {
        return new Key(new TrainingDatasetId(session.tenantId(), catalog, schema, name), version);
    }

    static VersionMetadata metadata(TrainingDatasetStatementService.VersionDescription description) {
        return metadata(description, null);
    }

    static VersionMetadata metadata(TrainingDatasetStatementService.VersionDescription description,
            DatasetPhysicalRead physicalRead) {
        var version = description.version();
        var def = version.definition();
        var id = def.key().id();
        var published = version.published().orElse(null);
        var job = version.export().orElse(null);
        boolean reference = def.strategy() == TrainingDatasetReadStrategy.SNAPSHOT;
        return new VersionMetadata(id.catalogName(), id.schemaName(), id.datasetName(), def.key().version(),
                version.state().name(), job == null ? null : job.generation(),
                version.readManifestSha256().orElse(null), def.outputSchemaSha256(), def.columns(),
                published == null ? null : Map.of("all", published.rowCount()),
                reference ? null : TrainingDatasetLifecycleStore.ORDER_VERSION, reference ? null : 0,
                def.retentionUntil().toEpochMilli(), job == null ? null : job.jobId(),
                def.strategy().name(), reference ? "SNAPSHOT_SQL" : "MATERIALIZED_RANGE",
                description.sourceVersions(), description.arrowSchema().orElse(null), physicalRead,
                description.tensorColumns(), description.variableTensorColumns());
    }

    private static Response.ResponseBuilder noStore(Response.ResponseBuilder builder) {
        return builder.header("Cache-Control", "no-store").header("Referrer-Policy", "no-referrer");
    }
}
