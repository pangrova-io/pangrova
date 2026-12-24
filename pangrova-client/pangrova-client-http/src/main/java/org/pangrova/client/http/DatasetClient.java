package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.common.client.exception.PangrovaClientException;
import org.pangrova.common.client.dataset.DatasetPage;
import org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint;
import org.pangrova.common.client.dataset.DatasetPhysicalMemberPage;
import org.pangrova.transport.client.ResultSchemaIdentity;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.dataset.DatasetVersionStatus;
import org.pangrova.common.enums.DatasetReadCapability;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.common.net.UriComponents;
import org.pangrova.transport.client.FlightResultFetcher;
import org.pangrova.transport.client.DetachableResultCursor;

import java.io.IOException;
import java.nio.channels.WritableByteChannel;
import java.time.Duration;
import org.pangrova.common.client.query.SubmitQueryResponse;
import java.time.Instant;
import java.util.Iterator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static org.pangrova.client.http.DatasetHistoryWire.requireHistoryExecution;

/** Exact logical Dataset metadata and explicitly admitted, bounded result reads on one REST client owner. */
public final class DatasetClient {
    private static final int MAX_HISTORY_STAGES = 500_000;
    private final DatasetTransport transport;
    private final ReadAccess reads;

    @FunctionalInterface
    interface IpcExporter {
        long export(ResultEndpoint endpoint, long deadlineEpochMs, WritableByteChannel output,
                List<String> columns, OptionalLong exactRows) throws IOException;
    }

    @FunctionalInterface
    interface OrderedIpcExporter {
        long export(ResultEndpoint endpoint, long deadlineEpochMs, WritableByteChannel output,
                List<String> wireColumns, LongConsumer positions) throws IOException;
    }

    @FunctionalInterface
    interface IpcSequenceFactory {
        FlightResultFetcher.IpcSequence open(WritableByteChannel output, List<String> columns) throws IOException;
    }

    @FunctionalInterface
    private interface AdmittedIpc {
        long export() throws IOException;
    }

    @FunctionalInterface
    interface DatasetStatusAccess {
        QueryObservation.StatusReader open(String readId, EndpointSelector.Selection origin, ResultEndpoint endpoint);
    }

    /** The REST owner owns result transport and exact admitting-origin query observation. */
    record ReadAccess(BiFunction<ResultEndpoint, Long, DetachableResultCursor> open,
            DatasetStatusAccess status,
            IpcExporter ipc, IpcSequenceFactory sequences, OrderedIpcExporter orderedIpc) {}

    private record Admission(String readId, ResultEndpoint endpoint, Instant expires, QueryObservation observation,
            QueryObservation.StatusReader status, Runnable release) {
        long deadlineEpochMillis() {
            return Math.min(expires.toEpochMilli(), observation.deadlineEpochMillis());
        }

        void checkActive() {
            if (!Instant.now().isBefore(expires)) {
                throw DatasetReadWire.expired();
            }
            observation.checkActive();
        }
    }

    DatasetClient(DatasetTransport transport, ReadAccess reads) {
        this.transport = Objects.requireNonNull(transport);
        this.reads = Objects.requireNonNull(reads);
    }

    /** One committed source identity. Discovering a newer commit never changes a frozen version. */
    public record HistorySource(String stream, String catalog, String schema, String table, long baseSnapshotId,
            String originalCommitExecutionId) {}

    /** Selects the current committed checkpoint of the tenant's stream for explicit enrollment. */
    public HistorySource retainedHistorySource(String stream) {
        return DatasetHistoryWire.source(transport.version(DatasetHistoryWire.sourcePath(stream)), stream);
    }

    /** Latest committed data batch and its accepted Lance base. The counters describe only this batch. */
    public record HistoryProgress(HistorySource source, long committedRows, long committedStages,
            long committedBytes, long baseVersion, long baseRowCount, Long mergedIntoVersion) {}

    public HistoryProgress retainedHistoryProgress(String stream) {
        var path = DatasetHistoryWire.sourcePath(stream) + "/progress";
        return DatasetHistoryWire.progress(transport.version(path), stream);
    }

    /** Inclusive committed batches in durable order. Empty first starts at the stream generation's first batch. */
    public List<HistorySource> retainedHistoryRange(String stream, Optional<String> firstExecutionId,
            String lastExecutionId, Duration timeout) {
        return retainedHistoryRange(stream, firstExecutionId, lastExecutionId, new QueryObservation(timeout));
    }

    private List<HistorySource> retainedHistoryRange(String stream, Optional<String> firstExecutionId,
            String lastExecutionId, QueryObservation budget) {
        var body = DatasetHistoryWire.rangeRequest(firstExecutionId, lastExecutionId);
        String path = DatasetHistoryWire.sourcePath(stream) + "/range";
        return DatasetHistoryWire.range(transport.physicalMembers(path, body, budget),
                stream, firstExecutionId, lastExecutionId);
    }

    /** The source selected at the journal lookup and its immutable, independently readable stages. */
    public record RealtimeHead(HistorySource source, RetainedHistory history) {}

    /**
     * Pins the latest committed event batch of the active stream in a caller-owned read version.
     * Omit source_snapshots from the definition. Use a fresh version for a later commit.
     */
    public RealtimeHead pinRealtimeHead(DatasetVersionId id, String stream,
            Map<String, ?> definition, Duration timeout) {
        var body = DatasetHistoryWire.headRequest(definition);
        var path = versionPath(id) + "/retained-history/head/" + DatasetHistoryWire.streamPath(stream);
        var result = transport.open(transport.current(), path, body, new QueryObservation(timeout));
        return DatasetHistoryWire.head(result, id, stream);
    }

    /** Original private publication. It grants no public snapshot, count or row-level paging. */
    public record RetainedHistory(DatasetVersionId id, String manifestSha256, List<String> columns,
            String outputSchemaSha256, long retentionUntilEpochMs, long baseSnapshotId) {
        public RetainedHistory {
            Objects.requireNonNull(id);
            columns = List.copyOf(columns);
            if (!DatasetHistoryWire.supportedBase(baseSnapshotId) || !Sha256Digests.isSha256Hex(manifestSha256)
                    || !Sha256Digests.isSha256Hex(outputSchemaSha256) || retentionUntilEpochMs <= 0 || columns.isEmpty()
                    || columns.stream().anyMatch(String::isBlank) || new HashSet<>(columns).size() != columns.size()) {
                throw new IllegalArgumentException("Invalid retained history publication");
            }
        }

        private String path() { return versionPath(id) + "/retained-history"; }
    }

    /** Enrolls the exact committed event source. An identical retry reopens the same private version. */
    public RetainedHistory enrollRetainedHistory(DatasetVersionId id, String executionId,
            Map<String, ?> definition, Duration timeout) {
        return enrollRetainedHistory(id, executionId, definition, new QueryObservation(timeout));
    }

    private RetainedHistory enrollRetainedHistory(DatasetVersionId id, String executionId,
            Map<String, ?> definition, QueryObservation budget) {
        var frozen = org.pangrova.common.json.JsonMapperFactory.shared().valueToTree(Map.copyOf(definition));
        long base = DatasetHistoryWire.enrollmentBase(frozen);
        var body = Map.of("originalCommitExecutionId", requireHistoryExecution(executionId), "definition", frozen);
        var result = transport.open(transport.current(), versionPath(id) + "/retained-history", body, budget);
        return DatasetHistoryWire.version(result, id, base);
    }

    public record HistoryBaseMerge(String executionId, long baseVersion, long publishedVersion, long rows) {}

    /** Explicitly merge the frozen source once. Never resubmit automatically after an uncertain outcome. */
    public HistoryBaseMerge mergeRetainedHistoryBase(RetainedHistory history, Duration timeout) {
        return DatasetHistoryWire.merge(transport.open(transport.current(), history.path() + "/merge-base",
                DatasetHistoryWire.mergeRequest(history), new QueryObservation(timeout)));
    }

    /** Submit one background operation and retain its owner receipt for PangrovaRestClient.resumeQuery. */
    public SubmitQueryResponse submitRetainedHistoryBaseMerge(RetainedHistory history, String idempotencyKey,
            Duration timeout) {
        return DatasetHistoryWire.submission(transport.submitMerge(history.path() + "/merge-base",
                DatasetHistoryWire.mergeRequest(history), idempotencyKey, new QueryObservation(timeout)));
    }

    /** Frozen PK and Bloom membership of one shard version. Compare versions only in the same shard scope. */
    public record HistoryIndexProgress(long baseVersion, String shardScopeSha256, long shardVersion,
            long writerEpoch, long indexedSstables, String physicalCohortSha256) {}

    /** Only commit a candidate together with the complete caller-owned IPC draft. Discard both on failure. */
    public record HistoryStageCandidate(DatasetPhysicalCheckpoint checkpoint, long rowCount,
            HistoryIndexProgress indexProgress) {}

    /** Streams one complete stage. Empty selects the first stage. A supplied checkpoint must be a stage start. */
    public HistoryStageCandidate exportHistoryStageArrowIpc(RetainedHistory history,
            Optional<DatasetPhysicalCheckpoint> from, WritableByteChannel output, Duration timeout) throws IOException {
        requireOutput(output);
        return readHistoryStage(history, from, new QueryObservation(timeout),
                (endpoint, deadline) -> reads.ipc().export(endpoint, deadline, output, history.columns(),
                        OptionalLong.empty()));
    }

    @FunctionalInterface
    private interface StageWriter {
        long append(ResultEndpoint endpoint, long deadline) throws IOException;
    }

    private HistoryStageCandidate readHistoryStage(RetainedHistory history, Optional<DatasetPhysicalCheckpoint> from,
            QueryObservation budget, StageWriter writer) throws IOException {
        var body = DatasetHistoryWire.stageRequest(history, from);
        var stage = new DatasetHistoryWire.Stage(history, from);
        var admission = admit(Instant.ofEpochMilli(history.retentionUntilEpochMs()), history.path() + "/open-stage",
                body, stage::decode, node -> node.path("read"), budget, this::closePhysicalRead);
        long rows = exportIpc(admission, () -> writer.append(admission.endpoint(), admission.deadlineEpochMillis()));
        return new HistoryStageCandidate(stage.completed(), rows, stage.indexProgress());
    }

    /** Returns the next sealed stage start, or empty only for an explicit end of the same physical plan. */
    public Optional<DatasetPhysicalCheckpoint> nextHistoryStage(RetainedHistory history,
            DatasetPhysicalCheckpoint completed, Duration timeout) {
        return nextHistoryStage(history, completed, new QueryObservation(timeout));
    }

    private Optional<DatasetPhysicalCheckpoint> nextHistoryStage(RetainedHistory history,
            DatasetPhysicalCheckpoint completed, QueryObservation budget) {
        if (!completed.exhausted() || completed.confirmedPosition() != -1) {
            throw new IllegalArgumentException("Expected a complete retained history stage");
        }
        if (System.currentTimeMillis() >= history.retentionUntilEpochMs()) throw DatasetReadWire.expired();
        var body = Map.of("manifestSha256", history.manifestSha256(), "checkpointToken", completed.token());
        var result = transport.open(transport.current(), history.path() + "/next-stage", body, budget);
        return DatasetHistoryWire.successor(result, history, completed);
    }

    /** A complete batch in the caller-owned IPC draft, in durable commit order. */
    public record HistoryBatchCandidate(HistorySource source, RetainedHistory history,
            int stageCount, long rowCount, DatasetPhysicalCheckpoint lastCheckpoint) {}

    /**
     * Streams every stage of an inclusive committed interval into a single IPC draft under one deadline.
     * Reserve consecutive versions starting at firstVersion and supply a definition without source selectors.
     * Publish the draft and returned receipts only together. On any failure discard the caller-owned draft.
     */
    public List<HistoryBatchCandidate> exportHistoryRangeArrowIpc(DatasetVersionId firstVersion, String stream,
            Optional<String> firstExecutionId, String lastExecutionId, Map<String, ?> definition,
            WritableByteChannel output, Duration timeout) throws IOException {
        requireOutput(output);
        var budget = new QueryObservation(timeout);
        var frozen = new DatasetHistoryWire.RangeDefinition(definition);
        var sources = retainedHistoryRange(stream, firstExecutionId, lastExecutionId, budget);
        if (firstVersion.version() > Long.MAX_VALUE - (sources.size() - 1)) {
            throw new IllegalArgumentException("History range exceeds available Dataset versions");
        }
        var batches = new java.util.ArrayList<HistoryBatchCandidate>();
        var manifests = new java.util.HashSet<String>();
        var initial = enrollBatch(firstVersion, sources.get(0), frozen, budget);
        try (var sequence = reads.sequences().open(output, initial.columns())) {
            for (var source : sources) {
                var id = new DatasetVersionId(firstVersion.catalog(), firstVersion.schema(), firstVersion.name(),
                        firstVersion.version() + batches.size());
                var history = batches.isEmpty() ? initial : enrollBatch(id, source, frozen, budget);
                if (!history.columns().equals(initial.columns())
                        || !history.outputSchemaSha256().equals(initial.outputSchemaSha256())
                        || !manifests.add(history.manifestSha256())) {
                    throw DatasetReadWire.invalid("Expected distinct history publications with the same schema");
                }
                batches.add(appendHistoryBatch(source, history, budget, sequence));
            }
            sequence.finish();
        }
        budget.checkActive();
        for (var batch : batches) {
            if (System.currentTimeMillis() >= batch.history().retentionUntilEpochMs()) throw DatasetReadWire.expired();
        }
        return List.copyOf(batches);
    }

    private RetainedHistory enrollBatch(DatasetVersionId id, HistorySource source,
            DatasetHistoryWire.RangeDefinition frozen, QueryObservation budget) {
        return enrollRetainedHistory(id, source.originalCommitExecutionId(), frozen.select(source), budget);
    }

    private HistoryBatchCandidate appendHistoryBatch(HistorySource source, RetainedHistory history,
            QueryObservation budget, FlightResultFetcher.IpcSequence sequence) throws IOException {
        if (source.baseSnapshotId() != history.baseSnapshotId()) {
            throw DatasetReadWire.invalid("History enrollment differs from its selected base snapshot");
        }
        var seen = new HashSet<String>();
        var start = Optional.<DatasetPhysicalCheckpoint>empty();
        long rows = 0;
        while (true) {
            if (seen.size() >= MAX_HISTORY_STAGES || start.isPresent() && seen.contains(start.get().memberId())) {
                throw DatasetReadWire.invalid("History traversal repeated a stage or exceeded its manifest bound");
            }
            var candidate = readHistoryStage(history, start, budget, sequence::appendStage);
            seen.add(candidate.checkpoint().memberId());
            rows = Math.addExact(rows, candidate.rowCount());
            start = nextHistoryStage(history, candidate.checkpoint(), budget);
            if (start.isEmpty()) {
                return new HistoryBatchCandidate(source, history, seen.size(), rows, candidate.checkpoint());
            }
        }
    }

    /** Returns one selected logical version, not a read lease or physical data grant. */
    public DatasetVersionStatus versionStatus(DatasetVersionId id) {
        return DatasetMetadataWire.version(transport.version(versionPath(id)), id);
    }

    /**
     * Returns the exact, independently reopenable Arrow schema stream of a retained, published zero-row
     * materialization. This is version metadata: it acquires no read lease and cannot read any row.
     * Nonempty results still require an explicit range.
     */
    public byte[] emptyArrowSchemaStream(DatasetVersionStatus status) {
        Objects.requireNonNull(status, "Dataset version status");
        if (status.state() != DatasetVersionState.PUBLISHED || status.readStrategy() != DatasetReadStrategy.MATERIALIZED
                || status.readCapability() != DatasetReadCapability.MATERIALIZED_RANGE
                || !Long.valueOf(0).equals(status.rowCount())) {
            throw new IllegalArgumentException("Only a published empty materialized Dataset has empty-result metadata");
        }
        requireRetained(status);
        byte[] stream = DatasetMetadataWire.emptySchema(transport.version(
                versionPath(status.id()) + "?includeArrowSchema=true"), status);
        requireRetained(status);
        return stream;
    }

    /** Discovers one contiguous immutable prefix without acquiring a read lease or object location. */
    public DatasetPage nextPage(DatasetRangeRequest request) {
        return nextPage(request, transport::page);
    }

    /**
     * Lazily plans contiguous immutable metadata pages under one overall deadline.
     * The single-consumer iterator retains only the next ordinal, opens no read
     * lease or result stream, and never plans a later page until requested.
     */
    public Iterator<DatasetPage> iteratePages(DatasetRangeRequest request, Duration timeout) {
        return iteratePages(request, new QueryObservation(timeout));
    }

    Iterator<DatasetPage> iteratePages(DatasetRangeRequest request, QueryObservation observation) {
        Objects.requireNonNull(request, "Dataset range request");
        Objects.requireNonNull(observation, "Query observation");
        return new Iterator<>() {
            private long position = request.start();

            @Override
            public boolean hasNext() {
                return position < request.stop();
            }

            @Override
            public DatasetPage next() {
                if (!hasNext()) {
                    throw new NoSuchElementException("Dataset range metadata pages exhausted");
                }
                observation.checkActive();
                var remaining = new DatasetRangeRequest(request.versionStatus(), position,
                        request.stop(), request.columns());
                var page = nextPage(remaining, observation);
                position = page.request().stop();
                return page;
            }
        };
    }

    DatasetPage nextPage(DatasetRangeRequest request, QueryObservation observation) {
        var page = nextPage(request, body -> transport.page(body, observation));
        // A completed HTTP segment does not include validation of the immutable page receipt.
        observation.checkActive();
        return page;
    }

    private DatasetPage nextPage(DatasetRangeRequest request, Function<Object, byte[]> plan) {
        Objects.requireNonNull(request, "Dataset range request");
        requireRetained(request.versionStatus());
        var page = DatasetMetadataWire.page(plan.apply(DatasetMetadataWire.payload(request)), request);
        requireRetained(request.versionStatus());
        return page;
    }

    /** Discovers bounded physical member starts without acquiring a data lease or advancing application state. */
    public DatasetPhysicalMemberPage physicalMembers(DatasetVersionStatus status,
            DatasetPhysicalMemberPage.Cursor after, int limit, Duration timeout) {
        requirePhysicalMembers(status, after, limit);
        return physicalMembers(status, after, limit, new QueryObservation(timeout));
    }

    /**
     * Lazily discovers physical members of one immutable plan under one overall deadline.
     * A null start begins discovery; a returned metadata continuation can resume it.
     * No call to hasNext admits a read or fetches a page; stopping the iterator needs no cleanup.
     */
    public Iterator<DatasetPhysicalMemberPage> iteratePhysicalMembers(DatasetVersionStatus status,
            DatasetPhysicalMemberPage.Cursor after, int limit, Duration timeout) {
        requirePhysicalMembers(status, after, limit);
        var observation = new QueryObservation(timeout);
        return new Iterator<>() {
            private DatasetPhysicalMemberPage.Cursor cursor = after;
            private boolean remaining = true;

            @Override
            public boolean hasNext() {
                return remaining;
            }

            @Override
            public DatasetPhysicalMemberPage next() {
                if (!remaining) {
                    throw new NoSuchElementException("Physical Dataset metadata pages exhausted");
                }
                requirePhysicalMembers(status, cursor, limit);
                var page = physicalMembers(status, cursor, limit, observation);
                cursor = page.next().orElse(null);
                remaining = cursor != null;
                return page;
            }
        };
    }

    private DatasetPhysicalMemberPage physicalMembers(DatasetVersionStatus status,
            DatasetPhysicalMemberPage.Cursor after, int limit, QueryObservation observation) {
        observation.checkActive();
        var body = new java.util.HashMap<String, Object>();
        body.put("manifestSha256", status.manifestSha256());
        body.put("after", after);
        body.put("limit", limit);
        var page = DatasetPhysicalWire.members(transport.physicalMembers(versionPath(status.id())
                + "/physical-members", body, observation), status, after, limit);
        observation.checkActive();
        requireRetained(status);
        return page;
    }

    private static void requirePhysicalMembers(DatasetVersionStatus status,
            DatasetPhysicalMemberPage.Cursor after, int limit) {
        requirePhysical(status, after == null ? null : after.planSha256());
        if (limit <= 0 || limit > DatasetPhysicalMemberPage.MAX_MEMBERS) {
            throw new IllegalArgumentException("Invalid physical member page limit");
        }
    }

    /** One exact retained Blob response. NULL has no extent or bytes; an empty value has zero extent. */
    public record RetainedBlobCell(String sourceManifestSha256, Long sizeBytes, String dataBase64) {
        /** Binary contents of the selected window. Every decoded array is caller-owned. */
        public Optional<byte[]> bytes() {
            return Optional.ofNullable(dataBase64).map(java.util.Base64.getDecoder()::decode);
        }
    }

    /** Reads one explicitly bounded window of the original retained Dataset snapshot. */
    public RetainedBlobCell readBlobWindow(DatasetVersionStatus status,
            org.pangrova.common.client.dataset.DatasetBlobWindow window, Duration timeout) {
        requireSnapshot(status);
        requireRetained(status);
        Objects.requireNonNull(window);
        if (status.sourceVersions().size() != 1 || !status.columns().contains(window.column())) {
            throw new IllegalArgumentException("Blob window requires one retained source and a projected column");
        }
        var observation = new QueryObservation(timeout);
        observation.checkActive();
        var request = Map.of("manifestSha256", status.manifestSha256(), "column", window.column(),
                "rowId", window.rowId(), "offset", window.offset(), "length", window.length());
        var response = transport.blobWindow(versionPath(status.id()) + "/blob-window",
                request, observation, DatasetBlobWire.responseLimit(window));
        var cell = DatasetBlobWire.read(response, status.manifestSha256(), window);
        observation.checkActive();
        requireRetained(status);
        return cell;
    }

    /**
     * Opens a single retained Blob row directly from the qualified Worker. The first two columns are
     * SHA-256 bytes for the Dataset and source manifests, then nullable size and raw binary. The caller
     * must reach successful completion before relying on the result; closing early requests cleanup.
     */
    public DatasetReadCursor openBlobFlight(DatasetVersionStatus status,
            org.pangrova.common.client.dataset.DatasetBlobWindow window, Duration timeout) {
        requireSnapshot(status);
        requireRetained(status);
        Objects.requireNonNull(window);
        if (status.sourceVersions().size() != 1 || !status.columns().contains(window.column())) {
            throw new IllegalArgumentException("Blob Flight requires one retained source and a projected column");
        }
        var request = Map.of("manifestSha256", status.manifestSha256(), "column", window.column(),
                "rowId", window.rowId(), "offset", window.offset(), "length", window.length());
        var cursor = open(status, null, List.of("manifest_sha256", "source_manifest_sha256", "size_bytes", "data"),
                versionPath(status.id()) + "/blob-flight", request, node -> DatasetReadWire.snapshot(node, status),
                new QueryObservation(timeout));
        try {
            DatasetBlobWire.requireFlightSchema(cursor.columns());
            return cursor;
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, cursor::close);
            throw failure;
        }
    }

    /** Immutable binary result returned only after the exact one-row Worker stream reached committed EOF. */
    public record RetainedBlobFlightCell(String sourceManifestSha256, Long sizeBytes, byte[] data) {
        public RetainedBlobFlightCell {
            data = data == null ? null : data.clone();
        }

        @Override
        public byte[] data() { return data == null ? null : data.clone(); }
    }

    /** Reads one bounded Blob window after original Flight EOF, close acceptance and physical drain. */
    public RetainedBlobFlightCell readBlobWindowFlight(DatasetVersionStatus status,
            org.pangrova.common.client.dataset.DatasetBlobWindow window, Duration timeout) {
        try (var cursor = openBlobFlight(status, window, timeout)) {
            if (!cursor.next()) throw DatasetReadWire.invalid("Retained Blob Flight returned no result row");
            var cell = DatasetBlobWire.binary(cursor.value(0), cursor.value(1), cursor.value(2), cursor.value(3),
                    status.manifestSha256(), window);
            if (cursor.next() || cursor.completion().isEmpty()) {
                throw DatasetReadWire.invalid("Retained Blob Flight requires one committed result row");
            }
            // EOF accepted a close intent, not a physical Worker retirement.
            cursor.requireDrained();
            return cell;
        }
    }

    /** The application owns an uncommitted draft; never publish rows before a successful candidate return. */
    public interface PhysicalPageDraft {
        void schema(List<ColumnDescriptor> projection, ResultSchemaIdentity identity);
        void append(Object[] projectedRow);
    }

    public record PhysicalPageCandidate(DatasetPhysicalCheckpoint checkpoint, long rowCount) {}

    /** Streams a bounded Native Flight page into a caller-owned draft. On any failure discard the draft.
     * The caller must commit the returned candidate checkpoint and the draft together; this never commits either. */
    public PhysicalPageCandidate readPhysicalPage(DatasetVersionStatus status, DatasetPhysicalCheckpoint checkpoint,
            List<String> columns, int maxRows, PhysicalPageDraft draft, Duration timeout) {
        Objects.requireNonNull(draft);
        var projection = List.copyOf(columns);
        var positions = new PhysicalPositions(checkpoint, maxRows);
        var wireColumns = physicalColumns(projection);
        var admission = admitPhysical(status, checkpoint, projection, maxRows, timeout);
        try (var cursor = openCursor(status, null, wireColumns, admission)) {
            var leading = cursor.columns().get(0);
            if (leading.sqlType() != java.sql.Types.BIGINT || leading.allowsNull()) {
                throw DatasetReadWire.invalid("Physical Dataset locator must be its original required BIGINT");
            }
            ResultSchemaIdentity applicationSchema;
            try {
                applicationSchema = cursor.schemaIdentity()
                        .projectOrderedResultWithoutLeadingField(DatasetPhysicalWire.POSITION);
            } catch (IllegalArgumentException invalidSchema) {
                throw DatasetReadWire.invalid(invalidSchema.getMessage());
            }
            draft.schema(cursor.columns().subList(1, cursor.columns().size()), applicationSchema);
            while (cursor.next()) {
                var locator = cursor.value(0);
                if (!(locator instanceof Long row)) {
                    throw DatasetReadWire.invalid("Physical Dataset locator is missing");
                }
                positions.accept(row);
                Object[] values = new Object[projection.size()];
                for (int i = 0; i < values.length; i++) values[i] = cursor.value(i + 1);
                draft.append(values);
            }
            if (cursor.completion().isEmpty()) {
                throw DatasetReadWire.invalid("Physical Dataset read lacks confirmed terminal close intent");
            }
        }
        return positions.candidate();
    }

    /** Exports one physical member page without its internal position vector. The caller owns the draft. */
    public PhysicalPageCandidate exportPhysicalPageArrowIpc(DatasetVersionStatus status,
            DatasetPhysicalCheckpoint checkpoint, List<String> columns, int maxRows,
            WritableByteChannel output, Duration timeout) throws IOException {
        requireOutput(output);
        var projection = List.copyOf(columns);
        var positions = new PhysicalPositions(checkpoint, maxRows);
        var wireColumns = physicalColumns(projection);
        var admission = admitPhysical(status, checkpoint, projection, maxRows, timeout);
        long rows = exportIpc(admission, () -> reads.orderedIpc().export(admission.endpoint(),
                admission.deadlineEpochMillis(), output, wireColumns, positions));
        var candidate = positions.candidate();
        if (candidate.rowCount() != rows) {
            throw DatasetReadWire.invalid("Physical Dataset positions differ from the exported page");
        }
        return candidate;
    }

    private static List<String> physicalColumns(List<String> projection) {
        var wireColumns = new java.util.ArrayList<String>();
        wireColumns.add(DatasetPhysicalWire.POSITION);
        wireColumns.addAll(projection);
        return List.copyOf(wireColumns);
    }

    private Admission admitPhysical(DatasetVersionStatus status, DatasetPhysicalCheckpoint checkpoint,
            List<String> columns, int maxRows, Duration timeout) {
        requirePhysical(status, checkpoint.planSha256());
        if (checkpoint.exhausted() || maxRows <= 0 || maxRows > status.physicalRead().maxPageRows()
                || columns.isEmpty() || new java.util.HashSet<>(columns).size() != columns.size()
                || !status.columns().containsAll(columns) || columns.contains(DatasetPhysicalWire.POSITION)) {
            throw new IllegalArgumentException("Invalid physical Dataset page projection or bound");
        }
        var body = Map.of("manifestSha256", status.manifestSha256(), "checkpointToken", checkpoint.token(),
                "maxRows", maxRows, "columns", columns);
        return admit(status, versionPath(status.id()) + "/physical-page", body,
                node -> DatasetPhysicalWire.page(node, status, checkpoint, columns, maxRows),
                node -> node.path("read"), new QueryObservation(timeout), this::closePhysicalRead);
    }

    private static final class PhysicalPositions implements LongConsumer {
        private final DatasetPhysicalCheckpoint original;
        private final int maxRows;
        private long position;
        private int count;

        private PhysicalPositions(DatasetPhysicalCheckpoint original, int maxRows) {
            this.original = Objects.requireNonNull(original);
            this.maxRows = maxRows;
            position = original.confirmedPosition();
        }

        @Override
        public void accept(long row) {
            if (row < 0 || row <= position || count >= maxRows) {
                throw DatasetReadWire.invalid("Physical Dataset positions must strictly advance within the page");
            }
            count++;
            position = row;
        }

        private PhysicalPageCandidate candidate() {
            return new PhysicalPageCandidate(new DatasetPhysicalCheckpoint(original.planSha256(),
                    original.memberId(), position, count < maxRows), count);
        }
    }

    private static void requirePhysical(DatasetVersionStatus status, String plan) {
        requireSnapshot(status);
        requireRetained(status);
        if (status.physicalRead() == null || (status.physicalRead().planSha256() != null && plan != null
                && !status.physicalRead().planSha256().equals(plan))) {
            throw new IllegalArgumentException("Dataset version has no matching qualified physical read contract");
        }
    }

    /** Opens exactly one already planned nonempty materialized page; close this cursor before its REST owner. */
    public DatasetReadCursor openRange(DatasetRangeRequest request, Duration timeout) {
        return openRange(request, new QueryObservation(timeout));
    }

    DatasetReadCursor openRange(DatasetRangeRequest request, QueryObservation observation) {
        Objects.requireNonNull(request, "Dataset range request");
        return open(request.versionStatus(), request, request.columns(), "/v1/training-datasets/open-range",
                DatasetMetadataWire.payload(request), node -> DatasetReadWire.range(node, request), observation);
    }

    /**
     * Streams a complete logical range through sequential immutable pages under one deadline.
     * The caller owns its consumed ordinal/checkpoint and must close before closing this REST owner.
     */
    public DatasetLogicalRangeCursor openLogicalRange(DatasetRangeRequest request, Duration timeout) {
        return new DatasetLogicalRangeCursor(this, request, new QueryObservation(timeout));
    }

    /**
     * Streams one already planned materialized page as native Arrow IPC to a caller-owned draft.
     * Only a successful return confirms exact projection/cardinality, terminal FINISHED and accepted close intent.
     * The caller publishes or discards the draft; this method never closes its output channel.
     */
    public long exportRangeArrowIpc(DatasetRangeRequest request, WritableByteChannel output, Duration timeout)
            throws IOException {
        Objects.requireNonNull(request, "Dataset range request");
        requireOutput(output);
        return exportPlannedRange(request, output, new QueryObservation(timeout));
    }

    /**
     * Plans and exports one contiguous prefix under one deadline, without opening a later page.
     * The returned page identifies the complete IPC draft after FINISHED and accepted close.
     * The caller owns its output, publication and application checkpoint.
     */
    public DatasetPage exportNextPageArrowIpc(DatasetRangeRequest remaining, WritableByteChannel output,
            Duration timeout) throws IOException {
        Objects.requireNonNull(remaining, "Remaining Dataset range");
        requireOutput(output);
        var observation = new QueryObservation(timeout);
        var page = nextPage(remaining, observation);
        var request = page.request();
        long rows = exportPlannedRange(request, output, observation);
        if (rows != request.stop() - request.start()) {
            throw DatasetReadWire.invalid("Dataset page export differs from the selected ordinal range");
        }
        observation.checkActive();
        return page;
    }

    private long exportPlannedRange(DatasetRangeRequest request, WritableByteChannel output,
            QueryObservation observation) throws IOException {
        var admission = admitRange(request, observation);
        return exportIpc(admission, () -> reads.ipc().export(admission.endpoint(), admission.deadlineEpochMillis(),
                output, request.columns(), OptionalLong.of(request.stop() - request.start())));
    }

    /**
     * Streams one complete logical ordered range into a single native Arrow IPC draft.
     * Each exact page reaches FINISHED and accepted close before the next plan. The caller owns publication
     * and any application checkpoint, and the output remains open.
     */
    public long exportLogicalRangeArrowIpc(DatasetRangeRequest request, WritableByteChannel output, Duration timeout)
            throws IOException {
        Objects.requireNonNull(request, "Dataset range request");
        requireOutput(output);
        var observation = new QueryObservation(timeout);
        var pages = iteratePages(request, observation);
        long position = request.start();
        try (var sequence = reads.sequences().open(output, request.columns())) {
            while (pages.hasNext()) {
                var page = pages.next().request();
                if (page.start() != position) {
                    throw DatasetReadWire.invalid("Dataset export page differs from its completed ordinal");
                }
                var admission = admitRange(page, observation);
                exportIpc(admission, () -> sequence.append(admission.endpoint(), admission.deadlineEpochMillis(),
                        page.stop() - page.start()));
                position = page.stop();
            }
            sequence.finish();
        }
        observation.checkActive();
        return position - request.start();
    }

    private Admission admitRange(DatasetRangeRequest request, QueryObservation observation) {
        return admit(request.versionStatus(), "/v1/training-datasets/open-range",
                DatasetMetadataWire.payload(request), node -> DatasetReadWire.range(node, request), observation);
    }

    /**
     * Streams the complete published snapshot projection as native Arrow IPC to a caller-owned draft.
     * The return value is only observed rows after FINISHED and accepted close, not a stable cardinality or ordinal.
     */
    public long exportSnapshotArrowIpc(DatasetVersionStatus status, WritableByteChannel output, Duration timeout)
            throws IOException {
        requireSnapshot(status);
        requireOutput(output);
        var admission = admit(status, versionPath(status.id()) + "/open-snapshot",
                Map.of("manifestSha256", status.manifestSha256()), node -> DatasetReadWire.snapshot(node, status),
                new QueryObservation(timeout));
        return exportIpc(admission, () -> reads.ipc().export(admission.endpoint(), admission.deadlineEpochMillis(),
                output, status.columns(), OptionalLong.empty()));
    }

    private static void requireOutput(WritableByteChannel output) throws IOException {
        Objects.requireNonNull(output, "Arrow IPC output");
        if (!output.isOpen()) {
            throw new IOException("Arrow IPC output is closed");
        }
    }

    private long exportIpc(Admission admission, AdmittedIpc read) throws IOException {
        long rows;
        try {
            rows = read.export();
            admission.checkActive();
            var status = admission.observation().awaitStatus(admission.status(), QueryWaitTarget.TERMINAL);
            if (status.lifecycleState() != QueryLifecycleState.FINISHED) {
                throw new PangrovaClientException("DATASET_READ_FAILED", "Dataset read did not finish successfully");
            }
            admission.checkActive();
        } catch (IOException | RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, admission.release());
            throw failure;
        }
        admission.release().run();
        admission.checkActive();
        return rows;
    }

    /** Opens the full published logical projection without any ordinal, count or resume guarantee. */
    public DatasetReadCursor openSnapshot(DatasetVersionStatus status, Duration timeout) {
        requireSnapshot(status);
        return open(status, null, status.columns(), versionPath(status.id()) + "/open-snapshot",
                Map.of("manifestSha256", status.manifestSha256()),
                node -> DatasetReadWire.snapshot(node, status), new QueryObservation(timeout));
    }

    private static void requireSnapshot(DatasetVersionStatus status) {
        Objects.requireNonNull(status, "Dataset version status");
        if (status.state() != DatasetVersionState.PUBLISHED || status.readStrategy() != DatasetReadStrategy.SNAPSHOT
                || status.readCapability() != DatasetReadCapability.SNAPSHOT_SQL) {
            throw new IllegalArgumentException("Published logical snapshot Dataset metadata is required");
        }
    }

    private DatasetReadCursor open(DatasetVersionStatus status, DatasetRangeRequest range, List<String> columns,
            String path, Object payload, Function<JsonNode, DatasetReadWire.Opened> decoder,
            QueryObservation observation) {
        var admission = admit(status, path, payload, decoder, observation);
        return openCursor(status, range, columns, admission);
    }

    private DatasetReadCursor openCursor(DatasetVersionStatus status, DatasetRangeRequest range,
            List<String> columns, Admission admission) {
        DetachableResultCursor source = null;
        try {
            source = reads.open().apply(admission.endpoint(), admission.deadlineEpochMillis());
            return new DatasetReadCursor(status, range, admission.readId(), admission.expires(), columns, source,
                    admission.observation(), admission.status(), admission.release());
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, ResourceCloser.present(source, DetachableResultCursor::close),
                    admission.release());
            throw failure;
        }
    }

    private Admission admit(DatasetVersionStatus status, String path, Object payload,
            Function<JsonNode, DatasetReadWire.Opened> decoder, QueryObservation observation) {
        return admit(status, path, payload, decoder, Function.identity(), observation, transport::close);
    }

    private Admission admit(DatasetVersionStatus status, String path, Object payload,
            Function<JsonNode, DatasetReadWire.Opened> decoder, Function<JsonNode, JsonNode> identity,
            QueryObservation observation, BiConsumer<EndpointSelector.Selection, String> closeRead) {
        return admit(status.retentionUntil(), path, payload, decoder, identity, observation, closeRead);
    }

    private Admission admit(Instant retainedUntil, String path, Object payload,
            Function<JsonNode, DatasetReadWire.Opened> decoder, Function<JsonNode, JsonNode> identity,
            QueryObservation observation, BiConsumer<EndpointSelector.Selection, String> closeRead) {
        if (!Instant.now().isBefore(retainedUntil)) throw DatasetReadWire.expired();
        var origin = transport.current();
        // A single POST owns admission. An unknown or lost receipt must never be replayed.
        var node = DatasetReadWire.receipt(transport.open(origin, path, payload, observation));
        String readId = DatasetReadWire.readId(identity.apply(node));
        Runnable release = () -> closeRead.accept(origin, readId);
        try {
            var opened = decoder.apply(node);
            Instant expires = Instant.ofEpochMilli(opened.expiresAtEpochMs());
            long now = System.currentTimeMillis();
            long remaining = Math.min(opened.expiresAtEpochMs() - now, observation.deadlineEpochMillis() - now);
            if (remaining <= 0) {
                throw DatasetReadWire.expired();
            }
            var admitted = observation.capped(Duration.ofMillis(remaining));
            return new Admission(readId, opened.endpoint(), expires, admitted,
                    reads.status().open(readId, origin, opened.endpoint()), release);
        } catch (RuntimeException | Error failure) {
            // A known canonical read ID is enough for exact close intent even if its other receipt fields fail.
            ResourceCloser.closeAll(failure, release);
            throw failure;
        }
    }

    private void closePhysicalRead(EndpointSelector.Selection origin, String readId) {
        // An interrupted draft still owns the exact read. Do not let the existing
        // interrupt cancel its one bounded cleanup exchange before it reaches the owner.
        boolean interrupted = Thread.interrupted();
        try {
            transport.close(origin, readId);
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private static String versionPath(DatasetVersionId id) {
        Objects.requireNonNull(id, "Dataset version ID");
        return "/v1/training-datasets/" + UriComponents.encode(id.catalog()) + "/"
                + UriComponents.encode(id.schema()) + "/" + UriComponents.encode(id.name())
                + "/versions/" + id.version();
    }

    private static void requireRetained(DatasetVersionStatus status) {
        if (!Instant.now().isBefore(status.retentionUntil())) {
            throw DatasetReadWire.expired();
        }
    }
}
