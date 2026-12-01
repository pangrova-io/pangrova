package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.metadata.DatasetPage;
import org.pangrova.common.client.metadata.DatasetRangeRequest;
import org.pangrova.common.client.metadata.DatasetVersionId;
import org.pangrova.common.client.metadata.DatasetVersionStatus;
import org.pangrova.common.client.metadata.DatasetVersionStatus.ReadCapability;
import org.pangrova.common.client.metadata.DatasetVersionStatus.ReadStrategy;
import org.pangrova.common.client.metadata.DatasetVersionStatus.State;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.common.net.UriComponents;
import org.pangrova.transport.client.ResultCursor;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Function;

/** Exact logical Dataset metadata and explicitly admitted, bounded result reads on one REST client owner. */
public final class DatasetClient {
    private final DatasetTransport transport;
    private final ReadAccess reads;

    /** The REST owner owns result transport and exact admitting-origin query observation. */
    record ReadAccess(BiFunction<ResultEndpoint, Long, ResultCursor> open,
            BiFunction<String, EndpointSelector.Selection, QueryObservation.StatusReader> status) {}

    DatasetClient(DatasetTransport transport, ReadAccess reads) {
        this.transport = Objects.requireNonNull(transport);
        this.reads = Objects.requireNonNull(reads);
    }

    /** Returns one selected logical version, not a read lease or physical data grant. */
    public DatasetVersionStatus versionStatus(DatasetVersionId id) {
        return DatasetMetadataWire.version(transport.version(versionPath(id)), id);
    }

    /** Discovers one contiguous immutable prefix without acquiring a read lease or object location. */
    public DatasetPage nextPage(DatasetRangeRequest request) {
        Objects.requireNonNull(request, "Dataset range request");
        requireRetained(request.versionStatus());
        var page = DatasetMetadataWire.page(transport.page(DatasetMetadataWire.payload(request)), request);
        requireRetained(request.versionStatus());
        return page;
    }

    /** Opens exactly one already planned nonempty materialized page; close this cursor before its REST owner. */
    public DatasetReadCursor openRange(DatasetRangeRequest request, Duration timeout) {
        Objects.requireNonNull(request, "Dataset range request");
        return open(request.versionStatus(), request, request.columns(), "/v1/training-datasets/open-range",
                DatasetMetadataWire.payload(request), node -> DatasetReadWire.range(node, request), timeout);
    }

    /** Opens the full published logical projection without any ordinal, count or resume guarantee. */
    public DatasetReadCursor openSnapshot(DatasetVersionStatus status, Duration timeout) {
        Objects.requireNonNull(status, "Dataset version status");
        if (status.state() != State.PUBLISHED || status.readStrategy() != ReadStrategy.SNAPSHOT
                || status.readCapability() != ReadCapability.SNAPSHOT_SQL) {
            throw new IllegalArgumentException("Published logical snapshot Dataset metadata is required");
        }
        return open(status, null, status.columns(), versionPath(status.id()) + "/open-snapshot",
                Map.of("manifestSha256", status.manifestSha256()),
                node -> DatasetReadWire.snapshot(node, status), timeout);
    }

    private DatasetReadCursor open(DatasetVersionStatus status, DatasetRangeRequest range, List<String> columns,
            String path, Object payload, Function<JsonNode, DatasetReadWire.Opened> decoder, Duration timeout) {
        requireRetained(status);
        var observation = new QueryObservation(timeout);
        var origin = transport.current();
        // A single POST owns admission. An unknown or lost receipt must never be replayed.
        var node = DatasetReadWire.receipt(transport.open(origin, path, payload, observation));
        String readId = DatasetReadWire.readId(node);
        Runnable release = () -> transport.close(origin, readId);
        ResultCursor source = null;
        try {
            var opened = decoder.apply(node);
            Instant expires = Instant.ofEpochMilli(opened.expiresAtEpochMs());
            long now = System.currentTimeMillis();
            long remaining = Math.min(opened.expiresAtEpochMs() - now, observation.deadlineEpochMillis() - now);
            if (remaining <= 0) {
                throw DatasetReadWire.expired();
            }
            var admitted = observation.capped(Duration.ofMillis(remaining));
            source = reads.open().apply(opened.endpoint(), Math.min(opened.expiresAtEpochMs(),
                    admitted.deadlineEpochMillis()));
            return new DatasetReadCursor(status, range, readId, expires, columns, source, admitted,
                    reads.status().apply(readId, origin), release);
        } catch (RuntimeException | Error failure) {
            // A known canonical read ID is enough for exact close intent even if its other receipt fields fail.
            ResourceCloser.closeAll(failure, ResourceCloser.present(source, ResultCursor::close), release);
            throw failure;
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
