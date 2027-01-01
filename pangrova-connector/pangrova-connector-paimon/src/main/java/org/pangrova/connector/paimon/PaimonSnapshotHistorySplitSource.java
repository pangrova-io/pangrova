package org.pangrova.connector.paimon;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.source.CanonicalConnectorSplit;

/** Enumerates accepted history under the caller's existing, draining query owner. */
final class PaimonSnapshotHistorySplitSource implements ConnectorSplitSource {
    private final ConnectorSession session;
    private final PaimonServingCatalog host;
    private final SourceTableKey table;
    private final PaimonServingCatalog.Selected upper;
    private final ConnectorQueryAuthority authority;
    private final Function<PaimonRetainedPublication, SnapshotPinOwner> pin;
    private final SplitPlanningBudget budget;
    private long after;
    private int payloadBytes;
    private boolean closed;

    PaimonSnapshotHistorySplitSource(ConnectorSession session, PaimonServingCatalog host,
            SourceTableKey table, PaimonServingCatalog.Selected upper, ConnectorQueryAuthority authority,
            Function<PaimonRetainedPublication, SnapshotPinOwner> pin, SplitPlanningBudget budget) {
        this.session = Objects.requireNonNull(session);
        this.host = Objects.requireNonNull(host);
        this.table = Objects.requireNonNull(table);
        this.upper = Objects.requireNonNull(upper);
        this.authority = Objects.requireNonNull(authority);
        this.pin = Objects.requireNonNull(pin);
        this.budget = Objects.requireNonNull(budget);
        budget.check(upper.publication().snapshot());
    }

    @Override public synchronized List<ConnectorSplit> getNextBatch(int maxSize) {
        if (maxSize <= 0) throw new IllegalArgumentException("Paimon history batch size must be positive");
        if (isFinished()) return List.of();
        var boundary = upper.publication();
        int width = (int) Math.min(Math.min(maxSize, PaimonServingCatalog.MAX_HISTORY_PAGE),
                boundary.snapshot() - after);
        int reserved = 0;
        int nextPayloadBytes = payloadBytes;
        try (var operation = authority.enterOperation()) {
            checkpoint();
            var publications = host.historyPage(session, table, boundary, after, width);
            checkpoint();
            if (publications.size() != width) throw new IllegalStateException("Incomplete Paimon history split page");
            var splits = new ArrayList<ConnectorSplit>(width);
            for (int ordinal = 0; ordinal < width; ordinal++) {
                var publication = publications.get(ordinal);
                if ((!publication.root().equals(boundary.root())
                        && !boundary.root().followsOriginal(publication.root()))
                        || publication.snapshot() != after + ordinal + 1
                        || (publication.snapshot() == boundary.snapshot() && !publication.equals(boundary))) {
                    throw new IllegalStateException("Paimon history differs from its frozen split boundary");
                }
                var owner = pin.apply(publication);
                var accepted = host.acceptedRequest(session, publication, owner);
                if (!publication.equals(accepted.accepted())) {
                    throw new IllegalStateException("Paimon history task receipt changed after admission");
                }
                var split = PaimonAcceptedSnapshot.metadataSplit(accepted, upper.declaration());
                nextPayloadBytes = Math.addExact(nextPayloadBytes, Math.toIntExact(split.getLength()));
                if (nextPayloadBytes > PaimonCatalogProposal.MAX_WIRE_BYTES) {
                    throw new IllegalStateException("Paimon history exceeds its bounded Native task inventory");
                }
                int size = split.getSerializedSize();
                int granted = budget.encodedMetadata().reserve(size);
                reserved = Math.addExact(reserved, granted);
                if (granted != size) throw new IllegalStateException("Paimon history exceeds its stage byte grant");
                host.validate(session, publication, owner);
                checkpoint();
                splits.add((CanonicalConnectorSplit) () -> split);
            }
            var result = List.copyOf(splits);
            payloadBytes = nextPayloadBytes;
            after += width;
            return result;
        } catch (RuntimeException | Error failure) {
            closed = true;
            budget.encodedMetadata().refund(reserved);
            throw failure;
        }
    }

    private void checkpoint() {
        budget.check(after);
        if (authority.isClosed()) throw new IllegalStateException("Paimon history query is no longer admitted");
    }

    @Override public synchronized boolean isFinished() {
        return closed || after == upper.publication().snapshot();
    }

    @Override public synchronized void close() {
        // The query owner releases its publication holds after dispatched tasks drain.
        closed = true;
    }
}
