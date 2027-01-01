package org.pangrova.connector.lance;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import java.security.MessageDigest;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import org.pangrova.connector.lance.enums.RowCountAuthority;

/** Retains at most 256 descriptors; network enumeration never runs under a Java monitor. */
final class LancePartitionSplitSource implements ConnectorSplitSource {
    private final LanceTableHandle table;
    private final ConnectorSession session;
    private final org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot;
    private final Optional<NativeDatasetControlPlane> control;
    private final SplitPlanningBudget budget;
    private final Optional<NativeDatasetControlPlane.RetainedPartitionCursor> retainedCursor;
    private final long expectedWorkUnits;
    private final boolean extent;
    private final boolean servingOrdinary;
    private final AtomicBoolean fetching = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile boolean finished;
    private volatile boolean failed;
    private OptionalLong after = OptionalLong.empty();
    private NativeDatasetScanPage firstPage;
    private byte[] catalogIdentity;
    private long totalPartitions;
    private long enumeratedPartitions;
    private long enumeratedRows;
    private RowCountAuthority rowCountAuthority;


    LancePartitionSplitSource(LanceTableHandle table, ConnectorSession session,
            Optional<NativeDatasetControlPlane> control,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot) {
        this(table, session, control, snapshot, null, -1);
    }

    LancePartitionSplitSource(LanceSnapshotResolver.Selection selection, ConnectorSession session,
            Optional<NativeDatasetControlPlane> control, SplitPlanningBudget budget) {
        this(selection.table(), session, control, selection.publication().orElse(null), budget,
                selection.workUnits(), selection.firstPage().orElse(null), Optional.empty(), selection.extent(), selection.servingOrdinary());
    }

    LancePartitionSplitSource(LanceSnapshotResolver.Selection selection, ConnectorSession session,
            NativeDatasetControlPlane.RetainedPartitionCursor cursor, SplitPlanningBudget budget) {
        this(selection.table(), session, Optional.empty(), selection.publication().orElseThrow(), budget,
                selection.workUnits(), selection.firstPage().orElseThrow(), Optional.of(cursor), selection.extent(), false);
    }

    LancePartitionSplitSource(LanceTableHandle table, ConnectorSession session,
            Optional<NativeDatasetControlPlane> control,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot, SplitPlanningBudget budget,
            long expectedWorkUnits) {
        this(table, session, control, snapshot, budget, expectedWorkUnits, null, Optional.empty(), false, false);
    }

    private LancePartitionSplitSource(LanceTableHandle table, ConnectorSession session,
            Optional<NativeDatasetControlPlane> control,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot, SplitPlanningBudget budget,
            long expectedWorkUnits, NativeDatasetScanPage firstPage,
            Optional<NativeDatasetControlPlane.RetainedPartitionCursor> retainedCursor, boolean extent, boolean servingOrdinary) {
        this.table = table;
        this.snapshot = snapshot;
        this.budget = budget == null ? SplitPlanningBudget.standard() : budget;
        this.expectedWorkUnits = expectedWorkUnits;
        this.extent = extent;
        this.servingOrdinary = servingOrdinary;
        this.firstPage = firstPage;
        if ((table.version() == 0) != (snapshot == null) || (table.version() == 0 && table.rowCount() != 0)) {
            throw new IllegalArgumentException("Scan membership is required");
        }
        this.session = session;
        this.control = control;
        this.retainedCursor = retainedCursor;
        finished = table.version() == 0;
        if (!finished && control.isEmpty() && retainedCursor.isEmpty()) {
            throw new IllegalStateException("Lance scan requires Native dataset control");
        }
    }

    @Override public List<ConnectorSplit> getNextBatch(int maxSize) {
        if (maxSize <= 0) throw new IllegalArgumentException("maxSize must be positive");
        if (closed.get() || finished) return List.of();
        if (!fetching.compareAndSet(false, true)) throw new IllegalStateException("Concurrent split enumeration");
        try {
            // Recheck under the single-fetch owner: another fetch may have finished between the fast
            // check above and this CAS (including a terminal failure that must not be retried).
            if (closed.get() || finished) return List.of();
            if (failed) throw new IllegalStateException("Lance split enumeration previously failed");
            int limit = Math.min(maxSize, 256);
            budget.check(enumeratedPartitions);
            limit = (int) Math.min(limit, budget.remainingSplits() - enumeratedPartitions + 1);
            // The resolver's one-descriptor probe is already the first page
            // of this accepted snapshot. Consume it under the same source
            // cursor, current budget and identity checks as every other page.
            var page = firstPage;
            if (page == null) {
                if (retainedCursor.isPresent()) {
                    page = retainedCursor.orElseThrow().page(after, limit, budget);
                } else if (extent) {
                    page = control.orElseThrow().scanOriginalExtentPartitions(session,
                            new org.pangrova.connector.api.metadata.SourceTableKey(table.tenantId(), table.table()),
                            snapshot, after, limit, budget);
                } else if (servingOrdinary) {
                    page = control.orElseThrow().scanOrdinaryPartitions(session,
                            new org.pangrova.connector.api.metadata.SourceTableKey(table.tenantId(), table.table()),
                            snapshot, after, limit, budget);
                } else {
                    page = control.orElseThrow().scanPartitions(session, snapshot, after, limit, budget);
                }
            }
            Progress progress = validate(page, limit);
            budget.check(page.totalPartitions());
            var catalogBinding = page.serializedCatalogBinding();
            var manifestSha256 = page.manifestSha256();
            var splits = page.partitions().stream().<ConnectorSplit>map(partition -> new LanceDataSplit(
                    table, partition, catalogBinding, manifestSha256, snapshot, extent)).toList();
            if (closed.get()) return List.of();
            budget.check(progress.partitions());
            // Publish cursor state only after the complete page and all returned descriptors are validated.
            if (catalogIdentity == null) {
                catalogIdentity = page.serializedCatalogBinding();
                totalPartitions = page.totalPartitions();
            }
            firstPage = null;
            enumeratedPartitions = progress.partitions();
            enumeratedRows = progress.rows();
            rowCountAuthority = progress.rowCountAuthority();
            after = page.nextAfter();
            finished = after.isEmpty();
            return splits;
        } catch (RuntimeException | Error failure) {
            failed = true;
            throw failure;
        } finally {
            fetching.set(false);
        }
    }

    private record Progress(long partitions, long rows, RowCountAuthority rowCountAuthority) {}

    private Progress validate(NativeDatasetScanPage page, int limit) {
        requireIdentity(page, limit);
        var countAuthority = requireRowCountAuthority(page);
        long rows = validateCursorAndRows(page, countAuthority);
        long partitions = Math.addExact(enumeratedPartitions, page.partitions().size());
        requireCoverage(page, partitions, rows, countAuthority);
        return new Progress(partitions, rows, countAuthority);
    }

    private void requireIdentity(NativeDatasetScanPage page, int limit) {
        if (!MessageDigest.isEqual(page.manifestSha256(), snapshot.manifestSha256())
                || page.version() != table.version()
                || !MessageDigest.isEqual(page.schemaFingerprint(), table.schemaFence())) {
            throw new IllegalArgumentException("Scan page differs from the pinned table version/schema");
        }
        if (expectedWorkUnits >= 0 && expectedWorkUnits != page.totalPartitions()) {
            throw new IllegalArgumentException("Manifest partition count differs from the bound source observation");
        }
        if (catalogIdentity != null && (totalPartitions != page.totalPartitions()
                || !MessageDigest.isEqual(catalogIdentity, page.serializedCatalogBinding()))) {
            throw new IllegalArgumentException("Manifest identity changed between scan pages");
        }
        if (page.partitions().size() > limit) {
            throw new IllegalArgumentException("Scan page exceeds requested descriptor bound");
        }
    }

    private RowCountAuthority requireRowCountAuthority(NativeDatasetScanPage page) {
        var selected = rowCountAuthority;
        for (var partition : page.partitions()) {
            var actual = partition.visibleRows().isPresent()
                    ? RowCountAuthority.VISIBLE : RowCountAuthority.PHYSICAL_ONLY;
            if (selected != null && selected != actual) {
                throw new IllegalArgumentException("Manifest visibility evidence changed between partitions");
            }
            selected = actual;
        }
        return selected;
    }

    private long validateCursorAndRows(NativeDatasetScanPage page, RowCountAuthority authority) {
        long previous = after.orElse(-1);
        long rows = enumeratedRows;
        for (var partition : page.partitions()) {
            if (partition.id() <= previous) throw new IllegalArgumentException("Scan partition cursor did not advance");
            previous = partition.id();
            // Without explicit visibility evidence retain the original conservative physical-count check.
            // A visibility-qualified page instead checks the exact accepted logical count, while all
            // emitted physical splits retain the original physical row bounds.
            long counted = authority == RowCountAuthority.VISIBLE
                    ? partition.visibleRows().orElseThrow() : partition.physicalRows();
            if (counted > table.rowCount() - rows) {
                throw new IllegalArgumentException(authority == RowCountAuthority.VISIBLE
                        ? "Scan pages exceed accepted visible row count"
                        : "Scan pages exceed accepted physical row count");
            }
            rows += counted;
        }
        return rows;
    }

    private void requireCoverage(NativeDatasetScanPage page, long partitions, long rows, RowCountAuthority authority) {
        boolean terminal = page.nextAfter().isEmpty();
        if (partitions > page.totalPartitions() || (!terminal && partitions == page.totalPartitions())
                || (terminal && partitions != page.totalPartitions())) {
            throw new IllegalArgumentException("Scan pages omit or duplicate manifest partitions");
        }
        if (terminal && rows != table.rowCount()) {
            throw new IllegalArgumentException(authority == RowCountAuthority.VISIBLE
                    ? "Scan pages omit accepted visible rows" : "Scan pages omit accepted physical rows");
        }
    }

    @Override public boolean isFinished() { return finished || closed.get(); }
    @Override public void close() { closed.set(true); }
}
