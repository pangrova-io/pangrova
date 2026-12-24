package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselineComplete;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;
import org.pangrova.protocol.meta.v1.WorkerReadCut;

import java.util.List;

/** Complete verified fixed remote catalog roster. It does not assert that local catalog handles were installed. */
@Internal
public final class VerifiedCoordinatorCatalogBaseline {
    private final WorkerReadCut cut;
    private final List<CoordinatorCatalogRecord> records;
    private final CoordinatorCatalogBaselineComplete complete;
    private final long localReadEpoch;
    private final MetaCallDeadline workflowDeadline;

    VerifiedCoordinatorCatalogBaseline(WorkerReadCut cut, List<CoordinatorCatalogRecord> records,
            CoordinatorCatalogBaselineComplete complete, MetaCallDeadline workflowDeadline) {
        this(cut, records, complete, 0, workflowDeadline);
    }

    private VerifiedCoordinatorCatalogBaseline(WorkerReadCut cut, List<CoordinatorCatalogRecord> records,
            CoordinatorCatalogBaselineComplete complete, long localReadEpoch, MetaCallDeadline workflowDeadline) {
        this.cut = cut;
        this.records = List.copyOf(records);
        this.complete = complete;
        this.localReadEpoch = localReadEpoch;
        this.workflowDeadline = workflowDeadline;
    }

    VerifiedCoordinatorCatalogBaseline boundToReadEpoch(long epoch) {
        if (epoch <= 0 || localReadEpoch != 0) {
            throw new IllegalArgumentException("Invalid local baseline read identity");
        }
        return new VerifiedCoordinatorCatalogBaseline(cut, records, complete, epoch, workflowDeadline);
    }

    public void requireLive() {
        workflowDeadline.requireLive();
    }

    /** Same original fixed monotonic workflow, narrowed to authenticated cut expiry. */
    public MetaCallDeadline workflowDeadline() { return workflowDeadline; }

    long localReadEpoch() { return localReadEpoch; }

    public WorkerReadCut cut() { return cut; }

    public List<CoordinatorCatalogRecord> records() { return records; }

    CoordinatorCatalogBaselineComplete complete() { return complete; }
}
