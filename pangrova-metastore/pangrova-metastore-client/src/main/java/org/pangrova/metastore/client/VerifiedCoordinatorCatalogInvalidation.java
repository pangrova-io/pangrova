package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationPage;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationRecord;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;
import org.pangrova.protocol.meta.v1.WorkerReadCut;

import java.util.List;

/** Complete verified incremental remote journal interval, not a local installation claim. */
@Internal
public final class VerifiedCoordinatorCatalogInvalidation {
    private final CoordinatorCatalogInvalidationPage page;
    private final MetaCallDeadline workflow;
    private final long epoch;

    VerifiedCoordinatorCatalogInvalidation(CoordinatorCatalogInvalidationPage page,
            MetaCallDeadline workflow, long epoch) {
        this.page = page;
        this.workflow = workflow;
        this.epoch = epoch;
    }

    VerifiedCoordinatorCatalogInvalidation boundToReadEpoch(long value) {
        if (epoch != 0 || value <= 0) throw new IllegalArgumentException("Invalid local invalidation epoch");
        return new VerifiedCoordinatorCatalogInvalidation(page, workflow, value);
    }

    public void requireLive() {
        workflow.requireLive();
    }

    /** Same original fixed monotonic workflow, narrowed to authenticated cut expiry. */
    public MetaCallDeadline workflowDeadline() { return workflow; }

    long localReadEpoch() { return epoch; }

    CoordinatorCatalogInvalidationPage page() { return page; }

    public WorkerReadCut cut() { return page.getCut(); }

    public List<CoordinatorCatalogInvalidationRecord> records() { return page.getEventsList(); }

    public List<CoordinatorCatalogRecord> affectedCatalogs() { return page.getAffectedCatalogsList(); }
}
