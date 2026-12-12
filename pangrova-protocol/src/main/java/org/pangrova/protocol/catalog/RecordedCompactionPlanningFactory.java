package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;

import java.util.Map;

/** Explicit artifact-owned internal role for an already admitted immutable maintenance run. */
@Internal
public interface RecordedCompactionPlanningFactory<A> {
    /** Opens the format's real original metadata authority; the host retains its artifact lease. */
    Lease open(CompactionPlanningRequest request, A originalAccess,
            Map<String, String> resolvedCatalog, Runnable requireOwned);

    /** Exact run-owned maintenance service, including joined preparation resource lifetime. */
    interface Lease extends CompactionMaintenance, AutoCloseable {
        @Override void close();
    }
}
