package org.pangrova.streaming.worker;

import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.streaming.cdc.CdcRangeIngestSpec;

/** Resolves the real source, decoder and staged writer for one admitted CDC task. */
@FunctionalInterface
public interface CdcWorkerTaskResourcesProvider {

    CdcWorkerTaskResources open(TaskRequest request);

    /** The actual backend provides its original bounded ingest specification, not a reconstructed range plan. */
    default CdcWorkerTaskResources open(TaskRequest request, CdcRangeIngestSpec spec) { return open(request); }
}
