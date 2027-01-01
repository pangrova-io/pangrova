package org.pangrova.coordinator.generation.read;

import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBinding;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;

/** Per-export authority. Template selection is not a dispatch lease. */
public interface DurableGeneratedReads {
    Optional<GeneratedValueGenerationBindingResolver.ResolvedRead> prepareDurableTemplate(String tenant,String source,String target,
            String snapshot,List<DataSplit> splits,ConnectorReadSelection selection);
    void requireDurableOutput(String tenant,GeneratedValueGenerationBindingResolver.ResolvedRead read,List<DataSplit> splits,
            BiConsumer<String,Long> sizes);
    boolean supportsOriginalIcebergOssWorker(WorkerInfo worker);
    boolean supportsDurableWorker(String tenant,List<OperatorBinding> bindings,WorkerInfo worker,long remoteBytes);
}
