package org.pangrova.protocol.maintenance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Path;
import java.util.Map;

/** Format service owned by the exact deployed connector. The role host supplies stage-only authority. */
@Internal
public interface CompactionCatalogFormat<A> {
    /** Pure request-level admission; do not resolve secrets or open the SDK during preflight. */
    boolean supportsWorkerCompaction(SourceCatalogDeclaration declaration, TaskRequest request,
            CompactionStageCodec.Work work, long spoolLimit);

    /** Open task resources using explicit tenant-local credentials and the format's narrow stage port. */
    CompactionWorkerResources workerCompactionResources(SourceCatalogDeclaration declaration, String tenant,
            Map<String, String> resolvedCatalog, A stageAuthority, Path drafts, long fileLimit, long spoolLimit);
}
