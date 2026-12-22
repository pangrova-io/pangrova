package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.NativeLanceRewriteLease;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;

/** Host-only original declaration lease, never exposed to the isolated connector's SDK role. */
@Internal
public interface WorkerNativeRewriteLease extends NativeLanceRewriteLease {
    ObjectStoreExecutionBinding originalNativeStorageBinding();
}
