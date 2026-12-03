package org.pangrova.streaming.cdc;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.write.WriteResult;

/**
 * Borrowed synchronous notification of a completed CDC sink write or publication.
 * The caller supplies the observer; this is not a durable commit acknowledgement
 * or an ownership transfer. The pipeline retains its existing checkpoint and retry order.
 */
@Internal
@FunctionalInterface
public interface CdcWriteCompletionListener {

    /** Observes the existing write result before the pipeline acknowledges source offsets. */
    void onWriteComplete(String tableName, WriteResult result);
}
