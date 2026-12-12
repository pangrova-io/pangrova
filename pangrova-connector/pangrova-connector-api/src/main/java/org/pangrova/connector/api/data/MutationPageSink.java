package org.pangrova.connector.api.data;

import org.pangrova.connector.api.enums.RowMutationAction;

import org.pangrova.batch.api.reader.ReadableBatch;
import org.pangrova.common.api.annotation.Experimental;

import java.util.function.IntFunction;

/** The connector's explicit ordinary SQL mutation path, distinct from both data columns and CDC. */
@Experimental
public interface MutationPageSink extends ConnectorPageSink {
    /** Borrows complete physical rows and their separately typed actions only for this synchronous call. */
    void appendMutationBatch(ReadableBatch rows, IntFunction<RowMutationAction> actions);
}
