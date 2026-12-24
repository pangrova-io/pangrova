package org.pangrova.metastore.client;

import org.pangrova.protocol.meta.v1.WatchWorkersResponse;
import org.pangrova.protocol.meta.v1.WorkerWatchCursor;

/** One bounded direct Registry Watch stream on the exact selected Meta channel. */
public interface RegistryWatchSession extends AutoCloseable {
    /** Returns one exact validated page; a transport failure is not an empty observation. */
    WatchWorkersResponse nextPage();

    /** Advance the local resume cursor only after the complete page has been applied. */
    void acknowledge(WorkerWatchCursor cursor);

    /** Exact last fully applied server-issued cursor, including its opaque seal. */
    WorkerWatchCursor lastApplied();

    /** Cancel the actual stream without implying any durable operation cancellation. */
    @Override
    void close();
}
