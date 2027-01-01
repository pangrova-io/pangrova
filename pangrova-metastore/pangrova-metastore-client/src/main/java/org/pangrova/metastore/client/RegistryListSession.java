package org.pangrova.metastore.client;

import org.pangrova.protocol.meta.v1.ListWorkersResponse;

/** One exact fixed-revision Registry List; never a detached local authority. */
public interface RegistryListSession extends AutoCloseable {
    /** Returns one validated page or explicit unavailable/resync; never fabricates an empty roster. */
    ListWorkersResponse nextPage();

    /** Cancels an outstanding call; server-owned abandoned handle expiry remains required. */
    @Override
    void close();
}
