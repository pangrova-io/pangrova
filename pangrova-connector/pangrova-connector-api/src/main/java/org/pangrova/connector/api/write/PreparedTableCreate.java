package org.pangrova.connector.api.write;

import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;

/** One original native CREATE transaction. Neither this object nor its identity is a distributed grant. */
public interface PreparedTableCreate {
    /** The immutable identity produced by the SDK, available before the first publication. */
    ConnectorOutputTableHandle output();

    /**
     * Consume the original transaction once and return its captured output only on known success.
     * A lost response is unknown: do not commit this transaction or open an alternative one to retry it.
     */
    ConnectorOutputTableHandle commit();
}
