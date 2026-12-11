package org.pangrova.connector.api.data;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.common.api.annotation.Stable;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;

/**
 * Creates {@link ConnectorPageSink} instances for writing data to output tables.
 *
 * <p>The engine calls {@link #createPageSink} to obtain a sink for writing
 * data to the underlying data store.</p>
 */
@Stable(since = "1.0")
public interface ConnectorPageSinkProvider {

    /**
     * Creates a page sink for writing data to the specified output table.
     *
     * @param transaction       the current transaction handle
     * @param session           the current session context
     * @param outputTableHandle the output table handle
     * @return a page sink for writing data, never null
     */
    ConnectorPageSink createPageSink(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorOutputTableHandle outputTableHandle);

    /**
     * Creates the append sink for an exact CDC INSERT allocation.
     * Successful completion must produce a typed connector fragment even if no rows
     * were visible. A connector whose ordinary append sink returns no completion
     * metadata for an empty write must implement this entry point explicitly.
     */
    default ConnectorPageSink createCdcAppendPageSink(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorOutputTableHandle outputTableHandle) {
        return createPageSink(transaction, session, outputTableHandle);
    }

    /**
     * Creates a CDC sink that preserves UPDATE_BEFORE/UPDATE_AFTER row kinds
     * inside one commit fragment. Connectors without this capability fail closed.
     */
    default ConnectorCdcPageSink createCdcPageSink(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorOutputTableHandle outputTableHandle) {
        throw new UnsupportedOperationException("CDC row-kind page sink not supported");
    }

    /**
     * Creates a page sink that atomically overwrites all data in the target table.
     * Used by copy-on-write UPDATE/DELETE/MERGE implementations.
     *
     * <p>Compatibility: additive default method — no migration required for existing providers.</p>
     *
     * @param transaction       the current transaction handle
     * @param session           the current session context
     * @param outputTableHandle the output table handle
     * @return a page sink for overwriting data, never null
     */
    default ConnectorPageSink createOverwritePageSink(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorOutputTableHandle outputTableHandle) {
        throw new UnsupportedOperationException("createOverwritePageSink not supported");
    }

    /** One original ordinary SQL MERGE, with an explicit non-data action channel. */
    default MutationPageSink createMergePageSink(ConnectorTransactionHandle transaction,
            ConnectorSession session, ConnectorOutputTableHandle outputTableHandle) {
        throw new UnsupportedOperationException("Original SQL MERGE action sink is not supported");
    }

    /**
     * Creates a page sink for writing delete markers to the target table.
     * Used by merge-on-read DELETE implementations on primary key tables.
     *
     * <p>For Paimon: writes rows with {@code RowKind.DELETE} so the LSM engine
     * marks matching primary key rows as deleted during compaction.</p>
     *
     * <p>The Iceberg relational provider writes copy-on-write survivors through
     * this entry point. CDC uses {@link #createCdcPageSink} for ordered mutations.</p>
     *
     * <p>Default delegates to {@link #createPageSink} for connectors that handle
     * delete semantics transparently (e.g., via Substrait plan execution).</p>
     *
     * @param transaction       the current transaction handle
     * @param session           the current session context
     * @param outputTableHandle the output table handle
     * @return a page sink for writing delete markers, never null
     */
    default ConnectorPageSink createDeletePageSink(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorOutputTableHandle outputTableHandle) {
        return createPageSink(transaction, session, outputTableHandle);
    }

}
