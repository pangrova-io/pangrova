package org.pangrova.coordinator.query.task.write;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.enums.WriteRecoveryOutcome;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.authority.OriginalSdkWritePlan;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.dispatch.StatementExecutionContext;

/** The explicitly qualified host of an original SDK allocation, not a second SQL or storage authority. */
@Internal
public interface OriginalSdkWriteRuntime {
    /** Deployment qualification alone never authorizes an INSERT or CREATE. */
    boolean qualifies(CatalogDescriptor catalog, String tenant);

    /** A separately installed host may advance its own catalog declaration under the admitted ALTER. */
    @FunctionalInterface
    interface ColumnAddition {
        /** Validate without changing storage. Run the returned mutation only under the index evolution fence. */
        Runnable prepare(StatementExecutionContext statement,
                org.pangrova.connector.api.metadata.table.TableIdentity table);
    }

    default java.util.Optional<ColumnAddition> columnAddition(CatalogDescriptor catalog, String tenant) {
        return java.util.Optional.empty();
    }

    /** Some qualified original SDK roles cover accepted writes but do not replace ordinary CREATE. */
    default boolean supportsCreate(CatalogDescriptor catalog, String tenant) {
        return qualifies(catalog, tenant);
    }

    /** Some roles independently qualify the actual original CREATE declaration shape. */
    default boolean supportsCreate(CatalogDescriptor catalog, String tenant, StatementExecutionContext context) {
        return supportsCreate(catalog, tenant);
    }

    /** Exact original CREATE recovery never borrows an ordinary DML output handle or permissions. */
    default boolean supportsCreateRecovery(CatalogDescriptor catalog, WriteCommitEntry intent) { return false; }

    default WriteRecoveryOutcome recoverCreate(CatalogDescriptor catalog, WriteCommitEntry intent, long claimedToken) {
        return WriteRecoveryOutcome.QUARANTINED;
    }

    /** After the ordinary SQL admission and exact handle, bind the existing original task contract. */
    OriginalSdkWritePlan prepare(ExecutionAnchor owner, String tenant, CatalogDescriptor catalog,
            ConnectorOutputTableHandle handle, WriteOutputBinding output);

    /** A format may require an explicit receipt from every elected, completed originally issued write task. */
    default void verifySelectedWriteReceipt(CatalogDescriptor catalog, String tenant, ConnectorOutputTableHandle handle,
            org.pangrova.protocol.v2.TaskRequest original,
            org.pangrova.protocol.rest.data.WriteResultDescriptor result) {}

    /** Publish only the original durable task receipts under the live fenced owner. */
    CommittedWrite commit(ExecutionAnchor owner, CatalogDescriptor catalog, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent);

    /** An explicit original format role may recover its exact CDC journal. No role is admitted by default. */
    default boolean supportsCdcRecovery(CatalogDescriptor catalog, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent) {
        return false;
    }

    /** No new recovery ownership is inferred from a durable write fragment. */
    WriteRecoveryOutcome recover(CatalogDescriptor catalog, ConnectorOutputTableHandle handle,
            WriteCommitEntry intent, long claimedToken);

    /** Atomically enroll a new table through the original, already admitted statement owner. */
    void create(CatalogDescriptor catalog, StatementExecutionContext context);
}
