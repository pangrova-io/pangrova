package org.pangrova.connector.iceberg.write;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.iceberg.Schema;
import org.apache.iceberg.Transaction;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.write.PreparedTableCreate;
import org.pangrova.connector.iceberg.IcebergCatalogSessionScope;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;

/** Binds the actual SDK transaction's version-zero metadata before publishing anything. */
@Internal
@ThreadSafe
public final class IcebergPreparedTableCreate implements PreparedTableCreate {
    private final Runnable commit;
    private final ConnectorOutputTableHandle output;
    private final java.util.Optional<org.pangrova.connector.api.write.InitialWriteIdentity> initial;

    /** Binds the SDK create transaction to its exact output handle and original empty layout. */
    public IcebergPreparedTableCreate(SchemaTableName name, Schema schema, Transaction transaction) {
        Objects.requireNonNull(transaction, "transaction");
        var consumed = new AtomicBoolean();
        this.commit = IcebergCatalogSessionScope.capture(() -> {
            if (!consumed.compareAndSet(false, true)) {
                throw new IllegalStateException("Original Iceberg CREATE transaction was already consumed");
            }
            transaction.commitTransaction();
        });
        // Transaction.table() exposes the staged metadata. Do not re-open its public
        // name after commit: a concurrent drop/recreate could then return a different UUID.
        var metadata = ((org.apache.iceberg.HasTableOperations) transaction.table()).operations().refresh();
        this.output = IcebergTableHandleFactory.outputFromMetadata(name.schema(), name.table(), metadata, schema);
        this.initial = IcebergInitialWriteIdentity.capture(name, metadata);
    }

    @Override
    public java.util.Optional<org.pangrova.connector.api.write.InitialWriteIdentity> initialWriteIdentity() {
        return initial;
    }

    @Override
    public ConnectorOutputTableHandle output() {
        return output;
    }

    @Override
    public ConnectorOutputTableHandle commit() {
        commit.run();
        return output;
    }
}
