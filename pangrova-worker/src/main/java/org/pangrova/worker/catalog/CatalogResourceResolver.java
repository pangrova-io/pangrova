package org.pangrova.worker.catalog;

import org.apache.arrow.memory.BufferAllocator;
import org.pangrova.protocol.catalog.IcebergWriteTaskContract.Head;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.data.RealtimeCdcEventStage;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.QualifiedMaterializationRead;
import org.pangrova.protocol.v2.TaskRequest;
import java.util.List;
import java.util.Optional;

/**
 * Resolves a catalog name to the connector resources needed for write operations.
 *
 * <p>Worker writes use this contract to resolve the resources, so the metadata
 * module owns its {@code CatalogRegistry} independently.</p>
 *
 * <p>The production implementation is a Worker-local connector runtime. It
 * binds the exact catalog revision and Coordinator-allocated output handle
 * before Native task creation; it never calls connector {@code begin*}.</p>
 */
@Internal
public interface CatalogResourceResolver {

    /** Resolves the exact resources already bound to this task; callers cannot choose a catalog or table. */
    CatalogResources resolve(String taskId);

    /** Returns the separate exact event stage bound to this original task, never an ordinary PageSink. */
    default Optional<RealtimeResources> realtimeResources(String taskId) { return Optional.empty(); }

    interface RealtimeResources extends AutoCloseable {
        RealtimeCdcEventStage stage();
        BufferAllocator allocator();
        @Override void close();
    }

    /** Validates and binds all connector resources required by a task. */
    void bindTask(String taskId, TaskRequest request);

    /** The selected head belongs only to this managed task and cannot enter a shared catalog cache. */
    default void bindManagedInsert(String taskId, TaskRequest request, Head head) {
        throw new UnsupportedOperationException("Managed INSERT is not installed");
    }

    /** A CDC append has its own execution grant and connector binding. */
    default void bindManagedCdc(String taskId, TaskRequest request, Head head) {
        throw new UnsupportedOperationException("Managed CDC append is not installed");
    }

    /** The original approval and its independently selected output must stay on one task. */
    default void bindMaterialization(String taskId, SubmitTaskRequest submission, Head head) {
        throw new UnsupportedOperationException("Managed materialization is not installed");
    }

    /** An approved first append may only bind through the registered private Paimon SDK role. */
    default void bindPaimonInsert(String taskId, TaskRequest request, PaimonWriteTaskContract.Target target) {
        throw new UnsupportedOperationException("Initial Paimon INSERT is not installed");
    }

    /** Releases the task's catalog revision lease and decoded handle. */
    void releaseTask(String taskId);

    /**
     * Connector resources needed to execute write operations against a catalog.
     *
     * @param pageSinkProvider provider for creating page sinks
     * @param session          connector session for the write operation
     */
    record CatalogResources(
            ConnectorPageSinkProvider pageSinkProvider,
            ConnectorSession session,
            ConnectorOutputTableHandle outputHandle,
            List<String> writeColumnNames,
            Optional<QualifiedMaterializationRead> materialization) {

        public CatalogResources(ConnectorPageSinkProvider pageSinkProvider, ConnectorSession session,
                ConnectorOutputTableHandle outputHandle, List<String> writeColumnNames) {
            this(pageSinkProvider, session, outputHandle, writeColumnNames, Optional.empty());
        }

        public CatalogResources {
            java.util.Objects.requireNonNull(materialization, "materialization");
            if (pageSinkProvider == null) {
                throw new NullPointerException("pageSinkProvider must not be null");
            }
            if (session == null) {
                throw new NullPointerException("session must not be null");
            }
            if (outputHandle == null) {
                throw new NullPointerException("outputHandle must not be null");
            }
            writeColumnNames = List.copyOf(writeColumnNames);
            if (writeColumnNames.isEmpty()
                    || writeColumnNames.stream().anyMatch(name -> name == null || name.isBlank())) {
                throw new IllegalArgumentException("writeColumnNames must be nonempty and nonblank");
            }
        }
    }
}
