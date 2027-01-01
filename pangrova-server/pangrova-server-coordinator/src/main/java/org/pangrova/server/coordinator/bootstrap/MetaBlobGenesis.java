package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.OriginalBlobCreateScope;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;

import java.time.Instant;
import java.util.List;

/** Explicit query-scoped capability for version zero; no catalog facade, publication or object delete API. */
record MetaBlobGenesis(WorkerNativeDatasetControl.Dependencies workers, NativeDatasetControlClient client,
        java.util.function.Supplier<java.util.Optional<WorkerNativeDatasetControl.OriginalOssBlobReader>> ossReader,
        java.util.function.Supplier<MetaSourceObjects> sourceFrames) {
    void requireCurrent(CatalogDescriptor catalog, ConnectorSession session, OriginalBlobCreateScope empty) {
        WorkerNativeDatasetControl.requireMetaBlobGenesis(catalog, session, empty, workers);
    }
    NativeDatasetInputSchema schema(CatalogDescriptor catalog, ConnectorSession session, OriginalBlobCreateScope empty,
            List<ConnectorTableMetadata.Column> columns, List<String> names, Instant deadline) {
        var enrolled = WorkerNativeDatasetControl.requireMetaBlobGenesis(catalog, session, empty, workers);
        var checked = WorkerNativeDatasetControl.observeManagedBlobSchema(catalog, session, columns, names,
                enrolled, client, deadline);
        requireCurrent(catalog, session, empty);
        return checked;
    }
}
