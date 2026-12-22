package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.BiFunction;
import java.util.function.Consumer;

/** Finds a named source and defers its read binding to the same compilation. */
public record ConnectorReadDiscovery(ConnectorMetadata metadata, ConnectorTableHandle handle, Binder binder,
        BiFunction<String, String, OptionalLong> referenceSnapshot, Optional<ExternalBinder> externalBinder) {
    public ConnectorReadDiscovery(ConnectorMetadata metadata, ConnectorTableHandle handle, Binder binder,
            BiFunction<String, String, OptionalLong> referenceSnapshot) {
        this(metadata, handle, binder, referenceSnapshot, Optional.empty());
    }

    @FunctionalInterface
    public interface ExternalBinder {
        /** Transient authenticated SELECT observation; the external backend still requires its own signed role. */
        ConnectorReadSelection bind(ConnectorSession session, ConnectorTableHandle selector, SelectCheck authorized,
                Consumer<Optional<TableIdentity>> beforeSnapshotBinding);
    }

    @FunctionalInterface
    public interface SelectCheck {
        /** Requires the same live query and exact table before opening external metadata. */
        void require(ConnectorSession session, org.pangrova.connector.api.metadata.table.QualifiedTableName table);
    }

    @FunctionalInterface
    public interface Binder {
        /** A non-null identity check must run before the connector binds the selected read. */
        ConnectorReadSelection bind(ConnectorSession session, ConnectorTableHandle selector,
                Consumer<Optional<TableIdentity>> beforeSnapshotBinding);
    }
}
