package org.pangrova.coordinator.query.execution.dispatch.dag;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;

/**
 * Late-bound authority for Native exact read-receipt planning. The coordinator
 * process wires its Native control bootstrap after the query dispatcher is
 * already built, so the resolver is bound afterwards and read per stage.
 */
public final class NativeReadReceiptPorts {
    private volatile Function<CatalogDescriptor, Optional<NativeDatasetReadReceiptPort>> resolver;

    public void bind(Function<CatalogDescriptor, Optional<NativeDatasetReadReceiptPort>> authority) {
        this.resolver = Objects.requireNonNull(authority, "authority must not be null");
    }

    public Optional<NativeDatasetReadReceiptPort> forCatalog(CatalogDescriptor catalog) {
        var current = resolver;
        return current == null ? Optional.empty() : current.apply(catalog);
    }
}
