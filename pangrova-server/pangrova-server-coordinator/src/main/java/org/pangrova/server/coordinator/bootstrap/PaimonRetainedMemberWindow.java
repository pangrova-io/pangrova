package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** One bounded immutable catalog window for a single protected inspection. */
final class PaimonRetainedMemberWindow {
    private final Function<String, List<CatalogObjectMembership.Receipt>> source;
    private Map<String, CatalogObjectMembership.Receipt> current = Map.of();

    PaimonRetainedMemberWindow(Function<String, List<CatalogObjectMembership.Receipt>> source) {
        this.source = Objects.requireNonNull(source);
    }

    // The format side checks the live hold before every invocation, including cache hits.
    synchronized Optional<CatalogObjectMembership.Receipt> find(String uri) {
        var cached = current.get(uri);
        if (cached != null) return Optional.of(cached);
        var rows = source.apply(uri);
        if (rows.isEmpty()) return Optional.empty();
        if (rows.size() > PaimonRetainedFileRead.MAX_BATCH) {
            throw new IllegalStateException("Paimon member lookup returned more than one window");
        }
        var window = new HashMap<String, CatalogObjectMembership.Receipt>();
        for (var row : rows) {
            if (window.putIfAbsent(row.uri(), row) != null) {
                throw new IllegalStateException("Paimon member window contains a duplicate key");
            }
        }
        var selected = window.get(uri);
        if (selected == null) throw new IllegalStateException("Paimon member window omitted the requested key");
        current = Map.copyOf(window);
        return Optional.of(selected);
    }
}
