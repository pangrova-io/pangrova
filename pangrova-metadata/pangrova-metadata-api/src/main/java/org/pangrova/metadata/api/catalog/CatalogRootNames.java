package org.pangrova.metadata.api.catalog;

import java.util.List;
import java.util.function.Function;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogAccess;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogProjection;
import org.pangrova.metadata.api.exception.CatalogBackendException;

/** Detached root catalog names from an already selected, live catalog observation. */
@Internal
public final class CatalogRootNames {

    private CatalogRootNames() {}

    /**
     * Return the exact visible roster in its authoritative order, independently of the result transport.
     * The caller supplies its existing authoritative access and projection; this never obtains new access.
     */
    public static List<String> read(CatalogAccess access, CatalogProjection projection, String tenantId) {
        return readProjected(access, projection, tenantId, Function.identity());
    }

    /** Materialize a pure local result from the selected names before the original final live check. */
    public static <T> List<T> readProjected(CatalogAccess access, CatalogProjection projection, String tenantId,
            Function<List<String>, List<T>> resultProjection) {
        var names = List.copyOf(access.visibleCatalogNames());
        var visible = names.stream().map(name -> access.catalog(name)
                .filter(snapshot -> name.equals(snapshot.name()))
                .orElseThrow(() -> new CatalogBackendException(
                        "Meta catalog roster changed during metadata read: " + name))).toList();
        projection.requireCurrent(tenantId, visible);
        var result = resultProjection.apply(names);
        access.requireLive();
        return result;
    }
}
