package org.pangrova.client.http;

import org.pangrova.common.client.metadata.MetadataTableIdentifier;

import java.util.Iterator;
import java.util.List;
import java.util.function.Function;

/** Bounded catalog-wide table traversal with only one native metadata query active at a time. */
public final class CatalogTableCursor implements AutoCloseable {
    private final Iterator<String> schemas;
    private final Function<String, CatalogMetadataCursor<MetadataTableIdentifier>> openTables;
    private CatalogMetadataCursor<MetadataTableIdentifier> tables;
    private MetadataTableIdentifier current;
    private boolean complete;
    private boolean closed;

    CatalogTableCursor(List<String> schemas,
            Function<String, CatalogMetadataCursor<MetadataTableIdentifier>> openTables) {
        this.schemas = List.copyOf(schemas).iterator();
        this.openTables = openTables;
    }

    /** Advances to the next table in the bounded sequential schema traversal. */
    public boolean next() {
        if (closed) throw new IllegalStateException("Catalog table cursor is closed");
        current = null;
        if (complete) return false;
        try {
            while (true) {
                if (tables != null) {
                    if (tables.next()) {
                        current = tables.row();
                        return true;
                    }
                    // The next query is not admitted until the previous child is physically drained.
                    tables.awaitDrained();
                    tables.close();
                    tables = null;
                }
                if (!schemas.hasNext()) {
                    complete = true;
                    return false;
                }
                tables = openTables.apply(schemas.next());
            }
        } catch (RuntimeException | Error failure) {
            try {
                close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    public MetadataTableIdentifier row() {
        if (current == null || closed) throw new IllegalStateException("Catalog table cursor is not on a row");
        return current;
    }

    /** Proves all child results were consumed and their actual queries drained; no synthetic aggregate receipt. */
    public boolean complete() {
        return complete;
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        current = null;
        if (tables != null) {
            var owned = tables;
            tables = null;
            owned.close();
        }
    }
}
