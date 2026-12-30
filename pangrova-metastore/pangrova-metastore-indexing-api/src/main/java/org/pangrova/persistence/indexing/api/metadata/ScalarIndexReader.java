package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** A single authorized read of the active publication set per table or batch of index identities. */
@Experimental
public final class ScalarIndexReader implements IndexQueryMetadata {
    private final Source source;

    public interface Source {
        List<ScalarIndexPublication> forTable(String tenant, String catalog, String schema, String table);
        Map<String, ScalarIndexPublication> forIndexes(Set<String> ids);
    }

    public ScalarIndexReader(Source source) {
        this.source = java.util.Objects.requireNonNull(source);
    }

    private List<ScalarIndexPublication> table(String tenant, String catalog, String schema, String table) {
        var rows = List.copyOf(source.forTable(tenant, catalog, schema, table));
        for (var row : rows) {
            var d = row.descriptor();
            if (!d.tenantId().equals(tenant) || !d.catalogName().equals(catalog) || !d.schemaName().equals(schema)
                    || !d.tableName().equals(table)) {
                throw new IllegalStateException("Foreign active scalar publication");
            }
        }
        return rows;
    }

    @Override
    public List<IndexDescriptor> findIndexesByTable(String tenant, String catalog, String schema, String table) {
        return table(tenant, catalog, schema, table).stream().map(ScalarIndexPublication::descriptor).toList();
    }

    @Override
    public List<PublishedIndexCandidate> findPublishedIndexCandidates(String tenant, String catalog, String schema,
            String table, String sourceSnapshot, List<String> columns) {
        return table(tenant, catalog, schema, table).stream()
                .filter(row -> row.manifest().sourceSnapshot().equals(sourceSnapshot))
                .filter(row -> columns.isEmpty() || columns.containsAll(row.descriptor().columnNames()))
                .map(row -> new PublishedIndexCandidate(row.descriptor(), row.manifest().sourceId(), sourceSnapshot,
                        row.manifest().artifactType(), row.manifest().format())).toList();
    }

    private Map<String, ScalarIndexPublication> active(Set<String> ids) {
        if (ids.isEmpty()) return Map.of();
        var rows = Map.copyOf(source.forIndexes(Set.copyOf(ids)));
        rows.forEach((id, row) -> {
            if (!ids.contains(id) || !id.equals(row.descriptor().indexId())) {
                throw new IllegalStateException("Foreign scalar index selection");
            }
        });
        return rows;
    }

    @Override
    public Optional<IndexGenerationManifest> findActiveIndexGeneration(String indexId) {
        return Optional.ofNullable(active(Set.of(indexId)).get(indexId)).map(ScalarIndexPublication::manifest);
    }

    @Override
    public Map<String, Map<String, IndexFileMapping>> batchGetIndexArtifacts(
            Map<String, IndexFileSelection> selections, List<String> paths) {
        var result = new HashMap<String, Map<String, IndexFileMapping>>();
        var files = Set.copyOf(paths);
        if (files.isEmpty()) return Map.of();
        var requested = Map.copyOf(selections);
        active(requested.keySet()).forEach((id, publication) -> {
            var matches = new HashMap<String, IndexFileMapping>();
            var selection = requested.get(id);
            for (var path : files) {
                publication.select(selection, path).ifPresent(mapping -> matches.put(path, mapping));
            }
            if (!matches.isEmpty()) result.put(id, Map.copyOf(matches));
        });
        return Map.copyOf(result);
    }
}
