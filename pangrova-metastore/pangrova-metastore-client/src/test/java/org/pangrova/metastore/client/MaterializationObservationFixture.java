package org.pangrova.metastore.client;

import org.pangrova.metastore.client.MaterializationAuthorityClient.Declaration;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Head;
import org.pangrova.metastore.client.MaterializationAuthorityClient.HistorySelection;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Name;
import org.pangrova.metastore.client.MaterializationAuthorityClient.Refresh;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Test-only snapshot of the Meta materialization directory and its original refresh history. */
public final class MaterializationObservationFixture {
    private MaterializationObservationFixture() {}

    public record Snapshot(List<Head> heads, List<Declaration> declarations, List<Refresh> refreshes) {
        public Snapshot {
            heads = List.copyOf(heads);
            declarations = List.copyOf(declarations);
            refreshes = List.copyOf(refreshes);
        }

        public Optional<Declaration> declaration(String catalog, String schema, String table) {
            return declarations.stream().filter(value -> value.name().equals(new Name(catalog, schema, table)))
                    .findFirst();
        }

        public List<Refresh> history(String catalog, String schema, String table) {
            return refreshes.stream().filter(value -> value.declaration().name()
                    .equals(new Name(catalog, schema, table))).toList();
        }
    }

    public static Snapshot snapshot(MaterializationAuthorityClient authority,
            MaterializationAuthorityClient.Scope scope, String catalog, String schema, String table,
            int limit, Instant deadline, MetaCallDeadline workflow) {
        var selection = new HistorySelection(Optional.of(new Name(catalog, schema, table)), limit,
                org.pangrova.protocol.meta.v1.MaterializationHistoryRequest.Kind.REFRESH);
        var result = authority.publications(scope, Optional.of(selection), deadline, workflow);
        if (!(result instanceof MaterializationAuthorityClient.Observation observation)) {
            throw new IllegalStateException("Meta materialization directory is unavailable");
        }
        return new Snapshot(observation.heads(), observation.declarations(), observation.refreshHistory());
    }
}
