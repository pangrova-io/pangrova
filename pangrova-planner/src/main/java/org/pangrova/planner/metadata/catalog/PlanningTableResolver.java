package org.pangrova.planner.metadata.catalog;

import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Keeps one immutable declaration per physical key, confined to one authenticated compiler. */
final class PlanningTableResolver {
    private final ConnectorSession session;
    private final PlanningCatalog catalog;
    private final Map<QualifiedTableName, ConnectorReadSelection> exact;
    private final Map<QualifiedTableName, Optional<MetadataResolvedTable>> bindings = new ConcurrentHashMap<>();

    PlanningTableResolver(ConnectorSession session, PlanningCatalog catalog) {
        this.session = session;
        this.catalog = catalog;
        this.exact = PlanningSnapshotSelectors.exactSelections(session);
        if (!PlanningSnapshotSelectors.metadataOnlyDeployments(session).isEmpty()
                || !PlanningSnapshotSelectors.discoveries(session).isEmpty()) {
            throw new IllegalArgumentException("An independent discovery cannot replace the selected authority");
        }
    }

    List<String> catalogs() {
        return exact.isEmpty() ? catalog.catalogs()
                : exact.keySet().stream().map(QualifiedTableName::catalog).distinct().sorted().toList();
    }

    boolean hasCatalog(String name) {
        return exact.isEmpty() ? catalog.hasCatalog(name) : catalogs().contains(name);
    }

    List<String> schemas(String name) {
        return exact.isEmpty() ? catalog.schemas(name) : exact.keySet().stream()
                .filter(key -> key.catalog().equals(name)).map(QualifiedTableName::schema).distinct().sorted().toList();
    }

    boolean hasSchema(String name, String schema) {
        return exact.isEmpty() ? catalog.hasSchema(name, schema) : schemas(name).contains(schema);
    }

    List<String> tables(String name, String schema) {
        return exact.isEmpty() ? catalog.tables(name, schema) : exact.keySet().stream()
                .filter(key -> key.catalog().equals(name) && key.schema().equals(schema))
                .map(QualifiedTableName::table).sorted().toList();
    }

    MetadataResolvedTable resolve(QualifiedTableName key) {
        if (!exact.isEmpty() && !exact.containsKey(key)) return null;
        var table = bindings.computeIfAbsent(key, this::load);
        catalog.requireLive(key.catalog());
        return table.orElse(null);
    }

    private Optional<MetadataResolvedTable> load(QualifiedTableName key) {
        if (PlanningSnapshotSelectors.range(session, key.catalog(), key.schema(), key.table()).isPresent()) {
            throw new IllegalArgumentException("A complete selected read cannot replace an incremental range");
        }
        var requested = PlanningSnapshotSelectors.snapshot(session, key.catalog(), key.schema(), key.table());
        if (requested.isEmpty() && exact.isEmpty()) {
            var target = catalog.unpublishedInsert(key);
            if (target.isPresent()) {
                var definition = target.orElseThrow();
                if (!definition.table().equals(new SchemaTableName(key.schema(), key.table()))) {
                    throw new IllegalStateException("Unpublished INSERT declaration changed target");
                }
                return Optional.of(new MetadataResolvedTable(definition));
            }
        }
        var result = catalog.select(key, requested);
        var expected = exact.get(key);
        if (result.isEmpty() && expected != null) {
            throw new IllegalStateException("Exact selected source disappeared");
        }
        return result.map(observed -> {
            var selected = observed.binding();
            var declaration = selected.declaration().requireExactDeclaration();
            var history = PlanningSnapshotSelectors.history(session);
            boolean admitted = history.filter(base -> base.selection() == selected && selected == expected
                    && observed.snapshotEvidence().orElse(null) == base.requireAdmission()
                    && base.requireAdmission().name().equals(key)).isPresent();
            if (history.isPresent() && !admitted) {
                throw new SecurityException("Changed retained event history selection");
            }
            var file = PlanningSnapshotSelectors.retainedFile(session, key);
            boolean admittedFile = file.filter(original -> selected == original && selected == expected
                    && requested.isPresent() && observed.snapshotEvidence().filter(read -> read.name().equals(key)
                            && read.queryPin().orElse(null) == original.handle()).isPresent()).isPresent();
            if (file.isPresent() && !admittedFile) throw new SecurityException("Changed FILE policy selection");
            if (!declaration.table().equals(new SchemaTableName(key.schema(), key.table()))
                    || selected.handle().incrementalRange().isPresent()
                    || (selected.physicalOwner().isEmpty() && observed.emptyEvidence().isEmpty() && !admitted && !admittedFile)
                    || requested.isPresent() && !requested.equals(selected.snapshotId())
                    || observed.emptyEvidence().isPresent() && (requested.isPresent() || expected != null)) {
                throw new IllegalStateException("Selected source differs from the requested physical read");
            }
            var owner = PlanningSnapshotSelectors.requireExactTableIdentity(selected);
            if (selected.handle().tableIdentity().filter(identity -> !owner.equals(identity)).isPresent()
                    || expected != null && (!expected.snapshotId().equals(selected.snapshotId())
                            || !expected.sourceIdentity().equals(selected.sourceIdentity())
                            || !expected.physicalOwner().equals(selected.physicalOwner())
                            || !expected.schemaIdentity().equals(selected.schemaIdentity()))) {
                throw new IllegalStateException("Selected physical source identity changed");
            }
            var relation = new PlanningRelationAuthority(key,
                    org.pangrova.connector.api.metadata.table.RelationName.physical(key.table()),
                    observed.snapshotEvidence(), observed.emptyEvidence());
            return MetadataResolvedTable.fromSelected(relation, () -> {
                catalog.requireLive(key.catalog());
                return selected;
            });
        });
    }
}
