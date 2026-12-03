package org.pangrova.planner.metadata.catalog;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.RelationName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.parser.api.ast.SystemTableReference;

/** Query-local syntax provenance and canonical metadata relation names. */
final class PlanningRelationDeclarations {
    private final ConnectorSession session;
    private final ConcurrentHashMap<QualifiedTableName, PlanningRelationAuthority> declarations =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<QualifiedTableName, PlanningRelationAuthority> canonical =
            new ConcurrentHashMap<>();

    PlanningRelationDeclarations(ConnectorSession session) {
        this.session = session;
    }

    QualifiedTableName qualify(SystemTableReference reference, List<String> defaultSchemaPath) {
        var parts = reference.baseTable().parts();
        String catalog = defaultSchemaPath.size() == 2 ? defaultSchemaPath.get(0)
                : session.getCatalog().orElse(null);
        String schema = defaultSchemaPath.size() == 2 ? defaultSchemaPath.get(1)
                : session.getSchema().orElse(null);
        var requested = QualifiedTableName.resolve(parts, catalog, schema);
        if (requested.catalog() == null || requested.schema() == null) {
            throw new IllegalArgumentException("Metadata relation requires a resolved catalog and schema");
        }
        return requested;
    }

    /** Only typed AST conversion may declare a metadata relation in a resolved namespace. */
    void declare(SystemTableReference reference, QualifiedTableName base) {
        var kind = MetadataTableKind.fromSuffix(reference.systemTableName()).orElseThrow();
        var authority = new PlanningRelationAuthority(base, RelationName.metadata(base.table(), kind));
        declarations.putIfAbsent(authority.display(), authority);
    }

    /** Exact requested name first; Calcite may perform an evidence-backed case-insensitive lookup. */
    Optional<PlanningRelationAuthority> requested(QualifiedTableName name, boolean ignoreCase) {
        var known = canonical.get(name);
        if (known != null) return Optional.of(known);
        var exact = declarations.get(name);
        if (exact != null) return Optional.of(exact);
        List<PlanningRelationAuthority> candidates = new ArrayList<>();
        declarations.forEach((display, authority) -> {
            if (display.catalog().equals(name.catalog())
                    && display.schema().equals(name.schema())
                    && (ignoreCase ? display.table().equalsIgnoreCase(name.table())
                            : display.table().equals(name.table()))) {
                candidates.add(authority);
            }
        });
        if (candidates.size() > 1) {
            throw new IllegalArgumentException("Ambiguous typed metadata relation " + name);
        }
        return candidates.stream().findFirst();
    }

    /** Register a canonical name only after the actual schema has resolved the physical base. */
    PlanningRelationAuthority canonicalize(QualifiedTableName base, PlanningRelationAuthority requested) {
        if (!base.catalog().equals(requested.base().catalog())
                || !base.schema().equals(requested.base().schema())
                || !base.table().equalsIgnoreCase(requested.base().table())) {
            throw new IllegalArgumentException("Canonical metadata relation differs from its declared physical base");
        }
        var authority = new PlanningRelationAuthority(base,
                RelationName.metadata(base.table(), requested.relation().metadataKind().orElseThrow()));
        var previous = canonical.putIfAbsent(authority.display(), authority);
        if (previous != null && !previous.equals(authority)) {
            throw new IllegalStateException("Conflicting canonical metadata relation");
        }
        return authority;
    }

    /** The optimizer and split planning use canonical names, never infer metadata kind from a string. */
    Optional<PlanningRelationAuthority> canonical(QualifiedTableName display) {
        if (display.table().indexOf('$') < 0) return Optional.of(PlanningRelationAuthority.physical(display));
        return Optional.ofNullable(canonical.get(display));
    }
}
