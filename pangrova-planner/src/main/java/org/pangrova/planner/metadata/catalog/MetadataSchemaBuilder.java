package org.pangrova.planner.metadata.catalog;

import org.pangrova.metadata.api.catalog.CatalogReadAccess;
import org.pangrova.metadata.api.resolution.MetadataService;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.parser.api.ast.SystemTableReference;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.lookup.LikePattern;
import org.apache.calcite.schema.lookup.Lookup;
import org.apache.calcite.schema.lookup.Named;
import org.apache.calcite.util.LazyReference;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.LinkedHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Bridges MetadataService and CatalogReadAccess to Calcite's schema mechanism.
 * Creates a CalciteSchema tree from registered catalogs so Calcite validator
 * can resolve table references during SQL compilation.
 */
public final class MetadataSchemaBuilder {

    private final MetadataService metadataService;
    private final CatalogReadAccess catalogRegistry;

    public MetadataSchemaBuilder(MetadataService metadataService) {
        this(metadataService, null);
    }

    public MetadataSchemaBuilder(MetadataService metadataService, CatalogReadAccess catalogRegistry) {
        this.metadataService = metadataService;
        this.catalogRegistry = catalogRegistry;
    }

    /**
     * Builds a CalciteSchema root containing all registered catalogs as sub-schemas.
     * Each catalog exposes its schemas as Calcite sub-schemas for table resolution.
     *
     * <p>Uses {@code cache=false} to create a non-caching schema instead of the
     * default caching variant. Each admitted query lazily binds its catalog and
     * schema names. Unbound metadata sessions continue to observe live namespaces.
     * Explicit table enumeration honors DDL invalidation.</p>
     */
    public CalciteSchema buildRootSchema(ConnectorSession authenticatedSession) {
        return buildRootSchema(authenticatedSession, catalogRegistry == null ? null
                : new PlanningReadBindingResolver(catalogRegistry, authenticatedSession));
    }

    /** Builds schema and cost metadata with the same query-local selected read owner. */
    public CalciteSchema buildRootSchema(ConnectorSession authenticatedSession,
            PlanningReadBindingResolver readBindings) {
        ConnectorSession session = PlanningConnectorSession.bind(authenticatedSession,
                authenticatedSession.getCatalog().orElse(null),
                authenticatedSession.getSchema().orElse(null));
        MetadataSessionContext metadataSession = new MetadataSessionContext(
                session.getUser(), session.getCatalog().orElse(null), session.getSchema().orElse(null),
                null, null, session.getProperties(), session.getProperties().get("tenant_id"), null,
                session.getQueryAuthority().map(org.pangrova.connector.api.query.ConnectorQueryAuthority::queryId)
                        .orElseGet(() -> session.getProperties().get("queryId")), session.getQueryAuthority());
        var exactSelections = PlanningSnapshotSelectors.exactSelections(authenticatedSession);
        var exactSources = exactSelections.keySet();
        if (!exactSources.isEmpty()
                && (readBindings == null || !readBindings.matchesExactSelections(exactSelections))) {
            throw new IllegalStateException("Exact source compilation requires its query-local metadata owner");
        }
        AbstractSchema root = new NamespaceSchema(session, () -> exactSources.isEmpty()
                        ? metadataService.listCatalogs(metadataSession)
                        : exactSources.stream().map(QualifiedTableName::catalog).distinct().sorted().toList(),
                catalog -> catalogSchema(session, metadataSession, catalog, readBindings), null, readBindings);
        return CalciteSchema.createRootSchema(false, false, "", root);
    }

    /** Builds a lazy three-level schema from a single read authority, without a catalog registry. */
    public static CalciteSchema buildPlanningRoot(ConnectorSession session, PlanningCatalog catalog) {
        var bindings = new PlanningTableResolver(session, catalog);
        var root = new NamespaceSchema(session, bindings::catalogs,
                name -> new NamespaceSchema(session, () -> bindings.schemas(name),
                        schema -> LazyMetadataSchema.selected(name, schema, bindings),
                        schema -> bindings.hasSchema(name, schema), null),
                bindings::hasCatalog, null);
        return CalciteSchema.createRootSchema(false, false, "", root);
    }

    /** The metadata root contains only catalogs, with tables two namespace levels below it. */
    public static boolean hasCatalogNamespaces(CalciteSchema root) {
        return root.isRoot() && root.schema instanceof NamespaceSchema;
    }

    private AbstractSchema catalogSchema(ConnectorSession session, MetadataSessionContext metadataSession,
                                 String catalog, PlanningReadBindingResolver readBindings) {
        return new NamespaceSchema(session, () -> readBindings == null
                        ? metadataService.listSchemas(metadataSession, catalog) : readBindings.listSchemaNames(catalog),
                name -> new LazyMetadataSchema(catalog, name, readBindings),
                readBindings == null ? null : schema -> readBindings.hasExactSchemaName(catalog, schema), null);
    }

    /** Returns the same query-local owner that serves this schema's typed relation lookup. */
    public static java.util.function.Consumer<SystemTableReference>
            metadataRelationDeclarations(CalciteSchema root, List<String> defaultSchemaPath) {
        if (root.isRoot() && root.schema instanceof NamespaceSchema namespace && namespace.readBindings != null) {
            return reference -> {
                var owner = namespace.readBindings;
                var requested = owner.qualifyMetadataRelation(reference, defaultSchemaPath);
                var catalog = requireNamespace(root.subSchemas(), requested.catalog());
                var schema = requireNamespace(catalog.entity().subSchemas(), requested.schema());
                owner.declareMetadataRelation(reference,
                        new QualifiedTableName(catalog.name(), schema.name(), requested.table()));
            };
        }
        return ignored -> { };
    }

    private static Named<CalciteSchema> requireNamespace(Lookup<CalciteSchema> namespaces, String name) {
        var exact = namespaces.get(name);
        if (exact != null) return new Named<>(name, exact);
        var found = namespaces.getIgnoreCase(name);
        if (found == null) throw new IllegalArgumentException("Metadata source namespace not found: " + name);
        return found;
    }

    private static final class NamespaceSchema extends AbstractSchema {
        private final PlanningReadBindingResolver readBindings;
        private final boolean queryScoped;
        private final Supplier<List<String>> names;
        private final Function<String, Schema> createChild;
        private final LazyReference<Map<String, Schema>> visible = new LazyReference<>();
        private final Map<String, Schema> instances = new ConcurrentHashMap<>();
        private final Lookup<? extends Schema> lookup;

        private NamespaceSchema(ConnectorSession session, Supplier<List<String>> names,
                Function<String, Schema> createChild, Predicate<String> exactSchema,
                PlanningReadBindingResolver readBindings) {
            this.readBindings = readBindings;
            this.queryScoped = session.getQueryAuthority().isPresent();
            this.names = names;
            this.createChild = createChild;
            var listed = super.subSchemas();
            this.lookup = queryScoped && exactSchema != null ? exactLookup(listed, exactSchema) : listed;
        }

        @Override
        public Lookup<? extends Schema> subSchemas() {
            return lookup;
        }

        private Lookup<? extends Schema> exactLookup(Lookup<? extends Schema> listed, Predicate<String> exactSchema) {
            return new Lookup<Schema>() {
                private final Map<String, Boolean> checkedNames = new ConcurrentHashMap<>();

                private Schema exact(String name) {
                    return checkedNames.computeIfAbsent(name, exactSchema::test)
                            ? instances.computeIfAbsent(name, createChild) : null;
                }

                @Override
                public Schema get(String name) {
                    var found = exact(name);
                    return found != null ? found : listed.get(name);
                }

                @Override
                public Named<Schema> getIgnoreCase(String name) {
                    var exact = exact(name);
                    if (exact != null) return new Named<>(name, exact);
                    var found = listed.getIgnoreCase(name);
                    return found == null ? null : new Named<>(found.name(), found.entity());
                }

                @Override
                public Set<String> getNames(LikePattern pattern) {
                    return listed.getNames(pattern);
                }
            };
        }

        @Override
        protected Map<String, Schema> getSubSchemaMap() {
            return queryScoped ? visible.getOrCompute(this::load) : load();
        }

        private Map<String, Schema> load() {
            Map<String, Schema> selected = new LinkedHashMap<>();
            for (String name : names.get()) {
                selected.put(name, instances.computeIfAbsent(name, createChild));
            }
            return java.util.Collections.unmodifiableMap(selected);
        }
    }

    /**
     * Bumps the global DDL generation counter, causing all LazyMetadataSchema
     * instances to refresh their table cache on next access.
     * Call after CREATE/DROP/ALTER TABLE to ensure Calcite sees the change.
     */
    public static void invalidateTableCaches() {
        LazyMetadataSchema.bumpDdlGeneration();
    }
}
