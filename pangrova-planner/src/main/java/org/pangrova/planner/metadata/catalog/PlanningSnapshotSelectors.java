package org.pangrova.planner.metadata.catalog;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeHistoryBase;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.planner.incrementalquery.PlanningIncrementalSelectors;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/** Carries resolved table-qualified version selectors into the sole authenticated session planner. */
public final class PlanningSnapshotSelectors {
    /** Caller-supplied properties with this prefix must be removed at query admission conversion. */
    public static final String PROPERTY_PREFIX = "pangrova.source_snapshot.";

    private PlanningSnapshotSelectors() {}

    /** Binds selectors produced by SQL/ref resolution, never by client session properties. */
    public static ConnectorSession bind(ConnectorSession session, Map<String, Long> snapshots) {
        return bind(session, snapshots, Map.of());
    }

    /** Transfers exact named-reference observations to the same authenticated compilation. */
    public static ConnectorSession bind(ConnectorSession session, Map<String, Long> snapshots,
            Map<QualifiedTableName, ConnectorReadDiscovery> discoveries) {
        var properties = new LinkedHashMap<>(session.getProperties());
        properties.keySet().removeIf(key -> key.startsWith(PROPERTY_PREFIX));
        snapshots.forEach((table, snapshot) -> {
            if (table == null || table.isBlank() || snapshot == null || snapshot <= 0) {
                throw new IllegalArgumentException("Resolved source snapshot selector is invalid");
            }
            String key = PROPERTY_PREFIX + table.toLowerCase(Locale.ROOT);
            String previous = properties.putIfAbsent(key, Long.toString(snapshot));
            if (previous != null && !previous.equals(Long.toString(snapshot))) {
                throw new IllegalArgumentException("Conflicting resolved source snapshots for " + table);
            }
        });
        return new SelectedSession(session.getUser(), session.getCatalog(), session.getSchema(),
                Map.copyOf(properties), session.getQueryAuthority(), Map.copyOf(discoveries),
                Map.of(), Map.of(), selectCheck(session), Optional.empty());
    }

    /**
     * Restricts one protected compilation to the complete server-observed physical source vector.
     * No undeclared source can fall back to ordinary catalog discovery.
     */
    public static ConnectorSession bindExactSources(ConnectorSession session, Map<String, Long> snapshots,
            Map<QualifiedTableName, ConnectorReadSelection> selections,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments) {
        var exact = Map.copyOf(selections);
        var metadata = Map.copyOf(metadataOnlyDeployments);
        if (!exact.keySet().containsAll(metadata.keySet())) {
            throw new IllegalArgumentException("Metadata-only deployment is outside the exact selected source vector");
        }
        var names = new java.util.HashSet<String>();
        var versioned = new java.util.HashSet<String>();
        exact.forEach((table, selection) -> {
            String key = tableKey(table.catalog(), table.schema(), table.table());
            Long snapshot = snapshots.get(key);
            // A physically owned empty read has no numeric version. Never synthesize a snapshot
            // or allow an unowned empty declaration to stand in for an admitted table.
            boolean empty = selection.state() == org.pangrova.connector.api.enums.ReadSnapshotState.EMPTY;
            if (!empty) versioned.add(key);
            boolean matches = empty ? snapshot == null && selection.physicalOwner().isPresent()
                    : snapshot != null && selection.snapshotId().orElse(-1) == snapshot;
            if (table.table().indexOf('$') >= 0 || !names.add(key) || !matches
                    || selection.handle().incrementalRange().isPresent()
                    || !selection.declaration().metadata().table().equals(
                            new SchemaTableName(table.schema(), table.table()))) {
                throw new IllegalArgumentException("Incomplete or mismatched exact selected source: " + table);
            }
            selection.declaration().requireExactDeclaration();
            var identity = requireExactTableIdentity(selection);
            var deployment = metadata.get(table);
            if (deployment != null && (!table.catalog().equals(deployment.catalog())
                    || !ConnectorFormat.PAIMON.formatName().equals(identity.format())
                    || selection.schemaIdentity().isEmpty())) {
                throw new IllegalArgumentException("Metadata-only source lacks its exact physical deployment proof");
            }
        });
        if (names.isEmpty() || !versioned.equals(snapshots.keySet())) {
            throw new IllegalArgumentException("Exact selections must cover the complete source snapshot vector");
        }
        var bound = (SelectedSession) bind(session, snapshots);
        return new SelectedSession(bound.user(), bound.catalog(), bound.schema(),
                bound.properties(), bound.queryAuthority(), Map.of(), exact, metadata, Optional.empty(), Optional.empty());
    }

    /** This selector lives only inside an authenticated Dataset compiler invocation. */
    public static ConnectorSession bindHistory(ConnectorSession session, Map<String, Long> snapshots,
            RealtimeHistoryBase history) {
        var read = history.requireAdmission();
        var owner = session.getQueryAuthority().orElseThrow();
        if (owner.isClosed() || !owner.queryId().equals(read.queryPin().orElseThrow().queryId())
                || !read.principal().equals(session.getUser())
                || !read.tenant().equals(session.getProperties().get("tenant_id"))) {
            throw new SecurityException("Historical metadata requires its original query owner");
        }
        var bound = (SelectedSession) bindExactSources(session, snapshots,
                Map.of(read.name(), history.selection()), Map.of());
        return new SelectedSession(bound.user(), bound.catalog(), bound.schema(), bound.properties(),
                bound.queryAuthority(), Map.of(), bound.exactSelections(), Map.of(), Optional.empty(),
                Optional.of(history));
    }

    public static Optional<RealtimeHistoryBase> history(ConnectorSession session) {
        return session instanceof SelectedSession selected ? selected.history() : Optional.empty();
    }

    /** A complete selected declaration need not invent field IDs when the format has not proved them. */
    static TableIdentity requireExactTableIdentity(ConnectorReadSelection selection) {
        var identity = selection.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                .or(() -> selection.handle().tableIdentity()).orElseThrow(() ->
                        new IllegalArgumentException("Exact source requires selected physical table identity"));
        if (!identity.hasFormatUuid() || identity.location().isBlank() || identity.schemaFingerprint().isBlank()) {
            throw new IllegalArgumentException("Exact source requires complete selected physical table identity");
        }
        return identity;
    }

    /** A retained FILE policy selection must be the sole original source on this query. */
    public static Optional<ConnectorReadSelection> retainedFile(ConnectorSession session, QualifiedTableName name) {
        var exact = exactSelections(session);
        if (exact.size() != 1 || !exact.containsKey(name) || history(session).isPresent()
                || !metadataOnlyDeployments(session).isEmpty()) return Optional.empty();
        var selected = exact.get(name);
        if (!(selected.handle() instanceof org.pangrova.connector.api.metadata.SelectedTableRead.RetainedFilePin pin)) {
            return Optional.empty();
        }
        if (!ConnectorFormat.LANCE.formatName().equals(requireExactTableIdentity(selected).format())
                || session.getQueryAuthority().filter(owner -> !owner.isClosed() && owner.queryId().equals(pin.queryId())).isEmpty()
                || selected.declaration().requireExactDeclaration().fileColumns().stream().noneMatch(
                        field -> field.columnName().equals(pin.column()) && field.storage()
                                == org.pangrova.connector.api.enums.FileColumnStorageMode.MANAGED)) {
            throw new SecurityException("Different retained FILE policy owner or declaration");
        }
        return Optional.of(selected);
    }

    static Map<QualifiedTableName, ConnectorReadSelection> exactSelections(ConnectorSession session) {
        return session instanceof SelectedSession selected ? selected.exactSelections() : Map.of();
    }

    static Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments(ConnectorSession session) {
        return session instanceof SelectedSession selected ? selected.metadataOnlyDeployments() : Map.of();
    }

    /** Only the query-local planner can consume a restricted selected source vector. */
    public static boolean hasExactSourceScope(ConnectorSession session) {
        return !exactSelections(session).isEmpty();
    }

    static Map<QualifiedTableName, ConnectorReadDiscovery> discoveries(ConnectorSession session) {
        return session instanceof SelectedSession selected ? selected.discoveries() : Map.of();
    }

    /** Retains the compiler's named-source observations when its session identity is frozen. */
    public static ConnectorSession preserveDiscoveries(ConnectorSession source, ConnectorSession frozen) {
        var selected = discoveries(source);
        var exact = exactSelections(source);
        return selected.isEmpty() && exact.isEmpty() && selectCheck(source).isEmpty()
                ? frozen : new SelectedSession(frozen.getUser(),
                frozen.getCatalog(), frozen.getSchema(), frozen.getProperties(), frozen.getQueryAuthority(), selected,
                exact, metadataOnlyDeployments(source), selectCheck(source), history(source));
    }

    /** Preserves only the engine's in-memory check, never a client session property. */
    public static ConnectorSession withExternalSelectCheck(ConnectorSession session,
            ConnectorReadDiscovery.SelectCheck check) {
        return new SelectedSession(session.getUser(), session.getCatalog(), session.getSchema(),
                session.getProperties(), session.getQueryAuthority(), discoveries(session), exactSelections(session),
                metadataOnlyDeployments(session), Optional.of(check), history(session));
    }

    static Optional<ConnectorReadDiscovery.SelectCheck> selectCheck(ConnectorSession session) {
        return session instanceof SelectedSession selected ? selected.externalSelectCheck() : Optional.empty();
    }

    /** Returns the trusted range for one table, if the session carries one. */
    public static Optional<SnapshotRange> range(
            ConnectorSession session, String catalog, String schema, String table) {
        String value = session.getProperties().get(
                PlanningIncrementalSelectors.PROPERTY_PREFIX + tableKey(catalog, schema, table));
        return value == null ? Optional.empty() : Optional.of(SnapshotRange.parse(value));
    }

    /** Returns the snapshot pinned for a table in the session properties, if any. */
    public static OptionalLong snapshot(ConnectorSession session, String catalog, String schema, String table) {
        String value = session.getProperties().get(
                PROPERTY_PREFIX + tableKey(catalog, schema, table));
        if (value == null) return OptionalLong.empty();
        long snapshot = Long.parseLong(value);
        if (snapshot <= 0) throw new IllegalArgumentException("Resolved source snapshot must be positive");
        return OptionalLong.of(snapshot);
    }

    /** Checks that a parsed source can use an explicitly selected snapshot in this bound session. */
    public static boolean hasSelection(ConnectorSession session, TableRef table) {
        var parts = table.name().parts();
        if (parts.isEmpty() || parts.size() > 3) {
            return false;
        }
        String catalog = parts.size() == 3 ? parts.get(0) : session.getCatalog().orElse(null);
        String schema = parts.size() == 1 ? session.getSchema().orElse(null) : parts.get(parts.size() - 2);
        String name = parts.get(parts.size() - 1);
        if (table.systemTableRef().isPresent()) {
            name += "$" + table.systemTableRef().orElseThrow().systemTableName();
        }
        return catalog != null && schema != null && snapshot(session, catalog, schema, name).isPresent();
    }

    /** Encodes resolved identifier components without confusing literal dots with qualification. */
    public static String tableKey(String catalog, String schema, String table) {
        return java.util.stream.Stream.of(catalog, schema, table)
                .map(PlanningSnapshotSelectors::component).collect(java.util.stream.Collectors.joining("."));
    }

    private static String component(String identifier) {
        if (identifier == null || identifier.isBlank()) {
            throw new IllegalArgumentException("Resolved table identifier must not be empty");
        }
        String normalized = identifier.toLowerCase(Locale.ROOT);
        return normalized.contains(".") || normalized.contains("\"")
                ? "\"" + normalized.replace("\"", "\"\"") + "\"" : normalized;
    }

    private record SelectedSession(String user, Optional<String> catalog, Optional<String> schema,
            Map<String, String> properties,
            Optional<ConnectorQueryAuthority> queryAuthority,
            Map<QualifiedTableName, ConnectorReadDiscovery> discoveries,
            Map<QualifiedTableName, ConnectorReadSelection> exactSelections,
            Map<QualifiedTableName, SourceCatalogDeployment> metadataOnlyDeployments,
            Optional<ConnectorReadDiscovery.SelectCheck> externalSelectCheck,
            Optional<RealtimeHistoryBase> history) implements ConnectorSession {
        @Override public String getUser() { return user; }
        @Override public Optional<String> getCatalog() { return catalog; }
        @Override public Optional<String> getSchema() { return schema; }
        @Override public Map<String, String> getProperties() { return properties; }
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return queryAuthority;
        }
    }
}
