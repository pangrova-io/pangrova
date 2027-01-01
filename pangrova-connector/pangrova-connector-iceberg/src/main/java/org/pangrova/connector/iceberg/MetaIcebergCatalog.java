package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseMetadataTable;
import org.apache.iceberg.BaseMetastoreCatalog;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SerializableTable;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.exceptions.ServiceUnavailableException;
import org.apache.iceberg.io.FileIO;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Actor;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Observation;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Receipt;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Official Iceberg SDK Catalog for a managed catalog whose current pointer
 * and namespace bindings are owned by Meta authority. SDK metadata JSON,
 * manifests, snapshots, statistics and data files remain native; no manifest
 * or history is copied into Meta.
 *
 * <p>External JDBC/REST/Hadoop catalogs are created by their existing SDK
 * owners and are never routed through this class.</p>
 */
final class MetaIcebergCatalog extends BaseMetastoreCatalog implements SupportsNamespaces, AutoCloseable {
    private final String catalogName;
    private final ManagedTableCatalogAuthority authority;
    private final Supplier<Actor> actorSupplier;
    private final FileIO fileIO;
    private final Map<String, String> properties;
    private final String warehouseLocation;

    MetaIcebergCatalog(String catalogName, ManagedTableCatalogAuthority authority,
                       Supplier<Actor> actorSupplier, FileIO fileIO,
                       Map<String, String> properties, String warehouseLocation) {
        this.catalogName = requireText(catalogName, "catalog name");
        this.authority = Objects.requireNonNull(authority, "authority");
        this.actorSupplier = Objects.requireNonNull(actorSupplier, "actorSupplier");
        this.fileIO = Objects.requireNonNull(fileIO, "fileIO");
        this.properties = Map.copyOf(properties == null ? Map.of() : properties);
        this.warehouseLocation = requireText(warehouseLocation, "warehouse");
    }

    @Override
    public String name() {
        return catalogName;
    }

    @Override
    public void initialize(String name, Map<String, String> newProperties) {
        // Construction already binds the verified catalog identity; no implicit reconfiguration.
        if (name != null && !name.equals(catalogName)) {
            throw new IllegalArgumentException("Managed Iceberg catalog identity is immutable");
        }
    }

    FileIO io() {
        return fileIO;
    }

    ManagedTableCatalogAuthority authority() {
        return authority;
    }

    Actor actor() {
        Actor actor = actorSupplier.get();
        if (actor == null) {
            throw new NotAuthorizedException("Managed Iceberg catalog requires an authenticated session actor");
        }
        return actor;
    }

    Observation observe(Supplier<Observation> action) {
        try {
            return Objects.requireNonNull(action.get(), "managed catalog observation");
        } catch (SecurityException denied) {
            throw new NotAuthorizedException("Managed Iceberg catalog denied: %s", denied.getMessage());
        } catch (IllegalStateException unavailable) {
            throw new ServiceUnavailableException("Managed Iceberg catalog unavailable: %s",
                    unavailable.getMessage());
        }
    }

    @Override
    public Table loadTable(TableIdentifier identifier) {
        return managedTable(super.loadTable(identifier));
    }

    @Override
    public Table registerTable(TableIdentifier identifier, String metadataFileLocation) {
        return managedTable(super.registerTable(identifier, metadataFileLocation));
    }

    @Override
    public TableBuilder buildTable(TableIdentifier identifier, Schema schema) {
        return new BaseMetastoreCatalogTableBuilder(identifier, schema) {
            @Override
            public Table create() {
                return managedTable(super.create());
            }
        };
    }

    private Table managedTable(Table table) {
        if (table instanceof BaseMetadataTable) {
            return table; // Read-only SDK metadata views have no expiration or mutation entry point.
        }
        if (!(table instanceof BaseTable base) || !(base.operations() instanceof MetaIcebergTableOperations)) {
            throw new UnsupportedOperationException("Unexpected SDK table implementation for managed Meta Iceberg");
        }
        // Even a no-op SDK expiration refreshes the head before deleting files. A concurrent
        // metadata-only expiration must never become a physical purge through that refresh.
        return new ManagedTable(base, metricsReporter());
    }

    private static final class ManagedTable extends BaseTable {
        private static final long serialVersionUID = 1L;

        private ManagedTable(BaseTable base, org.apache.iceberg.metrics.MetricsReporter reporter) {
            super(base.operations(), base.name(), reporter);
        }

        @Override
        public ExpireSnapshots expireSnapshots() {
            throw MetaIcebergTableOperations.unsupportedExpiration();
        }

        // BaseTable's serialization hook is package-private and is not inherited here.
        @java.io.Serial
        private Object writeReplace() {
            return SerializableTable.copyOf(this);
        }
    }

    @Override
    protected TableOperations newTableOps(TableIdentifier tableIdentifier) {
        return new MetaIcebergTableOperations(this, tableIdentifier);
    }

    @Override
    protected String defaultWarehouseLocation(TableIdentifier table) {
        Namespace namespace = table.namespace();
        if (namespace.length() != 1) {
            throw new IllegalArgumentException("Managed Iceberg catalog supports one-level namespaces");
        }
        String base = stripTrailingSlash(warehouseLocation);
        return base + "/" + namespace.level(0) + "/" + table.name() + "-" + java.util.UUID.randomUUID();
    }

    @Override
    protected Map<String, String> properties() {
        return properties;
    }

    @Override
    public List<TableIdentifier> listTables(Namespace namespace) {
        String selected = namespaceName(namespace);
        Actor actor = actor();
        Observation observation = observe(() -> authority.listTables(actor, selected));
        if (!observation.present()) {
            throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
        }
        List<TableIdentifier> tables = new ArrayList<>(observation.tables().size());
        for (var table : observation.tables()) {
            tables.add(TableIdentifier.of(namespace, table.table()));
        }
        return tables;
    }

    @Override
    public boolean tableExists(TableIdentifier identifier) {
        String selected = namespaceName(identifier.namespace());
        Actor actor = actor();
        return observe(() -> authority.table(actor, selected, identifier.name())).present();
    }

    @Override
    public void renameTable(TableIdentifier from, TableIdentifier to) {
        String fromNamespace = namespaceName(from.namespace());
        String toNamespace = namespaceName(to.namespace());
        Actor actor = actor();
        Observation observation = observe(() -> authority.table(actor, fromNamespace, from.name()));
        if (!observation.present()) {
            throw new NoSuchTableException("Table does not exist: %s", from);
        }
        var current = observation.tables().get(0);
        Receipt receipt = authority.renameTable(actor, fromNamespace, from.name(), current.tableUuid(),
                current.headRevision(), current.metadataLocation(), toNamespace, to.name());
        requireApplied(receipt, "rename " + from + " to " + to);
    }

    @Override
    public boolean dropTable(TableIdentifier identifier, boolean purge) {
        // The one-argument SDK overload also requests physical deletion.
        // Removing a binding proves nothing about surviving readers or backups.
        if (purge) {
            throw new UnsupportedOperationException("Managed Meta Iceberg catalogs cannot purge table files");
        }
        return unbind(identifier, Optional.empty());
    }

    boolean dropSelectedTable(IcebergTableHandle handle) {
        return unbind(TableIdentifier.of(handle.schemaName(), handle.tableName()), Optional.of(handle));
    }

    private boolean unbind(TableIdentifier identifier, Optional<IcebergTableHandle> selected) {
        String namespace = namespaceName(identifier.namespace());
        Actor actor = actor();
        Observation observation = observe(() -> authority.table(actor, namespace, identifier.name()));
        if (!observation.present()) {
            return false;
        }
        if (observation.tables().size() != 1) {
            throw new ServiceUnavailableException("Malformed managed Iceberg table observation for %s", identifier);
        }
        var current = observation.tables().get(0);
        if (!namespace.equals(current.namespace()) || !identifier.name().equals(current.table())) {
            throw new ServiceUnavailableException("Managed Iceberg table identity differs for %s", identifier);
        }
        if (selected.isPresent()) {
            var handle = selected.orElseThrow();
            if (!current.location().equals(handle.tableLocation())
                    || !current.metadataLocation().equals(handle.metadataFileLocation())
                    || handle.formatMetadataJson().isBlank()
                    || !current.tableUuid().equals(TableMetadataParser.fromJson(
                            handle.metadataFileLocation(), handle.formatMetadataJson()).uuid())) {
                throw new CommitFailedException("Managed Iceberg table changed before drop: %s", identifier);
            }
        }
        Receipt receipt = authority.dropTable(actor, namespace, identifier.name(),
                current.tableUuid(), current.headRevision(), current.metadataLocation());
        requireApplied(receipt, "drop table " + identifier);
        return true;
    }

    @Override
    public void createNamespace(Namespace namespace, Map<String, String> metadata) {
        String selected = namespaceName(namespace);
        Actor actor = actor();
        Receipt receipt = authority.createNamespace(actor, selected,
                metadata == null ? Map.of() : metadata);
        switch (receipt.outcome()) {
            case APPLIED -> { }
            case CONFLICT -> throw new AlreadyExistsException("Namespace already exists: %s", namespace);
            case DENIED -> throw new NotAuthorizedException("Namespace creation denied: %s", namespace);
            case UNAVAILABLE, UNKNOWN -> throw new ServiceUnavailableException(
                    "Namespace creation unavailable: %s (%s)", namespace, receipt.detail());
            default -> throw new IllegalStateException("Unknown namespace creation outcome");
        }
    }

    @Override
    public List<Namespace> listNamespaces() {
        Actor actor = actor();
        Observation observation = observe(() -> authority.listNamespaces(actor));
        if (!observation.present()) {
            throw new ServiceUnavailableException("Managed Iceberg catalog %s is absent", catalogName);
        }
        List<Namespace> namespaces = new ArrayList<>(observation.namespaces().size());
        for (var namespace : observation.namespaces()) {
            namespaces.add(Namespace.of(namespace.namespace()));
        }
        return namespaces;
    }

    @Override
    public List<Namespace> listNamespaces(Namespace namespace) {
        if (namespace == null || namespace.isEmpty()) {
            return listNamespaces();
        }
        if (namespace.length() != 1) {
            throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
        }
        if (!namespaceExists(namespace)) {
            throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
        }
        return List.of();
    }

    @Override
    public boolean namespaceExists(Namespace namespace) {
        if (namespace == null || namespace.length() != 1) {
            return false;
        }
        Actor actor = actor();
        String selected = namespace.level(0);
        return observe(() -> authority.namespace(actor, selected)).present();
    }

    @Override
    public Map<String, String> loadNamespaceMetadata(Namespace namespace) {
        return namespaceProperties(namespace).properties();
    }

    NamespaceProperties namespaceProperties(Namespace namespace) {
        String selected = namespaceName(namespace);
        Actor actor = actor();
        Observation observation = observe(() -> authority.namespace(actor, selected));
        if (!observation.present()) {
            throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
        }
        if (observation.namespaces().size() != 1 || !observation.tables().isEmpty()
                || !selected.equals(observation.namespaces().get(0).namespace())) {
            throw new ServiceUnavailableException("Mismatched namespace observation: %s", namespace);
        }
        return new NamespaceProperties(actor, observation.namespaces().get(0));
    }

    @Override
    public boolean dropNamespace(Namespace namespace) throws NamespaceNotEmptyException {
        String selected = namespaceName(namespace);
        Actor actor = actor();
        Observation observation = observe(() -> authority.namespace(actor, selected));
        if (!observation.present()) {
            return false;
        }
        Observation tables = observe(() -> authority.listTables(actor, selected));
        if (!tables.tables().isEmpty()) {
            throw new NamespaceNotEmptyException("Namespace is not empty: %s", namespace);
        }
        Receipt receipt = authority.dropNamespace(actor, selected, observation.namespaces().get(0).revision());
        switch (receipt.outcome()) {
            case APPLIED -> {
                return true;
            }
            case CONFLICT -> throw new CommitFailedException("Namespace changed during drop: %s", namespace);
            case DENIED -> throw new NotAuthorizedException("Namespace drop denied: %s", namespace);
            case UNAVAILABLE, UNKNOWN -> throw new ServiceUnavailableException(
                    "Namespace drop unavailable: %s (%s)", namespace, receipt.detail());
            default -> throw new IllegalStateException("Unknown namespace drop outcome");
        }
    }

    @Override
    public boolean setProperties(Namespace namespace, Map<String, String> updates) {
        return namespaceProperties(namespace).apply(updates == null ? Map.of() : updates, List.of());
    }

    @Override
    public boolean removeProperties(Namespace namespace, Set<String> removals) {
        return namespaceProperties(namespace).apply(
                Map.of(), removals == null ? List.of() : new ArrayList<>(removals));
    }

    /** The observed properties and their CAS always use the same actor and revision. */
    final class NamespaceProperties {
        private final Actor actor;
        private final ManagedTableCatalogAuthority.Namespace binding;

        private NamespaceProperties(Actor actor, ManagedTableCatalogAuthority.Namespace binding) {
            this.actor = actor;
            this.binding = binding;
        }

        Map<String, String> properties() {
            return binding.properties();
        }

        boolean apply(Map<String, String> updates, List<String> removals) {
            String name = binding.namespace();
            Receipt receipt = authority.alterNamespace(actor, name, binding.revision(), updates, removals);
            return switch (receipt.outcome()) {
                case APPLIED -> {
                    if (binding.revision() == Long.MAX_VALUE || receipt.namespaceRevision() != binding.revision() + 1
                            || receipt.headRevision() != 0 || receipt.metadataLocation() != null) {
                        throw new ServiceUnavailableException("Invalid namespace update receipt: %s", name);
                    }
                    yield true;
                }
                case CONFLICT -> throw new CommitFailedException(
                        "Namespace changed during property update: %s", name);
                case DENIED -> throw new NotAuthorizedException("Namespace update denied: %s", name);
                case UNAVAILABLE, UNKNOWN -> throw new ServiceUnavailableException(
                        "Namespace update unavailable: %s (%s)", name, receipt.detail());
            };
        }
    }

    private static String namespaceName(Namespace namespace) {
        if (namespace == null || namespace.length() != 1 || namespace.level(0).isBlank()) {
            throw new IllegalArgumentException("Managed Iceberg catalog requires one-level namespace");
        }
        return namespace.level(0);
    }

    private static String stripTrailingSlash(String value) {
        String result = value;
        while (result.length() > 1 && result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Managed Iceberg catalog " + name + " is required");
        }
        return value;
    }

    static void requireApplied(Receipt receipt, String action) {
        switch (receipt.outcome()) {
            case APPLIED -> {
                return;
            }
            case CONFLICT -> throw new CommitFailedException(
                    "Managed Meta catalog compare-and-set conflict during %s", action);
            case DENIED -> throw new NotAuthorizedException(
                    "Managed Meta catalog denied %s (%s)", action, receipt.detail());
            case UNAVAILABLE, UNKNOWN -> throw new ServiceUnavailableException(
                    "Managed Meta catalog authority unavailable during %s (%s)", action, receipt.detail());
            default -> throw new IllegalStateException("Unknown managed Meta catalog mutation outcome");
        }
    }

    @Override
    public void close() {
        // FileIO is owned and closed by the enclosing connector/factory.
    }
}
