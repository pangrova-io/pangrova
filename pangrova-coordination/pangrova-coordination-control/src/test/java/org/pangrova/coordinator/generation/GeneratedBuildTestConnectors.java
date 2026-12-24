package org.pangrova.coordinator.generation;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

/** Leaf split/SDK contract data; not authorization or Native execution proof. */
public final class GeneratedBuildTestConnectors {
    private static final String SNAPSHOT = "41";

    private GeneratedBuildTestConnectors() {}

    static List<ConnectorTableMetadata.Column> sdkColumns() {
        return List.of(new ConnectorTableMetadata.Column("title", PangrovaType.VARCHAR),
                new ConnectorTableMetadata.Column("body", PangrovaType.VARCHAR),
                new ConnectorTableMetadata.Column("embedding", PangrovaType.VARBINARY));
    }

    /** Stable field declaration used by the selected-snapshot fixture, not the generic opaque connector path. */
    public static List<ConnectorTableMetadata.Column> exactSnapshotColumns() {
        return List.of(new ConnectorTableMetadata.Column("title", PangrovaType.VARCHAR, OptionalInt.of(1)),
                new ConnectorTableMetadata.Column("body", PangrovaType.VARCHAR, OptionalInt.of(2)),
                new ConnectorTableMetadata.Column("embedding", PangrovaType.VARBINARY, OptionalInt.of(3)));
    }

    public static final class SnapshotConnector implements Connector {
        private final ConnectorMetadata metadata;
        private final String snapshot;
        private final String connectorId;
        private final Runnable beforeEnumeration;
        private final AtomicInteger enumerations = new AtomicInteger();

        SnapshotConnector(Map<String, String> properties) {
            this(properties, SNAPSHOT, () -> {});
        }

        public SnapshotConnector(Map<String, String> properties, String snapshot, Runnable beforeEnumeration) {
            this(properties, snapshot, beforeEnumeration, sdkColumns());
        }

        SnapshotConnector(Map<String, String> properties, String snapshot, Runnable beforeEnumeration,
                List<ConnectorTableMetadata.Column> columns) {
            this(properties, snapshot, beforeEnumeration, columns, "fixture", "test");
        }

        SnapshotConnector(Map<String, String> properties, String snapshot, Runnable beforeEnumeration,
                List<ConnectorTableMetadata.Column> columns, String format, String connectorId) {
            this.metadata = new SnapshotConnectorMetadata(properties, snapshot, columns, format);
            this.snapshot = snapshot;
            this.connectorId = connectorId;
            this.beforeEnumeration = beforeEnumeration;
        }

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            return metadata;
        }

        @Override
        public ConnectorSplitManager getSplitManager() {
            return (transaction, session, table, dynamicFilter, constraint) -> {
                beforeEnumeration.run();
                enumerations.incrementAndGet();
                return new FixedSplitSource(List.of(split(0, snapshot, connectorId), split(1, snapshot, connectorId)));
            };
        }

        public int enumerations() {
            return enumerations.get();
        }

        void evolveCurrentDeclaration(List<ConnectorTableMetadata.Column> fields) {
            ((SnapshotConnectorMetadata) metadata).currentColumns = List.copyOf(fields);
        }

        @Override
        public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException();
        }
    }

    static final class SnapshotConnectorMetadata implements ConnectorMetadata {
        private static final PhysicalSourceOwner FIXTURE_PHYSICAL_OWNER =
                new PhysicalSourceOwner("a".repeat(64));
        private final Map<String, String> properties;
        private final String snapshot;
        private final List<ConnectorTableMetadata.Column> columns;
        private final TableIdentity physicalIdentity;
        private volatile List<ConnectorTableMetadata.Column> currentColumns;

        private SnapshotConnectorMetadata(Map<String, String> properties, String snapshot,
                List<ConnectorTableMetadata.Column> columns, String format) {
            this.properties = Map.copyOf(properties);
            this.snapshot = snapshot;
            this.columns = withFieldIds(columns);
            this.physicalIdentity = new TableIdentity(format, "documents-owner", "/fixture/documents", "schema-v1");
            this.currentColumns = this.columns;
        }
        @Override
        public ConnectorTableHandle getTableHandle(
                ConnectorSession session, SchemaTableName tableName) {
            return new SnapshotTableHandle("");
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(
                ConnectorSession session, ConnectorTableHandle table) {
            var selected = ((SnapshotTableHandle) table).snapshot().isBlank() ? currentColumns : columns;
            return new ConnectorTableMetadata(
                    new SchemaTableName("sales", "documents"),
                    selected.stream().map(ConnectorTableMetadata.Column::name).toList(),
                    selected, properties);
        }

        private static List<ConnectorTableMetadata.Column> withFieldIds(
                List<ConnectorTableMetadata.Column> original) {
            return java.util.stream.IntStream.range(0, original.size()).mapToObj(i -> {
                var field = original.get(i);
                return new ConnectorTableMetadata.Column(field.name(), field.type(),
                        field.fieldId().isPresent() ? field.fieldId() : OptionalInt.of(i + 1),
                        field.parameterizedType(), field.writeDefault());
            }).toList();
        }

        @Override
        public ConnectorReadSelection bindRead(ConnectorSession session, ConnectorTableHandle table) {
            String selected = ((SnapshotTableHandle) table).snapshot();
            if (selected.isBlank()) {
                selected = snapshot;
            }
            boolean empty = SnapshotGenerationSplitPlanner.EMPTY_SNAPSHOT.equals(selected);
            OptionalLong snapshotId;
            try {
                snapshotId = empty ? OptionalLong.empty() : OptionalLong.of(Long.parseLong(selected));
            } catch (NumberFormatException opaque) {
                return ConnectorMetadata.super.bindRead(session, table);
            }
            if (!selected.equals(snapshot)) {
                throw new IllegalArgumentException("Fixture selected a different snapshot");
            }
            var fields = columns;
            var declaration = new ConnectorTableReadMetadata(new ConnectorTableMetadata(
                    new SchemaTableName("sales", "documents"), fields.stream()
                    .map(ConnectorTableMetadata.Column::name).toList(), fields, properties),
                    TableDeclarationEvidence.EXACT);
            // An empty selection still proves its physical owner, and its source identity is that owner.
            String sourceIdentity = empty ? FIXTURE_PHYSICAL_OWNER.identity() : selected;
            return new ConnectorReadSelection(new SnapshotTableHandle(selected), declaration,
                    empty ? new TableStatistics(0, 0) : TableStatistics.UNKNOWN,
                    empty ? ReadSnapshotState.EMPTY : ReadSnapshotState.SNAPSHOT, snapshotId, sourceIdentity,
                    Optional.of(new ConnectorReadSchemaIdentity(
                            physicalIdentity,
                            "fixture.field-ids", fields, FieldIdStability.NON_REUSABLE_NAMESPACE)),
                    Optional.empty(), Optional.of(FIXTURE_PHYSICAL_OWNER));
        }

        private final java.util.Set<org.pangrova.connector.api.index.SnapshotPinReference> retained =
                new java.util.HashSet<>();

        @Override
        public Optional<org.pangrova.connector.api.metadata.SnapshotPinProvider> getRetainedSnapshotPinProvider(
                ConnectorSession session) {
            return Optional.of(new RetainedFixturePins());
        }

        private final class RetainedFixturePins implements org.pangrova.connector.api.metadata.SnapshotPinProvider {
            private void require(String token,
                    org.pangrova.connector.api.index.SnapshotPinOwner owner, TableIdentity expected) {
                if (!snapshot.equals(token) || !expected.equals(physicalIdentity)
                        || !owner.indexId().startsWith("generated-value-generation:")) {
                    throw new IllegalStateException("Fixture retained identity differs");
                }
            }

            @Override
            public void pinRetainedSnapshot(String catalog, String schema, String table, String token,
                    org.pangrova.connector.api.index.SnapshotPinOwner owner, TableIdentity expected) {
                require(token, owner, expected);
                retained.add(new org.pangrova.connector.api.index.SnapshotPinReference(token, owner));
            }

            @Override
            public void validateRetainedSnapshot(String catalog, String schema, String table, String token,
                    org.pangrova.connector.api.index.SnapshotPinOwner owner, TableIdentity expected) {
                require(token, owner, expected);
                if (!retained.contains(new org.pangrova.connector.api.index.SnapshotPinReference(token, owner))) {
                    throw new IllegalStateException("Fixture retained owner missing");
                }
            }

            @Override
            public void unpinRetainedSnapshot(String catalog, String schema, String table, String token,
                    org.pangrova.connector.api.index.SnapshotPinOwner owner, TableIdentity expected) {
                require(token, owner, expected);
                retained.remove(new org.pangrova.connector.api.index.SnapshotPinReference(token, owner));
            }

            @Override public void pinSnapshot(String c, String s, String t, String token,
                    org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                throw new UnsupportedOperationException("No fixture index owner");
            }
            @Override public void validateSnapshotPin(String c, String s, String t, String token,
                    org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                throw new UnsupportedOperationException("No fixture index owner");
            }
            @Override public void unpinSnapshot(String c, String s, String t, String token,
                    org.pangrova.connector.api.index.SnapshotPinOwner owner) {
                throw new UnsupportedOperationException("No fixture index owner");
            }
            @Override public List<String> getPinnedSnapshots(String c, String s, String t) {
                return retained.stream().map(org.pangrova.connector.api.index.SnapshotPinReference::snapshotToken)
                        .distinct().toList();
            }
            @Override public List<org.pangrova.connector.api.index.SnapshotPinReference> getSnapshotPinsForIndex(
                    String c, String s, String t, String id) {
                return retained.stream().filter(pin -> pin.owner().indexId().equals(id)).toList();
            }
        }

        @Override
        public Optional<org.pangrova.connector.api.metadata.ConnectorIndexCapabilities> getScopedIndexSupport(
                ConnectorSession session) {
            java.util.Objects.requireNonNull(session, "The selected source requires the caller's session");
            return Optional.of(new org.pangrova.connector.api.metadata.ConnectorIndexCapabilities() {
                @Override
                public Optional<PhysicalSourceOwner> validateSelectedSourceOwner(ConnectorReadSelection source) {
                    return source.physicalOwner();
                }
            });
        }

        @Override
        public void validateReadBinding(ConnectorSession session, ConnectorReadSelection selected) {
            if (!selected.equals(bindRead(session, selected.handle()))) {
                throw new IllegalStateException("Fixture selected source changed");
            }
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(
                ConnectorSession session, ConnectorTableHandle table) {
            return Map.of();
        }

        @Override
        public TableStatistics getTableStatistics(
                ConnectorSession session, ConnectorTableHandle table) {
            return TableStatistics.UNKNOWN;
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            return List.of("sales");
        }

        @Override
        public List<SchemaTableName> listTables(
                ConnectorSession session, Optional<String> schemaName) {
            return List.of(new SchemaTableName("sales", "documents"));
        }

        @Override
        public void createSchema(
                ConnectorSession session, String schemaName, Map<String, String> schemaProperties) {
            throw new UnsupportedOperationException("createSchema not supported");
        }

        @Override
        public Optional<Map<String, String>> schemaProperties(
                ConnectorSession session, String schemaName) {
            if (!listSchemaNames(session).contains(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            return Optional.empty();
        }
    }

    public static final class FixedCatalogRegistry extends CatalogRegistry {
        private final CatalogHandle handle;

        public FixedCatalogRegistry(CatalogHandle handle) {
            super(memoryTableStores(), null);
            this.handle = handle;
        }

        @Override
        public CatalogHandle getCatalog(String name) {
            if (!"lake".equals(name)) {
                throw new IllegalArgumentException("unknown catalog " + name);
            }
            return handle;
        }

        @Override
        public CatalogDescriptor requireVisibleDescriptor(String name, String tenant) {
            var descriptor = getCatalog(name).getDescriptor();
            if (!descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant)) {
                throw new IllegalStateException("Fixture catalog is not visible to tenant");
            }
            return descriptor;
        }

        @Override
        public List<String> listCatalogNames() {
            return List.of("lake");
        }
    }

    record SnapshotTableHandle(String snapshot) implements ConnectorTableHandle {
        @Override
        public ConnectorTableHandle withTimeTravelSnapshot(String snapshotToken) {
            return new SnapshotTableHandle(snapshotToken);
        }
    }

    record SnapshotSplit(org.pangrova.protocol.v2.DataSplit data)
            implements org.pangrova.protocol.source.CanonicalConnectorSplit {
        @Override
        public org.pangrova.protocol.v2.DataSplit toDataSplit() {
            return data;
        }
    }

    private static SnapshotSplit split(int ordinal, String snapshot, String connectorId) {
        var dataSplit = DataSplitProtoCodec.buildFileSplit(
                new DataSplitProtoCodec.FileSplitInput(
                        connectorId, "lake.sales.documents", snapshot,
                        "object-" + ordinal,
                        "s3://bucket/object-" + ordinal + ".parquet",
                        0, 1024, Map.of(),
                        FileSplitDetail.newBuilder()
                                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                                .build()));
        return new SnapshotSplit(dataSplit);
    }

    static final class FixedSplitSource implements ConnectorSplitSource {
        private List<ConnectorSplit> remaining;

        private FixedSplitSource(List<? extends ConnectorSplit> splits) {
            this.remaining = List.copyOf(splits);
        }

        @Override
        public List<ConnectorSplit> getNextBatch(int maxSize) {
            List<ConnectorSplit> result = remaining.stream().limit(maxSize).toList();
            remaining = remaining.subList(result.size(), remaining.size());
            return result;
        }

        @Override
        public boolean isFinished() {
            return remaining.isEmpty();
        }

        @Override
        public void close() {
            remaining = List.of();
        }
    }
}
