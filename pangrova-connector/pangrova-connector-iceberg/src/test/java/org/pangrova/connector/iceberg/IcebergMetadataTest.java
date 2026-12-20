package org.pangrova.connector.iceberg;

import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.connector.api.enums.SnapshotReferenceType;
import org.pangrova.connector.api.enums.RetainedSnapshotUse;
import org.pangrova.connector.iceberg.handle.IcebergColumnHandle;
import org.pangrova.connector.iceberg.handle.IcebergTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergSystemTableHandle;
import org.pangrova.connector.iceberg.handle.IcebergSystemTableSplit;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.SystemTableSplitDetail;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SnapshotReference;
import org.pangrova.connector.api.enums.ConditionalBranchDropResult;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration test for IcebergMetadata using real HadoopCatalog on local filesystem.
 * Validates: Requirements 30.1, 30.2, 30.3, 30.4, 30.5.
 */
class IcebergMetadataTest {

    @TempDir
    Path warehouse;

    private Catalog catalog;
    private IcebergMetadata metadata;

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return java.util.Optional.empty();
        }

        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of("test_catalog"); }
        @Override public Optional<String> getSchema() { return Optional.empty(); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
    };

    private static final Schema TEST_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()),
            Types.NestedField.optional(3, "amount", Types.DoubleType.get()));

    @BeforeEach
    void setUp() {
        HadoopTestGuard.assumeHadoopCompatible();
        catalog = createHadoopCatalog();
        metadata = new IcebergMetadata(catalog, "test_catalog");
    }

    @Test
    void snapshotExpirationDeclaresCountAndCutoff() {
        createNamespace("db");
        catalog.createTable(TableIdentifier.of("db", "expiration"), TEST_SCHEMA);
        var handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "expiration"));
        assertThat(metadata.snapshotExpirationArgumentPolicy(SESSION, handle)).contains(
                org.pangrova.connector.api.metadata.SnapshotExpirationArgumentPolicy.countAndCutoff());
    }

    @Test
    void ordinaryTableRetainsItsDeclaredCapabilitiesAndSchemaEvolution() {
        createNamespace("db");
        var tableId = TableIdentifier.of("db", "ordinary");
        catalog.createTable(tableId, TEST_SCHEMA);
        var handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "ordinary"));
        assertThat(handle.capabilities()).isEqualTo(IcebergTableHandle.CAPABILITIES);
        assertThat(metadata.getTableCapabilities(SESSION, handle)).isEqualTo(IcebergTableHandle.CAPABILITIES);
        metadata.addColumn(SESSION, handle, "region", PangrovaType.VARCHAR);
        assertThat(catalog.loadTable(tableId).schema().findField("region")).isNotNull();
    }

    @Test
    void retainedSnapshotUsesFollowTheActualSdkSelection() {
        createNamespace("db");
        var table = catalog.createTable(TableIdentifier.of("db", "dataset_input"), TEST_SCHEMA);
        var name = new SchemaTableName("db", "dataset_input");
        var empty = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION, name));
        assertThat(metadata.retainedSnapshotUses(SESSION, empty)).isEmpty();
        appendSyntheticFile(table, "first.parquet");
        var selected = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION, name));
        metadata.validateReadBinding(SESSION, selected);
        assertThat(selected.snapshotId()).hasValue(table.currentSnapshot().snapshotId());
        assertThat(metadata.retainedSnapshotUses(SESSION, selected)).containsExactlyInAnyOrder(
                RetainedSnapshotUse.DIRECT_READ, RetainedSnapshotUse.MATERIALIZATION_INPUT);
    }

    @Test
    void retainedReadCapabilityFollowsTheSnapshotSelector() {
        createNamespace("db");
        var tableId = TableIdentifier.of("db", "retained");
        catalog.createTable(tableId, TEST_SCHEMA);
        var handle = (IcebergTableHandle) metadata.getTableHandle(SESSION, new SchemaTableName("db", "retained"));
        var retained = handle.asRetainedReadOnly();
        assertThat(retained.capabilities()).isEqualTo(IcebergTableHandle.RETAINED_READ_CAPABILITIES);
        assertThat(retained.withSnapshotId(1).withLimit(10).capabilities())
                .isEqualTo(IcebergTableHandle.RETAINED_READ_CAPABILITIES);
        assertThat(retained.capabilities().supportsSnapshotIsolation()).isTrue();
        assertThat(retained.capabilities().supportsWrite()).isFalse();
        assertThat(retained.capabilities().allowedMaintenanceOperations()).isEmpty();
        assertThat(retained.capabilities().systemTables()).isEmpty();
        assertThat(handle.capabilities()).isEqualTo(IcebergTableHandle.CAPABILITIES);
    }

    @Test
    void listSchemaNames_returnsCreatedNamespaces() {
        createNamespace("sales");
        createNamespace("analytics");

        List<String> schemas = metadata.listSchemaNames(SESSION);

        assertThat(schemas).containsExactlyInAnyOrder("sales", "analytics");
    }

    @Test
    void listSchemaNames_emptyWhenNoNamespaces() {
        List<String> schemas = metadata.listSchemaNames(SESSION);
        assertThat(schemas).isEmpty();
    }

    @Test
    void listTables_returnsTablesInSchema() {
        createNamespace("db");
        catalog.createTable(TableIdentifier.of("db", "orders"), TEST_SCHEMA);
        catalog.createTable(TableIdentifier.of("db", "customers"), TEST_SCHEMA);

        List<SchemaTableName> tables = metadata.listTables(SESSION, Optional.of("db"));

        assertThat(tables).containsExactlyInAnyOrder(
                new SchemaTableName("db", "orders"),
                new SchemaTableName("db", "customers"));
    }

    @Test
    void listTables_emptyForNonexistentSchema() {
        List<SchemaTableName> tables = metadata.listTables(SESSION, Optional.of("nonexistent"));
        assertThat(tables).isEmpty();
    }

    @Test
    void getTableHandle_returnsHandleWithMetadataSnapshot() {
        createNamespace("db");
        catalog.createTable(TableIdentifier.of("db", "orders"), TEST_SCHEMA);

        ConnectorTableHandle handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "orders"));

        assertThat(handle).isNotNull().isInstanceOf(IcebergTableHandle.class);
        IcebergTableHandle icebergHandle = (IcebergTableHandle) handle;
        assertThat(icebergHandle.schemaName()).isEqualTo("db");
        assertThat(icebergHandle.tableName()).isEqualTo("orders");
        assertThat(icebergHandle.tableLocation()).isNotBlank();
        assertThat(icebergHandle.schemaJson()).isNotBlank();
    }

    @Test
    void getTableHandle_returnsNullForNonexistentTable() {
        createNamespace("db");

        ConnectorTableHandle handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "missing"));

        assertThat(handle).isNull();
    }

    @Test
    void namedDeclarationLoadsCurrentTableOnceAndDoesNotRetainItsHandle() {
        createNamespace("db");
        var id = TableIdentifier.of("db", "orders");
        var name = new SchemaTableName("db", "orders");
        catalog.createTable(id, TEST_SCHEMA);

        var loads = new AtomicLong();
        var observed = (Catalog) Proxy.newProxyInstance(Catalog.class.getClassLoader(), new Class<?>[] {Catalog.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("loadTable")) loads.incrementAndGet();
                    try {
                        return method.invoke(catalog, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
        var connector = new IcebergMetadata(observed, "test_catalog");
        var oldHandle = connector.getTableHandle(SESSION, name);
        var oldDeclaration = connector.getTableMetadata(SESSION, oldHandle);
        assertThat(loads).hasValue(2);

        loads.set(0);
        assertThat(connector.describeNamedTable(SESSION, name)).contains(oldDeclaration);
        assertThat(loads).hasValue(1);

        catalog.loadTable(id).updateSchema().addColumn("region", Types.StringType.get()).commit();
        assertThat(connector.describeNamedTable(SESSION, name)).hasValueSatisfying(after ->
                assertThat(after.columns()).containsExactly("id", "name", "amount", "region"));
        assertThat(catalog.dropTable(id)).isTrue();
        assertThat(connector.describeNamedTable(SESSION, name)).isEmpty();
        assertThat(loads).hasValue(3);
    }

    @Test
    void dropTableReportsUnestablishedOutcomeInsteadOfSuccessfulMutation() {
        createNamespace("db");
        var id = TableIdentifier.of("db", "orders");
        var name = new SchemaTableName("db", "orders");
        catalog.createTable(id, TEST_SCHEMA);
        var handle = metadata.getTableHandle(SESSION, name);

        metadata.dropTable(SESSION, handle);
        assertThat(metadata.getTableHandle(SESSION, name)).isNull();
        assertThatThrownBy(() -> metadata.dropTable(SESSION, handle))
                .isInstanceOfSatisfying(org.pangrova.connector.api.exception.ConnectorException.class,
                        failure -> assertThat(failure.getErrorCode()).isEqualTo(
                                org.pangrova.common.enums.PangrovaErrorCode.CONNECTOR_DDL_FAILED));
    }

    @Test
    void getTableHandle_observesExternalDropAndRecreateImmediately() {
        createNamespace("db");
        TableIdentifier id = TableIdentifier.of("db", "orders");
        SchemaTableName name = new SchemaTableName("db", "orders");
        catalog.createTable(id, TEST_SCHEMA);
        IcebergTableHandle original = (IcebergTableHandle) metadata.getTableHandle(SESSION, name);
        assertThat(original).isNotNull();

        assertThat(catalog.dropTable(id)).isTrue();
        assertThat(metadata.getTableHandle(SESSION, name)).isNull();

        catalog.createTable(id, new Schema(
                Types.NestedField.required(1, "replacement_id", Types.LongType.get())));
        IcebergTableHandle replacement = (IcebergTableHandle) metadata.getTableHandle(SESSION, name);
        assertThat(replacement).isNotNull();
        assertThat(replacement.schemaJson()).isNotEqualTo(original.schemaJson());
    }

    @Test
    void getTableMetadata_returnsTypedColumns() {
        createNamespace("db");
        catalog.createTable(TableIdentifier.of("db", "orders"), TEST_SCHEMA);
        ConnectorTableHandle handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "orders"));

        ConnectorTableMetadata tableMetadata = metadata.getTableMetadata(SESSION, handle);

        assertThat(tableMetadata.table()).isEqualTo(new SchemaTableName("db", "orders"));
        assertThat(tableMetadata.columns()).containsExactly("id", "name", "amount");
        assertThat(tableMetadata.typedColumns()).hasSize(3);
        assertTypedColumn(tableMetadata.typedColumns().get(0), "id", PangrovaType.BIGINT, 1);
        assertTypedColumn(tableMetadata.typedColumns().get(1), "name", PangrovaType.VARCHAR, 2);
        assertTypedColumn(tableMetadata.typedColumns().get(2), "amount", PangrovaType.DOUBLE, 3);
    }

    @Test
    void getColumnHandles_returnsHandlesWithFieldIds() {
        createNamespace("db");
        catalog.createTable(TableIdentifier.of("db", "orders"), TEST_SCHEMA);
        ConnectorTableHandle handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", "orders"));

        Map<String, ColumnHandle> columns = metadata.getColumnHandles(SESSION, handle);

        assertThat(columns).hasSize(3).containsKeys("id", "name", "amount");
        assertColumnHandle(columns.get("id"), 1, "id", PangrovaType.BIGINT);
        assertColumnHandle(columns.get("name"), 2, "name", PangrovaType.VARCHAR);
        assertColumnHandle(columns.get("amount"), 3, "amount", PangrovaType.DOUBLE);
    }

    @Test
    void listSnapshotReferences_readsCatalogMetadataWithoutSystemTableRows() {
        createNamespace("db");
        var table = catalog.createTable(TableIdentifier.of("db", "orders"), TEST_SCHEMA);
        var append = table.newFastAppend();
        // A branch can be created only after the first snapshot exists.
        var dataFile = org.apache.iceberg.DataFiles.builder(table.spec())
                .withPath(table.location() + "/data/refs.parquet")
                .withFormat(org.apache.iceberg.FileFormat.PARQUET)
                .withRecordCount(1)
                .withFileSizeInBytes(32)
                .build();
        append.appendFile(dataFile).commit();
        long snapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("feature", snapshotId).createTag("release", snapshotId).commit();

        ConnectorTableHandle handle = metadata.getTableHandle(
                SESSION, new SchemaTableName("db", "orders"));
        assertThat(metadata.listSnapshotReferences(SESSION, handle)).containsExactlyInAnyOrder(
                new SnapshotReference("main", SnapshotReferenceType.BRANCH, snapshotId),
                new SnapshotReference("feature", SnapshotReferenceType.BRANCH, snapshotId),
                new SnapshotReference("release", SnapshotReferenceType.TAG, snapshotId));
    }

    @Test
    void resolvesOnlyReferencesOfTheRequestedKind() {
        createNamespace("db");
        var tableName = new SchemaTableName("db", "orders");
        var table = catalog.createTable(TableIdentifier.of("db", "orders"), TEST_SCHEMA);
        appendSyntheticFile(table, "first.parquet");
        long snapshot = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("feature", snapshot).createTag("release", snapshot).commit();

        assertThat(metadata.resolveRefSnapshotId(SESSION, tableName, "BRANCH", "feature")).hasValue(snapshot);
        assertThat(metadata.resolveRefSnapshotId(SESSION, tableName, "TAG", "release")).hasValue(snapshot);
        assertThat(metadata.resolveRefSnapshotId(SESSION, tableName, "BRANCH", "release")).isEmpty();
        assertThat(metadata.resolveRefSnapshotId(SESSION, tableName, "TAG", "feature")).isEmpty();
        assertThat(metadata.resolveRefSnapshotId(SESSION, tableName, "TAG", "missing")).isEmpty();
    }

    @Test
    void listSnapshotReferences_emptyTableReturnsEmptyCatalogList() {
        createNamespace("db");
        catalog.createTable(TableIdentifier.of("db", "empty_orders"), TEST_SCHEMA);
        ConnectorTableHandle handle = metadata.getTableHandle(
                SESSION, new SchemaTableName("db", "empty_orders"));

        assertThat(metadata.listSnapshotReferences(SESSION, handle)).isEmpty();
    }

    @Test
    void conditionalBranchDropDoesNotDeleteBranchAdvancedSinceListing() {
        createNamespace("db");
        var identifier = TableIdentifier.of("db", "orders");
        var table = catalog.createTable(identifier, TEST_SCHEMA);
        appendSyntheticFile(table, "first.parquet");
        long observedSnapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("feature", observedSnapshotId)
                .createTag("release", observedSnapshotId).commit();
        ConnectorTableHandle handle = metadata.getTableHandle(
                SESSION, new SchemaTableName("db", "orders"));

        appendSyntheticFile(table, "second.parquet");
        long advancedSnapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().replaceBranch("feature", advancedSnapshotId).commit();

        assertThat(metadata.dropBranchIfSnapshotMatches(
                SESSION, handle, "feature", observedSnapshotId))
                .isEqualTo(ConditionalBranchDropResult.REF_CHANGED);
        assertThat(catalog.loadTable(identifier).refs().get("feature").snapshotId())
                .isEqualTo(advancedSnapshotId);
        assertThat(metadata.dropBranchIfSnapshotMatches(
                SESSION, handle, "release", observedSnapshotId))
                .isEqualTo(ConditionalBranchDropResult.REF_CHANGED);
        assertThat(metadata.dropBranchIfSnapshotMatches(
                SESSION, handle, "main", advancedSnapshotId))
                .isEqualTo(ConditionalBranchDropResult.REF_CHANGED);
        assertThat(metadata.dropBranchIfSnapshotMatches(
                SESSION, handle, "feature", advancedSnapshotId))
                .isEqualTo(ConditionalBranchDropResult.RETRYABLE_CONFLICT);
        var fresh = metadata.getTableHandle(SESSION, new SchemaTableName("db", "orders"));
        assertThat(metadata.dropBranchIfSnapshotMatches(
                SESSION, fresh, "feature", advancedSnapshotId))
                .isEqualTo(ConditionalBranchDropResult.DROPPED);
        assertThat(catalog.loadTable(identifier).refs()).containsKey("release").doesNotContainKey("feature");
    }

    @Test
    void conditionalBranchDropReturnsConflictAndUnknownWithoutReplayingCommit() {
        createNamespace("db");
        var identifier = TableIdentifier.of("db", "orders");
        var table = catalog.createTable(identifier, TEST_SCHEMA);
        appendSyntheticFile(table, "first.parquet");
        long snapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("feature", snapshotId).commit();
        IcebergTableHandle handle = (IcebergTableHandle) metadata.getTableHandle(
                SESSION, new SchemaTableName("db", "orders"));

        assertThat(IcebergRefOperations.dropBranchIfSnapshotMatches(
                operationsWithFailingCommit(table, new CommitFailedException("simulated conflict")),
                handle, "feature", snapshotId))
                .isEqualTo(ConditionalBranchDropResult.RETRYABLE_CONFLICT);
        assertThat(IcebergRefOperations.dropBranchIfSnapshotMatches(
                operationsWithFailingCommit(table,
                        new CommitStateUnknownException(new IllegalStateException("lost acknowledgement"))),
                handle, "feature", snapshotId))
                .isEqualTo(ConditionalBranchDropResult.COMMIT_STATE_UNKNOWN);
        assertThat(catalog.loadTable(identifier).refs()).containsKey("feature");
    }

    @Test
    void conditionalBranchDropFailsClosedForUnverifiedCatalogOperations() {
        createNamespace("db");
        var table = catalog.createTable(TableIdentifier.of("db", "orders"), TEST_SCHEMA);
        appendSyntheticFile(table, "first.parquet");
        long snapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("feature", snapshotId).commit();
        IcebergTableHandle handle = (IcebergTableHandle) metadata.getTableHandle(
                SESSION, new SchemaTableName("db", "orders"));

        Table unverifiedTable = tableWithOperations(
                operationsWithFailingCommit(table, new CommitFailedException("must not commit")));
        assertThatThrownBy(() -> IcebergRefOperations.dropBranchIfSnapshotMatches(
                catalog, unverifiedTable, handle, "feature", snapshotId))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("not verified");
        assertThat(catalog.loadTable(TableIdentifier.of("db", "orders")).refs())
                .containsKey("feature");
    }

    @Test
    void conditionalBranchDropFailsClosedForUnverifiedStorage() {
        createNamespace("db");
        var identifier = TableIdentifier.of("db", "orders");
        var table = catalog.createTable(identifier, TEST_SCHEMA);
        appendSyntheticFile(table, "first.parquet");
        long snapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("feature", snapshotId).commit();
        IcebergTableHandle handle = (IcebergTableHandle) metadata.getTableHandle(
                SESSION, new SchemaTableName("db", "orders"));

        for (String location : List.of("s3://bucket/table", "s3a://bucket/table",
                "gs://bucket/table", "abfs://container/table", "hdfs://namenode/table")) {
            assertThatThrownBy(() -> IcebergRefOperations.dropBranchIfSnapshotMatches(
                    catalog, tableWithOperations(((HasTableOperations) table).operations(), location),
                    handle, "feature", snapshotId))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("atomic metadata rename");
        }
        assertThat(catalog.loadTable(identifier).refs()).containsKey("feature");
    }

    @Test
    void conditionalBranchDropRejectsAdvanceBetweenRefreshAndCommit() {
        createNamespace("db");
        var identifier = TableIdentifier.of("db", "orders");
        var table = catalog.createTable(identifier, TEST_SCHEMA);
        appendSyntheticFile(table, "first.parquet");
        long observedSnapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("feature", observedSnapshotId).commit();
        IcebergTableHandle handle = (IcebergTableHandle) metadata.getTableHandle(
                SESSION, new SchemaTableName("db", "orders"));
        TableOperations delegate = ((HasTableOperations) table).operations();
        AtomicLong advancedSnapshotId = new AtomicLong();
        TableOperations racingOperations = (TableOperations) Proxy.newProxyInstance(
                TableOperations.class.getClassLoader(), new Class<?>[]{TableOperations.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "refresh" -> delegate.refresh();
                    case "commit" -> {
                        appendSyntheticFile(table, "advanced.parquet");
                        long newSnapshotId = table.currentSnapshot().snapshotId();
                        table.manageSnapshots().replaceBranch("feature", newSnapshotId).commit();
                        advancedSnapshotId.set(newSnapshotId);
                        delegate.commit((TableMetadata) args[0], (TableMetadata) args[1]);
                        yield null;
                    }
                    default -> throw new AssertionError("Unexpected TableOperations call: " + method.getName());
                });

        assertThat(IcebergRefOperations.dropBranchIfSnapshotMatches(
                racingOperations, handle, "feature", observedSnapshotId))
                .isEqualTo(ConditionalBranchDropResult.RETRYABLE_CONFLICT);
        assertThat(catalog.loadTable(identifier).refs().get("feature").snapshotId())
                .isEqualTo(advancedSnapshotId.get());
        assertThat(advancedSnapshotId.get()).isNotEqualTo(observedSnapshotId);
    }

    private static TableOperations operationsWithFailingCommit(Table table, RuntimeException failure) {
        TableOperations delegate = ((HasTableOperations) table).operations();
        TableOperations failingOperations = (TableOperations) Proxy.newProxyInstance(
                TableOperations.class.getClassLoader(), new Class<?>[]{TableOperations.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "refresh" -> delegate.refresh();
                    case "commit" -> throw failure;
                    default -> throw new AssertionError("Unexpected TableOperations call: " + method.getName());
                });
        return failingOperations;
    }

    private static Table tableWithOperations(TableOperations operations) {
        return tableWithOperations(operations, "file:/verified-local-table");
    }

    private static Table tableWithOperations(TableOperations operations, String location) {
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(),
                new Class<?>[]{Table.class, HasTableOperations.class},
                (proxy, method, args) -> {
                    if ("operations".equals(method.getName())) {
                        return operations;
                    }
                    if ("location".equals(method.getName())) {
                        return location;
                    }
                    throw new AssertionError("Unexpected Table call: " + method.getName());
                });
    }

    private static void appendSyntheticFile(org.apache.iceberg.Table table, String fileName) {
        var dataFile = org.apache.iceberg.DataFiles.builder(table.spec())
                .withPath(table.location() + "/data/" + fileName)
                .withFormat(org.apache.iceberg.FileFormat.PARQUET)
                .withRecordCount(1)
                .withFileSizeInBytes(32)
                .build();
        table.newFastAppend().appendFile(dataFile).commit();
    }

    @Test
    void typedLiteralDollarTableDoesNotSelectBaseMetadata() {
        createNamespace("db");
        catalog.createTable(TableIdentifier.of("db", "orders"), TEST_SCHEMA);
        catalog.createTable(TableIdentifier.of("db", "orders$snapshots"),
                new Schema(Types.NestedField.required(1, "literal_id", Types.LongType.get())));
        var physical = metadata.discoverRelation(SESSION, "db",
                org.pangrova.connector.api.metadata.table.RelationName.physical("orders$snapshots"));
        var system = metadata.discoverRelation(SESSION, "db",
                org.pangrova.connector.api.metadata.table.RelationName.metadata("orders",
                        org.pangrova.connector.api.enums.MetadataTableKind.SNAPSHOTS));
        var physicalRead = physical.binder().bind(SESSION, physical.handle(), null);
        var systemRead = system.binder().bind(SESSION, system.handle(), null);
        assertThat(physicalRead.declaration().metadata().columns()).containsExactly("literal_id");
        assertThat(systemRead.declaration().metadata().columns()).contains("snapshot_id").doesNotContain("literal_id");
        assertThat(metadata.getTableHandle(SESSION, new SchemaTableName("db", "orders$snapshots")))
                .isInstanceOf(org.pangrova.connector.iceberg.handle.IcebergSystemTableHandle.class);
        assertThat(metadata.discoverRelation(SESSION, "db",
                org.pangrova.connector.api.metadata.table.RelationName.physical("orders$history"))).isNull();
    }

    @Test
    void systemTablesProducePinnedTypedV2MetadataSplits() throws Exception {
        createNamespace("db");
        catalog.createTable(TableIdentifier.of("db", "orders"), TEST_SCHEMA);
        IcebergSplitManager splitManager = new IcebergSplitManager(
                "test_catalog", catalog, new IcebergExpressionToSubstrait());

        for (String suffix : List.of("snapshots", "history", "refs")) {
            ConnectorTableHandle handle = metadata.getTableHandle(
                    SESSION, new SchemaTableName("db", "orders$" + suffix));
            assertThat(handle).isInstanceOf(IcebergSystemTableHandle.class);
            IcebergSystemTableHandle system = (IcebergSystemTableHandle) handle;
            assertThat(system.metadataLocation()).isNotBlank();
            assertThat(system.metadataLength()).isPositive();
            var sdkSchema = org.apache.iceberg.MetadataTableUtils.createMetadataTableInstance(
                    catalog.loadTable(TableIdentifier.of("db", "orders")),
                    org.apache.iceberg.MetadataTableType.from(suffix)).schema();
            var expected = org.pangrova.connector.iceberg.type.IcebergTypeMapper.toPangrovaColumns(sdkSchema);
            assertThat(system.typedColumns()).containsExactlyElementsOf(expected);
            assertThat(metadata.getTableMetadata(SESSION, system).typedColumns())
                    .containsExactlyElementsOf(system.typedColumns());

            var source = splitManager.getSplits(ConnectorTransactionHandle.empty(),
                    SESSION, system, DynamicFilter.ALL, Constraint.EMPTY);
            try {
                var splits = source.getNextBatch(10);
                assertThat(splits).singleElement().isInstanceOf(IcebergSystemTableSplit.class);
                DataSplit proto = DataSplit.parseFrom(CanonicalConnectorSplit.from(splits.get(0)).toByteArray());
                assertThat(proto.getConnectorId()).isEqualTo("iceberg");
                assertThat(proto.getOpaqueLocation()).isEqualTo(system.metadataLocation());
                assertThat(proto.getSourceSnapshot()).isEqualTo(system.metadataLocation());
                assertThat(proto.getLength()).isEqualTo(system.metadataLength());
                var detail = DataSplitProtoCodec.fileDetail(proto);
                assertThat(detail.getFileFormat()).isEqualTo(FileFormat.FILE_FORMAT_METADATA_JSON);
                assertThat(detail.getSystemTable().getKind()).isEqualTo(
                        SystemTableSplitDetail.Kind.valueOf("ICEBERG_" + suffix.toUpperCase(java.util.Locale.ROOT)));
            } finally {
                source.close();
            }
        }
    }

    private Catalog createHadoopCatalog() {
        Map<String, String> props = Map.of(
                "type", "hadoop",
                "warehouse", warehouse.toString());
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        return org.apache.iceberg.CatalogUtil.buildIcebergCatalog("test_catalog", props, hadoopConf);
    }

    private void createNamespace(String name) {
        if (catalog instanceof org.apache.iceberg.catalog.SupportsNamespaces nsCatalog) {
            nsCatalog.createNamespace(Namespace.of(name));
        }
    }

    private void assertTypedColumn(ConnectorTableMetadata.Column col, String name, PangrovaType type, int fieldId) {
        assertThat(col.name()).isEqualTo(name);
        assertThat(col.type()).isEqualTo(type);
        assertThat(col.fieldId()).hasValue(fieldId);
    }

    private void assertColumnHandle(ColumnHandle handle, int fieldId, String name, PangrovaType type) {
        assertThat(handle).isInstanceOf(IcebergColumnHandle.class);
        IcebergColumnHandle col = (IcebergColumnHandle) handle;
        assertThat(col.fieldId()).isEqualTo(fieldId);
        assertThat(col.name()).isEqualTo(name);
        assertThat(col.type()).isEqualTo(type);
    }
}
