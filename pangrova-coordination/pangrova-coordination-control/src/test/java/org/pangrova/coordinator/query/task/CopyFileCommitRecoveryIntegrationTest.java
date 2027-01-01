package org.pangrova.coordinator.query.task;

import org.pangrova.coordinator.enums.WriteRecoveryOutcome;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.security.api.enums.AuthorizedReadMode;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.common.file.CopyFilePublication;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.file.api.claim.CopyFileClaim;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.security.api.identity.UserIdentity;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Iceberg SDK recovery of an uncertain COPY publication. */
class CopyFileCommitRecoveryIntegrationTest {

    private static final String EXECUTION = "copy-recovery-execution";

    @TempDir
    Path warehouse;

    private CatalogRegistry registry;

    @AfterEach
    void shutdownRegistry() {
        if (registry != null) {
            registry.shutdown();
        }
    }

    @Test
    void markerCommitBeforePublicationProofReconcilesButRollbackNeverLooksLoaded() throws Exception {
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        try (var catalog = new HadoopCatalog(configuration, warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
            Table table = catalog.createTable(TableIdentifier.of("db", "items"), schema);
            table.newAppend().appendFile(dataFile(table, "base.parquet", 1L)).commit();
            table.refresh();
            long baseSnapshot = table.currentSnapshot().snapshotId();

            var connector = new IcebergConnector("lake", catalog);
            var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg",
                    CatalogState.ACTIVE, Map.of("warehouse", warehouse.toString()), "",
                    Set.of("tenant-a"), "catalog-incarnation", 1L);
            registry = new CatalogRegistry(memoryTableStores(), new org.pangrova.coordinator.testinfra.TestCatalogDeployments(),
                    registered -> new ConnectorCatalogHandle(registered, connector), null, null);
            registry.register(descriptor);
            var catalogHandle = (ConnectorCatalogHandle) registry.getCatalog("lake");
            var actor = new QuerySession(EXECUTION, Map.of(),
                    new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var session = SessionContextConverter.toConnectorSession(actor, "lake", "db");
            var metadata = connector.getMetadata(session);
            var tableHandle = metadata.getTableHandle(session, new SchemaTableName("db", "items"));
            var output = (IcebergOutputTableHandle) metadata.beginInsert(session, tableHandle);

            CopyFileClaim claim = new CopyFileClaim("tenant-a", output.tableUuid(),
                    "s3://bucket/data/file.parquet", "version-1", "a".repeat(64), 4L,
                    "profile", "00000000-0000-0000-0000-000000000001", 1L, 0L, EXECUTION);
            DataFile added = dataFile(table, "copy.parquet", 2L);
            byte[] fragment = ("[" + ContentFileParser.toJson(added, table.spec()) + "]")
                    .getBytes(StandardCharsets.UTF_8);
            List<byte[]> fragments = List.of(fragment);
            byte[] binding = ConnectorWriteBindingFactory.create(catalogHandle, output).toByteArray();
            WriteAuthorizationReceipt receipt = receipt(metadata.getTableMetadata(session, tableHandle));
            String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(
                    EXECUTION, "tenant-a", "lake", "db.items", "INSERT", baseSnapshot,
                    binding, "alice", receipt, claim.commitBinding()), fragments);
            WriteCommitEntry intent = new WriteCommitEntry(EXECUTION, "lake", "db.items",
                    WriteCommitState.PENDING, 1_000L, fragments, "INSERT", fingerprint,
                    "tenant-a", "alice", receipt, baseSnapshot, binding, fingerprint,
                    null, null, 0L, null, claim.commitBinding(), null);
            var journal = journal(intent);

            // The catalog commit succeeds, then the coordinator dies before writing
            // its publication proof or terminal journal state.
            metadata.finishDistributedWrite(session, output, fragments, intent.commitContext());
            table.refresh();
            long publishedSnapshot = table.currentSnapshot().snapshotId();
            assertThat(journal.findCopyFilePublication(intent)).isEmpty();
            assertThat(journal.getEntry(EXECUTION).orElseThrow().state())
                    .isEqualTo(WriteCommitState.PENDING);

            var reconciler = new DefaultWriteCommitReconciler(journal,
                    name -> (ConnectorCatalogHandle) registry.getCatalog(name));
            assertThat(reconciler.reconcile(intent, 0L))
                    .isEqualTo(WriteRecoveryOutcome.COMMITTED);
            assertThat(journal.findCopyFilePublication(intent).orElseThrow().snapshotId())
                    .isEqualTo(publishedSnapshot);
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(publishedSnapshot);
            var committed = intent.withState(WriteCommitState.COMMITTED, intent.timestampMs() + 1);

            table.manageSnapshots().rollbackTo(baseSnapshot).commit();
            assertThat(reconciler.reconcile(committed, 0L))
                    .isEqualTo(WriteRecoveryOutcome.QUARANTINED);
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(baseSnapshot);
        }
    }

    /** The test supplies one pending intent. Only the connector may produce its exact publication. */
    private static WriteCommitJournal journal(WriteCommitEntry original) {
        var evidence = new java.util.concurrent.atomic.AtomicReference<CopyFilePublication>();
        return (WriteCommitJournal) java.lang.reflect.Proxy.newProxyInstance(
                WriteCommitJournal.class.getClassLoader(), new Class<?>[]{WriteCommitJournal.class},
                (proxy, method, args) -> {
                    if ("getEntry".equals(method.getName())) {
                        assertThat(args[0]).isEqualTo(original.queryId());
                        return Optional.of(original);
                    }
                    var entry = (WriteCommitEntry) args[0];
                    assertThat(entry.commitFingerprint()).isEqualTo(original.commitFingerprint());
                    assertThat(entry.copyFile()).isEqualTo(original.copyFile());
                    return switch (method.getName()) {
                        case "requiresPublication" -> false;
                        case "findCopyFilePublication" -> Optional.ofNullable(evidence.get());
                        case "recordCopyFilePublication" -> {
                            var confirmed = (CopyFilePublication) args[1];
                            assertThat(confirmed.binding()).isEqualTo(original.copyFile());
                            assertThat(confirmed.executionId()).isEqualTo(original.queryId());
                            assertThat(confirmed.commitFingerprint()).isEqualTo(original.commitFingerprint());
                            if (!evidence.compareAndSet(null, confirmed)) assertThat(evidence.get()).isEqualTo(confirmed);
                            yield null;
                        }
                        default -> throw new AssertionError("Unexpected COPY call: " + method);
                    };
                });
    }

    private static DataFile dataFile(Table table, String name, long id) throws Exception {
        var output = table.io().newOutputFile(table.location() + "/data/" + name);
        var writer = Parquet.writeData(output).schema(table.schema()).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", id);
            writer.write(row);
        }
        return writer.toDataFile();
    }

    private static WriteAuthorizationReceipt receipt(ConnectorTableMetadata metadata) {
        var target = new QualifiedTableName("lake", "db", "items");
        var declaration = WriteDeclarationSnapshot.capture(target, metadata, new byte[0], false);
        var permission = new DeferredAuthorizationScope.TablePermission(target, Set.of(), Privilege.INSERT,
                AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        return DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(
                List.of(permission), Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(
                        declaration, List.of()))));
    }
}
