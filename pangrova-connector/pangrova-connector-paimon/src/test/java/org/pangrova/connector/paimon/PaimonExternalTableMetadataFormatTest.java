package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalPaimonReadSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.ExternalPaimonReadQualification;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Selection;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;

import java.nio.file.Path;
import java.nio.file.Files;
import java.util.Set;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonExternalTableMetadataFormatTest {
    @TempDir Path directory;

    @Test
    void observesActualSdkSnapshotAndSchemaWithoutOpeningItsManifestOrDataObjects() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        var id = Identifier.create("db", "events");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").option("file.format", "parquet").build(), false);
            var table = (FileStoreTable) catalog.getTable(id);
            var builder = table.newBatchWriteBuilder();
            try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                    var writer = builder.newWrite(); var commit = builder.newCommit()) {
                writer.withIOManager(io);
                writer.write(GenericRow.of(1));
                commit.commit(writer.prepareCommit());
            }
            table = (FileStoreTable) catalog.getTable(id);
            var snapshot = table.latestSnapshot().orElseThrow();
            var localSnapshot = table.snapshotManager().snapshotPath(snapshot.id());
            var localSchema = new FileSystemSchemaManager(table.fileIO(), table.snapshotManager().tablePath(), "main")
                    .toSchemaPath(snapshot.schemaId());
            byte[] snapshotBytes;
            byte[] schemaBytes;
            try (var input = table.fileIO().newInputStream(localSnapshot)) {
                snapshotBytes = input.readAllBytes();
            }
            try (var input = table.fileIO().newInputStream(localSchema)) {
                schemaBytes = input.readAllBytes();
            }

            String externalRoot = "oss://fixture/external";
            String tableRoot = externalRoot + "/events";
            String scope = Sha256Digests.sha256Hex("fixture-route");
            String snapshotUri = tableRoot + "/snapshot/" + localSnapshot.getName();
            String schemaUri = tableRoot + "/schema/" + localSchema.getName();
            var snapshotObject = object(snapshotUri, scope, "sdk-snapshot-v1", snapshotBytes);
            var schemaObject = object(schemaUri, scope, "sdk-schema-v1", schemaBytes);
            var objects = Map.of(snapshotUri, snapshotObject, schemaUri, schemaObject);
            var opened = new ArrayList<String>();
            var format = ServiceLoader.load(ExternalTableMetadataFormat.class).stream()
                    .filter(provider -> provider.type() == PaimonExternalTableMetadataFormat.class)
                    .findFirst().orElseThrow().get();
            var observation = format.observe(new Selection(externalRoot, snapshotUri, snapshot.id(), scope,
                            (long) snapshotBytes.length + schemaBytes.length),
                    (location, limit) -> {
                        opened.add(location);
                        var object = objects.get(location);
                        assertThat(object).isNotNull();
                        assertThat(object.receipt().revision().sizeBytes()).isLessThanOrEqualTo(limit);
                        return object;
                    });
            assertThat(opened).containsExactly(snapshotUri, schemaUri);
            assertThat(observation.tableRoot()).isEqualTo(tableRoot);
            assertThat(observation.tableIdentity()).isEmpty();
            assertThat(observation.versionIdentity()).isEqualTo(snapshot.uuid());
            assertThat(observation.schemaSha256()).isEqualTo(PaimonTableIdentity.schemaFingerprint(table.schema()));
            assertThat(observation.receipts()).isEqualTo(List.of(snapshotObject.receipt(), schemaObject.receipt()));
        }
    }

    @Test
    void sdkManifestMustAgreeWithOriginalSignedDataAndTaskBeforeReadingRows() throws Exception {
        var warehouse = directory.resolve("append");
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        var id = Identifier.create("db", "events");
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .option("file.format", "parquet").build(), false);
            var builder = ((FileStoreTable) catalog.getTable(id)).newBatchWriteBuilder();
            try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                    var writer = builder.newWrite(); var commit = builder.newCommit()) {
                writer.withIOManager(io);
                writer.write(GenericRow.of(17));
                commit.commit(writer.prepareCommit());
            }
            var table = (FileStoreTable) catalog.getTable(id);
            var snapshot = table.latestSnapshot().orElseThrow();
            var local = warehouse.resolve("db.db/events");
            String root = "oss://fixture/external";
            String tableRoot = root + "/events";
            String scope = Sha256Digests.sha256Hex("external-oss");
            var meta = new ArrayList<MetadataReceipt>();
            var data = new ArrayList<MetadataReceipt>();
            var objects = new java.util.HashMap<String, MetadataObject>();
            var paths = new ArrayList<>(List.of("snapshot/snapshot-" + snapshot.id(), "schema/schema-0"));
            try (var files = Files.walk(local)) {
                paths.addAll(files.filter(Files::isRegularFile)
                        .filter(path -> !path.getFileName().toString().startsWith("."))
                        .map(path -> local.relativize(path).toString().replace('\\', '/'))
                        .filter(path -> path.endsWith(".parquet") || path.startsWith("manifest/")).sorted().toList());
            }
            for (var path : paths) {
                var body = object(tableRoot + "/" + path, scope, "v" + objects.size(),
                        Files.readAllBytes(local.resolve(path)));
                if (path.endsWith(".parquet")) data.add(body.receipt());
                else {
                    meta.add(body.receipt());
                    objects.put(body.receipt().uri(), body);
                }
            }
            var deployment = new SourceCatalogDeployment("lake", "instance", 1);
            var declaration = new SourceCatalogDeclaration(deployment, "paimon",
                    Map.of("external_read_root", root), Set.of("tenant"));
            var binding = CatalogExecutionBinding.newBuilder().setConnectorProvider("paimon")
                    .setCatalogName(deployment.catalog()).setCatalogRevision(1)
                    .setCatalogIncarnationId(deployment.incarnation())
                    .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
            var inventory = new ExternalPaimonReadSnapshot.Inventory(deployment,
                    new SourceTableKey("tenant", new SchemaTableName("db", "events")),
                    Sha256Digests.sha256Hex(binding.toByteArray()), "registered",
                    Sha256Digests.sha256Hex("registration"),
                    root, tableRoot, snapshot.id(), snapshot.uuid(),
                    PaimonTableIdentity.schemaFingerprint(table.schema()),
                    meta, data);
            var worker = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                    java.util.UUID.randomUUID().toString(), java.util.UUID.randomUUID().toString());
            var report = new ExternalPaimonReadQualification.Report(inventory,
                    worker.admissionDomainId(), worker.incarnationId());
            byte[] bytes = org.pangrova.common.json.JsonMapperFactory.shared().writeValueAsBytes(report);
            String digest = Sha256Digests.sha256Hex(bytes);
            var role = ExternalPaimonReadQualification.decode(bytes, Set.of("PAIMON:EXTERNAL_V161_READ_V1:" + digest),
                    digest, Sha256Digests.sha256Hex("native"));
            var format = new PaimonExternalTableMetadataFormat();
            var plan = format.planExternalPaimon(role.selected(), declaration,
                    (location, limit) -> objects.get(location), SplitPlanningBudget.standard());
            assertThat(plan.splits()).hasSize(1);
            var split = CanonicalConnectorSplit.from(plan.splits().get(0));
            assertThat(ExactSourceReadContract.inspectExternalPaimon(split)).isEqualTo(data.get(0).revision());
            assertThatThrownBy(() -> ExactSourceReadContract.require(split))
                    .isInstanceOf(IllegalArgumentException.class);
            var task = org.pangrova.protocol.v2.TaskRequest.newBuilder().addSplits(split)
                    .setTaskKind(org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ);
            task.getAttemptBuilder().setWorkerExecutionIdentity(worker.toProto());
            task.getSecurityBuilder().setTenantId("tenant").setPrincipal("reader");
            task.getResourceGrantBuilder().setObjectStoreReadBytes(split.getLength()).setNativeMemoryBytes(1024);
            assertThat(role.requireTask(task.build(), worker)).isEqualTo(split);
            task.getResourceGrantBuilder().setObjectStoreReadBytes(split.getLength() - 1);
            assertThatThrownBy(() -> role.requireTask(task.build(), worker))
                    .isInstanceOf(IllegalArgumentException.class);
            task.getResourceGrantBuilder().setObjectStoreReadBytes(split.getLength());
            task.getSecurityBuilder().setTenantId("other");
            assertThatThrownBy(() -> role.requireTask(task.build(), worker))
                    .isInstanceOf(IllegalArgumentException.class);
            task.getSecurityBuilder().setTenantId("tenant");
            task.getSplitsBuilder(0).getExternalPaimonReadBuilder().setRegistrationId("different");
            assertThatThrownBy(() -> role.requireTask(task.build(), worker))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> ExternalPaimonReadQualification.decode(bytes, Set.of("PAIMON_OSS"), digest,
                    Sha256Digests.sha256Hex("native"))).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static MetadataObject object(String uri, String scope, String version, byte[] bytes) {
        var revision = new ExactObjectRevision(StorageType.OSS, scope,
                java.net.URI.create(uri).getPath().substring(1), version, bytes.length);
        return new MetadataObject(new MetadataReceipt(uri, revision, Sha256Digests.sha256Hex(bytes)), bytes);
    }
}
