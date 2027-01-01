package org.pangrova.connector.lance;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import com.google.protobuf.ByteString;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.OriginalBlobCreateScope;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.types.RowField;
import org.pangrova.types.RowType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.VarbinaryType;
import org.pangrova.types.primitive.VarcharType;
import org.pangrova.types.primitive.BigIntType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.lang.reflect.Proxy;
import java.net.URI;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceManagedBlobDeclarationTest {
    @Test
    void explicitMediaColumnsFollowSchemaOrderWithoutGrantingWrite() throws Exception {
        var row = new RowType(List.of(new RowField("data", VarbinaryType.INSTANCE),
                new RowField("uri", VarcharType.UNBOUNDED)));
        var columns = List.of(new LanceColumn("camera", PangrovaType.STRUCT, row.getTypeSignature()),
                new LanceColumn("ordinary", PangrovaType.STRUCT, row.getTypeSignature()),
                new LanceColumn("audio", PangrovaType.STRUCT, row.getTypeSignature()));
        var properties = Map.of("lance.blob.managed", "true", "lance.blob.column.audio", "true",
                "lance.blob.column.camera", "true");
        var declared = LanceManagedBlobDeclaration.columns(properties, columns);
        assertThat(declared).containsExactly("camera", "audio");
        var wire = DatasetSchemaFingerprintRequest.newBuilder().setIncludeInputArrowSchema(true)
                .addAllManagedBlobColumns(declared).build().toByteArray();
        assertThat(DatasetSchemaFingerprintRequest.parseFrom(wire).getManagedBlobColumnsList())
                .containsExactly("camera", "audio");
        assertThatThrownBy(() -> LanceManagedBlobDeclaration.columns(Map.of(
                "lance.blob.managed", "true", "lance.blob.column.missing", "true"), columns))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LanceManagedBlobDeclaration.qualifiedWriteColumns(properties, columns))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    private static LanceTableHandle unpublishedMedia() {
        var row = new RowType(List.of(new RowField("data", VarbinaryType.INSTANCE),
                new RowField("uri", VarcharType.UNBOUNDED)));
        var columns = List.of(
                new LanceColumn("id", PangrovaType.BIGINT, BigIntType.INSTANCE.getTypeSignature()),
                new LanceColumn("payload", PangrovaType.STRUCT, row.getTypeSignature()));
        var properties = Map.of(LanceManagedBlobDeclaration.MANAGED, "true",
                LanceManagedBlobDeclaration.COLUMN_PREFIX + "payload", "true");
        return new LanceTableHandle("lance", "tenant", new SchemaTableName("db", "media"),
                "table-id", "s3://warehouse/table.lance", columns, properties, new byte[32], 0, 1, 0);
    }

    @Test
    void qualityReadsUseTheOriginalScalarIdsAndNeverExposeTheBlobField() {
        var base = unpublishedMedia();
        var id = java.util.UUID.randomUUID().toString();
        var schema = new byte[32];
        schema[0] = 4;
        var table = new LanceTableHandle(base.catalog(), base.tenantId(), base.table(), id,
                "s3://warehouse/" + id + ".lance", base.columns(), base.properties(), schema, 0, 1, 0);
        var initial = LanceCatalogStore.state(table);
        var fingerprint = "a".repeat(64);
        var snapshot = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                new SourceCatalogDeployment("lance", "incarnation", 3), "tenant", id, 1, table.datasetUri(), 2,
                "_pangrova/prepared/" + fingerprint + ".manifest", schema, schema, 42,
                "V2", fingerprint, 3, "b".repeat(64));
        var fields = Map.of("id", 6, "payload", 12);
        var format = new LanceManagedDeclarationFormat();
        var blob = java.util.OptionalInt.of(12);
        var selected = format.qualitySelection("lance", initial, snapshot, 5, fields, blob);
        assertThat(selected.declaration().requireExactDeclaration().columns()).containsExactly("id");
        assertThat(selected.schemaIdentity().orElseThrow().fields().get(0).fieldId().orElseThrow()).isEqualTo(6);
        assertThat(selected.physicalOwner()).contains(LanceGeneratedSourceEvidence.physicalOwner(snapshot));
        assertThat(selected.snapshotId().orElseThrow()).isEqualTo(2);
        assertThatThrownBy(() -> format.qualitySelection("lance", initial, snapshot, 5, fields,
                java.util.OptionalInt.of(6))).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> format.qualitySelection("lance", initial, snapshot, 5, fields,
                java.util.OptionalInt.empty())).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> format.qualitySelection("lance", initial, snapshot, 5,
                Map.of("id", 12, "payload", 12), blob)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> format.qualitySelection("lance", initial, snapshot, 5,
                Map.of("id", 6), blob)).isInstanceOf(SecurityException.class);
    }

    @Test
    void ordinaryAlterCannotReplaceTheManagedBlobSchemaBeforeFirstWrite() {
        var table = unpublishedMedia();
        var metadata = new LanceMetadata("lance", "s3://warehouse", () -> {
            throw new AssertionError("Ordinary schema mutation must not reach the catalog");
        }, Optional.empty());
        assertThatThrownBy(() -> metadata.changeColumnType(session(), table, "payload", PangrovaType.VARCHAR))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("Managed Blob");
        assertThatThrownBy(() -> metadata.renameColumn(session(), table, "payload", "media"))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("Managed Blob");
        assertThatThrownBy(() -> metadata.dropColumn(session(), table, "payload"))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("Managed Blob");
        assertThatThrownBy(() -> metadata.addColumn(session(), table, "score", PangrovaType.INTEGER))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("Managed Blob");
    }

    @Test
    void originalAllocationComesFromPersistedDeclarationAndNativeSchema() throws Exception {
        var table = unpublishedMedia();
        var columns = table.columns();
        var properties = table.properties();
        assertThat(table.supportsBlobWindow("payload", 0)).isFalse();
        var accepted = new LanceTableHandle(table.catalog(), table.tenantId(), table.table(),
                table.tableId(), table.datasetUri(), columns, properties, table.schemaFence(), 2, 2, 3);
        assertThat(accepted.supportsBlobWindow("payload", 2)).isTrue();
        assertThat(accepted.supportsBlobWindow("payload", 3)).isFalse();
        assertThat(accepted.supportsBlobWindow("id", 0)).isFalse();
        var oss = new LanceTableHandle(table.catalog(), table.tenantId(), table.table(),
                table.tableId(), "oss://warehouse/table.lance", columns, properties, table.schemaFence(), 2, 2, 3);
        assertThat(oss.supportsBlobWindow("payload", 2)).isTrue();
        assertThat(oss.supportsBlobWindow("payload", 3)).isFalse();
        assertThat(oss.sqlOriginalInputLimits()).isEmpty();
        var budget = table.sqlOriginalInputLimits().orElseThrow();
        assertThat(budget.maximumRows()).isEqualTo(org.pangrova.protocol.catalog.LanceBlobAppendParent.MAX_ROWS);
        assertThat(LanceManagedBlobDeclaration.sqlLimits(budget.maximumRows() - 1).maximumRows()).isOne();
        assertThatThrownBy(() -> LanceManagedBlobDeclaration.sqlLimits(budget.maximumRows()))
                .isInstanceOf(IllegalArgumentException.class);
        // The actual catalog's durable source-table codec retains the complete declaration.
        var durableState = LanceCatalogStore.state(table);
        var encoded = durableState.payload();
        var stored = LanceOutputHandleCodec.MAPPER.readValue(encoded, LanceTableHandle.class);
        assertThat(stored).isEqualTo(table);
        assertThat(LanceManagedBlobDeclaration.columns(stored.properties(), stored.columns()))
                .containsExactly("payload");

        var output = new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.CREATE, 0,
                table.schemaFence(), "write-id", "_pangrova/write-staging/write-id", "generation",
                List.of("id", "payload"));
        var ordinaryFields = List.of(
                new Field("id", FieldType.notNullable(new ArrowType.Int(64, true)), List.of()),
                new Field("payload", FieldType.nullable(new ArrowType.Struct()), List.of(
                        new Field("data", FieldType.nullable(new ArrowType.Binary()), List.of()),
                        new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of()))));
        var officialLogical = new Schema(List.of(ordinaryFields.get(0),
                new Field("payload", new FieldType(true, new ArrowType.Struct(), null,
                        Map.of("ARROW:extension:name", "lance.blob.v2")), List.of(
                            new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                            new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))),
                Map.of("lance.blob.managed", "true"));
        // The recording port is a schema response fixture; the official SDK
        // comparison runs in the Native Rust/C++ qualification tests.
        var logicalMetadata = OriginalArrowInputAllocationCodec.freeze(output, officialLogical,
                1, 8192, 16384, 2);
        var observed = new NativeDatasetInputSchema(table.schemaFence(), logicalMetadata.logicalSchemaIpc());
        var created = new java.util.concurrent.atomic.AtomicReference<
                org.pangrova.connector.api.metadata.SourceTableState>();
        var scope = new OriginalInputDefinitionScope("fixture-write", table.tenantId(),
                new QualifiedTableName(table.catalog(), table.table().schema(), table.table().table()));
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(
                ManagedSourceCatalog.class.getClassLoader(), new Class<?>[] {ManagedSourceCatalog.class, LanceBlobStageAuthority.class,
                        org.pangrova.protocol.catalog.SourceExactClosureAuthority.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "deployment" -> new SourceCatalogDeployment("lance", "incarnation", 1);
                    case "load" -> Optional.of(durableState);
                    case "originalBlobCreateScope" -> {
                        assertThat(arguments[0]).isEqualTo(scope);
                        var selected = (org.pangrova.connector.api.metadata.SourceTableState) arguments[1];
                        var expected = selected.datasetUri().startsWith("oss://") ? created.get() : durableState;
                        assertThat(selected.payload()).isEqualTo(expected.payload());
                        yield new OriginalBlobCreateScope(expected,
                                new SourceCatalogDeployment("lance", "incarnation", 1), "ab".repeat(32));
                    }
                    case "createInitialOssBlobDefinition" -> {
                        assertThat(arguments[0]).isEqualTo(scope);
                        created.set((org.pangrova.connector.api.metadata.SourceTableState) arguments[1]);
                        assertThat(arguments[2]).isInstanceOf(
                                org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation.class);
                        yield null;
                    }
                    case "create" -> {
                        created.set((org.pangrova.connector.api.metadata.SourceTableState) arguments[0]);
                        yield null;
                    }
                    default -> throw new AssertionError("Unexpected metadata operation " + method.getName());
                });
        var nativeSchemaRequests = new java.util.concurrent.atomic.AtomicInteger();
        var qualification = new java.util.concurrent.atomic.AtomicBoolean(false);
        var nativePort = (NativeDatasetControlPlane) Proxy.newProxyInstance(
                NativeDatasetControlPlane.class.getClassLoader(), new Class<?>[] {NativeDatasetControlPlane.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("supportsOriginalBlobExtentCreate")) {
                        var selected = ((OriginalBlobCreateScope) arguments[1]).table();
                        var expected = selected.datasetUri().startsWith("oss://") ? created.get() : durableState;
                        assertThat(selected.payload()).isEqualTo(expected.payload());
                        return qualification.get();
                    }
                    nativeSchemaRequests.incrementAndGet();
                    assertThat(method.getName()).isEqualTo("managedBlobInputSchema");
                    assertThat(arguments[1]).isEqualTo(columns.stream().map(LanceColumn::metadata).toList());
                    assertThat(arguments[2]).isEqualTo(List.of("payload"));
                    return observed;
                });
        var metadata = new LanceMetadata("lance", "s3://warehouse",
                () -> new LanceCatalogStore(authority), Optional.of(nativePort));
        var privateScope = (ConnectorMetadataScope) Proxy.newProxyInstance(
                ConnectorMetadataScope.class.getClassLoader(), new Class<?>[] {ConnectorMetadataScope.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "isClosed" -> false;
                    case "queryId" -> scope.executionId();
                    case "originalInputDefinition" -> Optional.of(scope);
                    default -> throw new AssertionError("Unexpected definition scope operation " + method.getName());
                });
        var limits = new org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits(1, 8192, 16384, 2);
        var connector = session(Optional.of(privateScope));
        assertThatThrownBy(() -> metadata.beginOriginalInputInsert(connector, stored, limits))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("qualified P2");
        assertThatThrownBy(() -> metadata.sqlOriginalInputLimits(connector, stored))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("qualified P2");
        assertThat(nativeSchemaRequests).hasValue(0);
        qualification.set(true);
        assertThatThrownBy(() -> metadata.requireOriginalInputWriteQualification(connector, stored, true))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("accepted P2 parent");
        assertThat(nativeSchemaRequests).hasValue(0);
        var privateOutput = (LanceOutputHandle) metadata.beginOriginalInputInsert(connector, stored, limits);
        var managed = privateOutput.nativeOriginalArrowInputAllocation().orElseThrow();
        assertThatThrownBy(() -> metadata.createTable(session(), new ConnectorTableMetadata(table.table(),
                List.of("id", "payload"), columns.stream().map(LanceColumn::metadata).toList(), properties)))
                .isInstanceOf(UnsupportedOperationException.class);
        var logical = OriginalArrowInputAllocationCodec.openSchema(managed.logicalSchemaIpc());
        assertThat(logical.getFields().get(0)).isEqualTo(ordinaryFields.get(0));
        assertThat(logical.getFields().get(1).getChildren().get(0).getType())
                .isEqualTo(new ArrowType.LargeBinary());
        assertThat(logical.getFields().get(1).getMetadata())
                .containsEntry("ARROW:extension:name", "lance.blob.v2");
        assertThat(logical.getCustomMetadata()).containsEntry("lance.blob.managed", "true");
        assertThat(OriginalArrowInputAllocationCodec.encode(managed).getWriteId())
                .isEqualTo(privateOutput.allocation().writeId());
        var codec = new LanceOutputHandleCodec();
        var encodedOutput = codec.serialize(privateOutput);
        var decodedOutput = (LanceOutputHandle) codec.deserialize(codec.codecVersion(), encodedOutput);
        assertThat(codec.serialize(decodedOutput)).isEqualTo(encodedOutput);
        assertThat(OriginalArrowInputAllocationCodec.encode(
                decodedOutput.nativeOriginalArrowInputAllocation().orElseThrow()))
                .isEqualTo(OriginalArrowInputAllocationCodec.encode(managed));
        requireOriginalCommit(decodedOutput);
        var privateCreated = metadata.createPrivateBlobDefinition(session(),
                new ConnectorTableMetadata(table.table(), List.of("id", "payload"),
                        columns.stream().map(LanceColumn::metadata).toList(), properties),
                1, 8192, 16384, 2);
        assertThat(created.get().tableId()).isEqualTo(privateCreated.table().tableId());
        assertThat(privateCreated.nativeOriginalArrowInputAllocation()).isPresent();
        assertThat(privateCreated.table().schemaFence()).isEqualTo(observed.physicalSchemaSha256());
        // Private Blob declaration remains a different original-input owner on either provider.
        var ossMetadata = new LanceMetadata("lance", "oss://warehouse",
                () -> new LanceCatalogStore(authority), Optional.of(nativePort));
        var declaration = new ConnectorTableMetadata(table.table(), List.of("id", "payload"),
                columns.stream().map(LanceColumn::metadata).toList(), properties);
        int before = nativeSchemaRequests.get();
        assertThatThrownBy(() -> ossMetadata.createPrivateBlobDefinition(session(), declaration, 1, 8192, 16384, 2))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("original definition scope");
        assertThat(nativeSchemaRequests).hasValue(before);
        var ossPrivate = ossMetadata.createPrivateBlobDefinition(session(Optional.of(privateScope)),
                declaration, 1, 8192, 16384, 2);
        assertThat(created.get().tableId()).isEqualTo(ossPrivate.table().tableId());
        assertThat(ossPrivate.nativeOriginalArrowInputAllocation()).isPresent();
        assertThat(ossPrivate.nativeDatasetFileLimits()).isEmpty();
        assertThat(ossPrivate.table().datasetUri()).startsWith("oss://warehouse/");
        requireOssCreateQualification(ossMetadata, connector, ossPrivate, limits, qualification, nativeSchemaRequests);
        var schedulerOutput = (LanceOutputHandle) metadata.beginOriginalInputInsert(connector, stored, limits);
        assertThat(schedulerOutput.nativeOriginalArrowInputAllocation().orElseThrow().limits()).isEqualTo(limits);
        assertThat(schedulerOutput.table()).isEqualTo(stored);
        assertThat(OriginalArrowInputAllocationCodec.openSchema(
                privateCreated.nativeOriginalArrowInputAllocation().orElseThrow().logicalSchemaIpc()))
                .isEqualTo(officialLogical);
        assertThat(LanceManagedBlobDeclaration.declared(Map.of())).isFalse();
    }

    @Test
    void exactTypedCurrentConnectorOwnerAndNativeQualificationSelectOnlyTheDeltaBudget() throws Exception {
        var old = unpublishedMedia();
        var table = new LanceTableHandle(old.catalog(), old.tenantId(), old.table(), old.tableId(), old.datasetUri(),
                old.columns(), old.properties(), old.schemaFence(), 3, 3, 4098);
        var current = new java.util.concurrent.atomic.AtomicReference<>(table);
        var deployment = new SourceCatalogDeployment("lance", "incarnation", 1);
        String intent = "ab".repeat(32);
        var accepted = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(deployment, table.tenantId(),
                table.tableId(), 1, table.datasetUri(), table.version(),
                "_pangrova/prepared/" + intent + ".manifest", table.schemaFence(), table.schemaFence(), 10,
                "V2", intent, deployment.revision(), "cd".repeat(32));
        var scope = new OriginalInputDefinitionScope("fixture-write", table.tenantId(),
                new QualifiedTableName(table.catalog(), table.table().schema(), table.table().table()));
        var profile = new java.util.concurrent.atomic.AtomicReference<>(
                org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.EXTENT_PACK);
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[]{ManagedSourceCatalog.class, org.pangrova.protocol.catalog.SourceExactClosureAuthority.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "deployment" -> deployment;
                    case "originalBlobAppendBase" -> {
                        assertThat(arguments[0]).isEqualTo(scope);
                        assertThat(((org.pangrova.connector.api.metadata.SourceTableState) arguments[1]).payload())
                                .isEqualTo(LanceCatalogStore.state(current.get()).payload());
                        yield new org.pangrova.protocol.catalog.SourceExactClosureAuthority.OriginalBlobAppendBase(
                                new org.pangrova.connector.api.metadata.SourceSnapshot(
                                        LanceCatalogStore.state(current.get()), accepted), profile.get());
                    }
                    default -> throw new AssertionError("Unexpected original accepted owner " + method.getName());
                });
        var owner = (ConnectorMetadataScope) Proxy.newProxyInstance(ConnectorMetadataScope.class.getClassLoader(),
                new Class<?>[]{ConnectorMetadataScope.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "isClosed" -> false;
                    case "queryId" -> scope.executionId();
                    default -> throw new AssertionError("Unexpected Query owner " + method.getName());
                });
        var observed = new Schema(List.of(
                new Field("id", FieldType.notNullable(new ArrowType.Int(64, true)), List.of()),
                new Field("payload", new FieldType(true, new ArrowType.Struct(), null,
                        Map.of("ARROW:extension:name", "lance.blob.v2")), List.of(
                            new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                            new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))),
                Map.of("lance.blob.managed", "true"));
        var frozen = OriginalArrowInputAllocationCodec.freeze(new NativeWriteAllocation(table.datasetUri(),
                NativeWriteOperation.APPEND, table.version(), table.schemaFence(), "fixture", "_pangrova/write-staging/fixture",
                "generation", List.of("id", "payload")), observed, 1, 8192, 16384, 2);
        var qualification = new java.util.concurrent.atomic.AtomicBoolean(false);
        var schemaRequests = new java.util.concurrent.atomic.AtomicInteger();
        var nativePort = (NativeDatasetControlPlane) Proxy.newProxyInstance(NativeDatasetControlPlane.class.getClassLoader(),
                new Class<?>[]{NativeDatasetControlPlane.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "supportsOriginalBlobExtentAppend" -> {
                        assertThat(arguments[1]).isSameAs(accepted);
                        yield qualification.get();
                    }
                    case "managedBlobInputSchema" -> {
                        schemaRequests.incrementAndGet();
                        yield new NativeDatasetInputSchema(table.schemaFence(), frozen.logicalSchemaIpc());
                    }
                    default -> throw new AssertionError("Unexpected Native operation " + method.getName());
                });
        var metadata = new LanceMetadata("lance", "s3://warehouse", () -> new LanceCatalogStore(authority),
                Optional.of(nativePort));
        var connector = session(Optional.of(owner));
        // A current positive typed parent alone must never activate the larger path.
        assertThatThrownBy(() -> metadata.sqlOriginalInputLimits(connector, table))
                .isInstanceOf(UnsupportedOperationException.class);
        qualification.set(true);
        var limits = metadata.sqlOriginalInputLimits(connector, table).orElseThrow();
        assertThat(limits.maximumRows()).isEqualTo(4096);
        metadata.requireOriginalInputWriteQualification(connector, table, true);
        assertThat(schemaRequests).hasValue(0);
        var typed = (LanceOutputHandle) metadata.beginOriginalInputInsert(connector, table, limits);
        assertThat(typed.acceptedWriteBaseExtent()).isTrue();
        assertThat(schemaRequests).hasValue(1);
        requireCodecRetainsProfile(typed, table, accepted);
        profile.set(org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.LEGACY);
        assertThatThrownBy(() -> metadata.sqlOriginalInputLimits(connector, table))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("row budget");
        requireLegacyConversion(metadata, connector, table, limits, current, qualification, schemaRequests);
    }

    @Test
    void originalOssRetainedMediaSelectsOnlyItsExactAcceptedTypedCurrentParent() {
        var old = unpublishedMedia();
        var table = new LanceTableHandle(old.catalog(), old.tenantId(), old.table(), old.tableId(),
                "oss://warehouse/table.lance", old.columns(), old.properties(), old.schemaFence(), 3, 3, 42);
        var state = LanceCatalogStore.state(table);
        var deployment = new SourceCatalogDeployment("lance", "incarnation", 1);
        String intent = "ab".repeat(32);
        var accepted = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(deployment, table.tenantId(),
                table.tableId(), 1, table.datasetUri(), table.version(),
                "_pangrova/prepared/" + intent + ".manifest", table.schemaFence(), table.schemaFence(), 10,
                "V2", intent, deployment.revision(), "cd".repeat(32));
        var scope = new OriginalInputDefinitionScope("fixture-write", table.tenantId(),
                new QualifiedTableName(table.catalog(), table.table().schema(), table.table().table()));
        var profile = new java.util.concurrent.atomic.AtomicReference<>(
                org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.EXTENT_PACK);
        var authorityCalls = new java.util.concurrent.atomic.AtomicInteger();
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(ManagedSourceCatalog.class.getClassLoader(),
                new Class<?>[]{ManagedSourceCatalog.class, org.pangrova.protocol.catalog.SourceExactClosureAuthority.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "deployment" -> deployment;
                    case "originalBlobAppendBase" -> {
                        authorityCalls.incrementAndGet();
                        assertThat(arguments[0]).isEqualTo(scope);
                        assertThat(((org.pangrova.connector.api.metadata.SourceTableState) arguments[1]).payload())
                                .isEqualTo(state.payload());
                        yield new org.pangrova.protocol.catalog.SourceExactClosureAuthority.OriginalBlobAppendBase(
                                new org.pangrova.connector.api.metadata.SourceSnapshot(state, accepted), profile.get());
                    }
                    default -> throw new AssertionError("Unexpected original accepted owner " + method.getName());
                });
        var owner = (ConnectorMetadataScope) Proxy.newProxyInstance(ConnectorMetadataScope.class.getClassLoader(),
                new Class<?>[]{ConnectorMetadataScope.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "isClosed" -> false;
                    case "queryId" -> scope.executionId();
                    case "originalInputDefinition" -> Optional.of(scope);
                    default -> throw new AssertionError("Unexpected Query owner " + method.getName());
                });
        var metadata = new LanceMetadata("lance", "oss://warehouse", () -> new LanceCatalogStore(authority),
                Optional.empty());
        assertThatThrownBy(() -> metadata.originalRetainedMediaSelection(session(), table))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("original definition scope");
        assertThat(authorityCalls).hasValue(0);
        var connector = session(Optional.of(owner));
        var selected = metadata.originalRetainedMediaSelection(connector, table).orElseThrow();
        assertThat(selected.snapshot()).isSameAs(accepted);
        assertThat(selected.selection().handle()).isEqualTo(table);
        assertThat(selected.selection().snapshotId()).hasValue(3);
        assertThat(authorityCalls).hasValue(1);
        profile.set(org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.LEGACY);
        assertThatThrownBy(() -> metadata.originalRetainedMediaSelection(connector, table))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("accepted P2 parent");
        assertThat(authorityCalls).hasValue(2);
    }

    private static void requireLegacyConversion(LanceMetadata metadata, ConnectorSession connector,
            LanceTableHandle table, org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits,
            java.util.concurrent.atomic.AtomicReference<LanceTableHandle> current,
            java.util.concurrent.atomic.AtomicBoolean qualification,
            java.util.concurrent.atomic.AtomicInteger schemaRequests) {
        var fullLegacy = new LanceTableHandle(table.catalog(), table.tenantId(), table.table(), table.tableId(),
                table.datasetUri(), table.columns(), table.properties(), table.schemaFence(), table.version(),
                table.revision(), org.pangrova.protocol.catalog.LanceBlobAppendParent.MAX_ROWS);
        current.set(fullLegacy);
        assertThatThrownBy(() -> metadata.beginOriginalInputInsert(connector, fullLegacy, limits))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("row budget");
        assertThat(schemaRequests).hasValue(1);
        var boundedLegacy = new LanceTableHandle(table.catalog(), table.tenantId(), table.table(), table.tableId(),
                table.datasetUri(), table.columns(), table.properties(), table.schemaFence(), table.version(),
                table.revision(), org.pangrova.protocol.catalog.LanceBlobAppendParent.MAX_ROWS - 1);
        current.set(boundedLegacy);
        qualification.set(false);
        assertThatThrownBy(() -> metadata.beginOriginalInputInsert(connector, boundedLegacy, limits))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("qualified P2");
        assertThat(schemaRequests).hasValue(1);
        qualification.set(true);
        assertThatThrownBy(() -> metadata.requireOriginalInputWriteQualification(connector, boundedLegacy, true))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("accepted P2 parent");
        assertThat(schemaRequests).hasValue(1);
        var conversionLimits = metadata.sqlOriginalInputLimits(connector, boundedLegacy).orElseThrow();
        assertThat(conversionLimits.maximumRows()).isOne();
        assertThatThrownBy(() -> metadata.beginOriginalInputInsert(connector, boundedLegacy, limits))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("bounded current definition");
        assertThat(schemaRequests).hasValue(1);
        var converted = (LanceOutputHandle) metadata.beginOriginalInputInsert(connector, boundedLegacy,
                conversionLimits);
        assertThat(converted.acceptedWriteBaseExtent()).isFalse();
        assertThat(converted.nativeOriginalArrowInputAllocation().orElseThrow().limits().maximumRows()).isOne();
        assertThat(schemaRequests).hasValue(2);
    }

    private static void requireOssCreateQualification(LanceMetadata metadata, ConnectorSession connector,
            LanceOutputHandle definition, org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits,
            java.util.concurrent.atomic.AtomicBoolean qualification,
            java.util.concurrent.atomic.AtomicInteger schemaRequests) {
        int before = schemaRequests.get();
        qualification.set(false);
        assertThatThrownBy(() -> metadata.beginOriginalInputInsert(connector, definition.table(), limits))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("qualified P2");
        assertThat(metadata.sqlOriginalInputLimits(connector, definition.table())).isEmpty();
        assertThat(schemaRequests).hasValue(before);
        qualification.set(true);
        var allocated = (LanceOutputHandle) metadata.beginOriginalInputInsert(connector, definition.table(), limits);
        assertThat(allocated.table()).isEqualTo(definition.table());
        assertThat(allocated.nativeOriginalArrowInputAllocation().orElseThrow().limits()).isEqualTo(limits);
        assertThat(schemaRequests).hasValue(before + 1);
    }

    private static void requireCodecRetainsProfile(LanceOutputHandle typed, LanceTableHandle table,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot accepted) {
        var codec = new LanceOutputHandleCodec();
        byte[] encoded = codec.serialize(typed);
        assertThat(new String(encoded, java.nio.charset.StandardCharsets.UTF_8)).contains("\"extentBase\":true");
        assertThat(codec.deserialize(codec.codecVersion(), encoded).acceptedWriteBaseExtent()).isTrue();
        var legacy = new LanceOutputHandle(table, typed.allocation(), "INSERT", accepted)
                .withOriginalInput(typed.originalInput());
        var legacyWire = codec.serialize(legacy);
        assertThat(new String(legacyWire, java.nio.charset.StandardCharsets.UTF_8)).doesNotContain("extentBase");
        assertThat(codec.deserialize(codec.codecVersion(), legacyWire).acceptedWriteBaseExtent()).isFalse();
        assertThatThrownBy(() -> typed.withOriginalInput(typed.originalInput(), false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void requireOriginalCommit(LanceOutputHandle output) {
        var allocation = output.allocation();
        var original = OriginalArrowInputAllocationCodec.encode(output.nativeOriginalArrowInputAllocation()
                .orElseThrow());
        var codec = new LanceOutputHandleCodec();
        byte[] handle = codec.serialize(output);
        var fence = original.getDatasetSchemaFenceSha256();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(output.table().catalog())
                .setConnectorProvider("lance").setCatalogIncarnationId("incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var binding = LanceWriteBinding.newBuilder().setCatalog(catalog).setOutputHandle(
                    SerializedConnectorOutputHandle.newBuilder().setTypeUrl(codec.typeUrl())
                        .setCodecVersion(codec.codecVersion()).setPayload(ByteString.copyFrom(handle))
                        .setPayloadChecksum(ProtocolChecksums.sha256(handle))
                        .addAllWriteColumnNames(allocation.writeColumnNames()))
                .setDatasetUri(allocation.datasetUri()).setWriteId(allocation.writeId())
                .setGeneration(allocation.generation()).setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE)
                .setSchemaFenceSha256(fence).setAllocationStagingPrefix(allocation.stagingPrefix())
                .setOriginalInputAllocation(original).addAllWriteColumnNames(allocation.writeColumnNames()).build();
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("execution").setTaskId("worker-task")
                .setPlanEpoch(1).setFencingToken(1).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("incarnation").setFencingToken(1)).build();
        var unbound = WriteOutputBinding.newBuilder().setLance(binding).build();
        var request = TaskRequest.newBuilder().setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setResourceGrant(StageResourceGrant.newBuilder().setSpillBytes(original.getMaximumTotalBytes())
                        .setObjectStoreWriteBytes(original.getMaximumTotalBytes()))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(
                        WriteTaskOptions.newBuilder().setOutputBinding(unbound))).build();
        var root = allocation.datasetUri() + "/" + NativeWriteBinder.attemptPrefix(allocation.stagingPrefix(), attempt)
                + "/original-arrow";
        var scope = ProtocolChecksums.sha256(new byte[]{2}).getDigest();
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root)
                .setRequireS3Version(true).setExactRevisionScopeSha256(scope).build();
        var planned = OriginalArrowInputTaskPlan.bind(request, original, authority);
        var issued = OriginalArrowInputTaskPlan.require(planned);
        String uri = issued.getObjectUris(0);
        var receipt = ArtifactObject.newBuilder().setObjectId("original-0").setOpaqueUri(uri)
                .setChecksum(ProtocolChecksums.sha256(new byte[]{3})).setRowCount(1).setSizeBytes(256)
                .setObjectRole("TABULAR_DATA").setSourceObjectId(attempt.getTaskId())
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT).setS3VersionId("version")
                .setExactRevision(ExactObjectRevisionRef.newBuilder().setProvider(
                        ExactObjectRevisionRef.Provider.PROVIDER_S3).setScopeSha256(scope)
                        .setObjectKey(URI.create(uri).getPath().substring(1)).setVersionId("version").setSizeBytes(256));
        var winner = LanceOriginalArrowInputFragment.newBuilder().setContractVersion(1).setTaskAttempt(attempt)
                .setAllocationSha256(ProtocolChecksums.sha256(issued.toByteArray())).setIssuedTask(issued)
                .addObjects(receipt).setRowsWritten(1).setInputBytes(256).build();
        var context = new DistributedWriteCommitContext("execution", output.table().tenantId(), 0,
                unbound.toByteArray(), "a".repeat(64), "fixture", LanceWriteReceiptFixtures.receipt(), null);
        assertThat(LanceCommitFragments.validate(output, List.of(winner.toByteArray()), context))
                .isEqualTo(new LanceCommitFragments.RowCounts(1, 0));
    }

    private static ConnectorSession session() {
        return session(Optional.empty());
    }

    private static ConnectorSession session(Optional<ConnectorQueryAuthority> authority) {
        return new ConnectorSession() {
            @Override public String getUser() { return "fixture"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lance"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return authority; }
        };
    }
}
