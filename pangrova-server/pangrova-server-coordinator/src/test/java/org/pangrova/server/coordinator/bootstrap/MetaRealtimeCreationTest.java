package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.RealtimeEventPublicationClient.Genesis;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.NativeRealtimeEventInitializationCodec;
import org.pangrova.protocol.catalog.NativeRealtimeGenesisCodec;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceEventGenesisRequest;
import org.pangrova.protocol.v2.LanceMutationIntent;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.time.Instant;
import java.util.HexFormat;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaRealtimeCreationTest {
    private static final String CREATE = "CREATE TABLE events_catalog.default.events ("
            + RealtimeCdcEventSchema.columns().stream()
                .map(c -> "\"" + c.name() + "\" " + c.type().name() + (c.nullable() ? "" : " NOT NULL"))
                .collect(Collectors.joining(", "))
            + ", PRIMARY KEY (event_id)) WITH ('cdc.target.kind'='EVENT_TABLE')";

    private static void validate(String sql) {
        var statement = (CreateTableStatement) new AntlrSqlParser().parse(sql);
        var definition = TableDeclarationCompiler.compile(new SchemaTableName("default", "events"), statement);
        MetaCreateTableTask.requireRealtimeEvent(statement, definition);
    }

    @Test
    void onlyExactEventSchemaSurvivesTheSqlProjection() {
        validate(CREATE);
        assertThatThrownBy(() -> validate(CREATE.replace("PRIMARY KEY (event_id)", "PRIMARY KEY (topic)")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> validate(CREATE.replaceFirst(" NOT NULL", "")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> validate(CREATE.replace("\"offset\" BIGINT", "\"offset\" INTEGER")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void sameNameRebuildAndChangedOwnerCannotReuseTheOriginalCommand() {
        var declaration = declaration("q1");
        var id = ByteString.copyFrom(HexFormat.of().parseHex(Genesis.membership(declaration)));
        var input = LanceEventGenesisRequest.newBuilder().setExecutionId("q1").setIntentSha256(id)
                .setTransactionUuid(NativeRealtimeGenesisCodec.transactionUuid(id))
                .setTimestampMillis(1).setMetadataBudgetBytes(NativeRealtimeGenesisCodec.MAX_METADATA_BYTES)
                .setSchemaSha256(declaration.schema()).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
                        .setOwnerIncarnation("instance").setFencingToken(1))
                .setTargetWorkerId("worker").setTargetWorker(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("domain").setIncarnationId("worker-process"));
        var request = DatasetSchemaFingerprintRequest.newBuilder()
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("events_catalog")
                        .setCatalogRevision(1).setCatalogIncarnationId("catalog-id"))
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"))
                .setSchemaProfile(LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT)
                .setDeadlineEpochMs(100).setEventGenesis(input).build();
        var original = new Genesis(declaration, "a".repeat(64), request);
        var replacement = declaration("q2");
        assertThat(Genesis.membership(declaration)).isEqualTo(Genesis.membership(declaration("q1")))
                .isNotEqualTo(Genesis.membership(replacement));
        assertThatThrownBy(() -> new Genesis(replacement, original.release(), request))
                .isInstanceOf(io.grpc.StatusRuntimeException.class)
                .hasMessageContaining("Realtime genesis differs from its original CREATE");
        var changed = request.toBuilder();
        changed.getEventGenesisBuilder().getExecutionOwnerBuilder().setFencingToken(2);
        assertThatThrownBy(() -> new Genesis(declaration, original.release(), changed.build()))
                .isInstanceOf(io.grpc.StatusRuntimeException.class)
                .hasMessageContaining("Realtime genesis differs from its original CREATE");
    }

    @Test
    void emptySnapshotCarriesExactManifestAndOriginalTransactionButNoDataMembers() {
        var declaration = declaration("q1");
        var source = declaration.source();
        var membership = Genesis.membership(declaration);
        var manifest = receipt(source, "_pangrova/prepared/" + membership + ".manifest");
        var transaction = receipt(source, "_transactions/0-00000000-0000-8000-8000-000000000005.txn");
        var pair = new RealtimeEventInitializationEvidence.Verified(manifest, transaction);
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment(
                source.catalog(), source.deploymentIncarnation(), source.deploymentRevision()), source.tenant(),
                source.tableId(), source.generation(), source.datasetUri(), 1,
                "_pangrova/prepared/" + membership + ".manifest", HexFormat.of().parseHex(manifest.sha256()),
                declaration.schema().toByteArray(), manifest.revision().sizeBytes(), "V2", membership,
                source.deploymentRevision(), source.exactStorageScopeSha256());
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(source.catalog())
                .setCatalogRevision(source.deploymentRevision()).setCatalogIncarnationId(source.deploymentIncarnation())
                .setConnectorProvider("lance").setConfigurationFingerprint(ProtocolChecksums.sha256(
                        ByteString.copyFromUtf8("config"))).build();
        var security = SecurityContext.newBuilder().setTenantId(source.tenant()).setPrincipal(declaration.actor()).build();
        var intent = LanceMutationIntent.newBuilder().setPublicationIntentId("a".repeat(64))
                .setTransactionUuid("00000000-0000-8000-8000-000000000006").setTimestampEpochNanos(1).build();
        var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId("owner").setOwnerIncarnation("instance")
                .setFencingToken(1).build();
        var worker = WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("domain")
                .setIncarnationId("process").build();
        var request = NativeRealtimeEventInitializationCodec.prepareEmpty(snapshot, catalog, security, pair,
                intent, "q1", owner, 1, 100, "worker", worker);
        assertThat(request.getSource().getExactReceipts().getCompleteDataObjects()).isZero();
        assertThat(RealtimeEventInitializationEvidence.emptyCreate(request)).isEqualTo(pair);
        var altered = request.toBuilder();
        altered.getBaseTransactionBuilder().setRelativePath("_transactions/1-00000000-0000-8000-8000-000000000005.txn");
        assertThatThrownBy(() -> NativeRealtimeEventInitializationCodec.requireRequest(altered.build()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static ExactReceipt receipt(SourceIdentity source, String path) {
        var revision = new ExactObjectRevision(StorageType.S3, source.exactStorageScopeSha256(),
                source.tableId() + ".lance/" + path, "exact-version", 128);
        return new ExactReceipt(source.datasetUri() + "/" + path, revision, "4".repeat(64));
    }

    private static LanceDeclarationClient.Intent declaration(String execution) {
        var anchor = new ExecutionAnchor(execution, "owner", "instance", 1,
                Instant.ofEpochMilli(1), Instant.ofEpochMilli(100));
        var owner = new DdlOwner(anchor, "1".repeat(64), 1);
        var acceptance = "2".repeat(64);
        var id = LanceDeclarationClient.physicalId(execution, acceptance);
        var source = new SourceIdentity("tenant", "events_catalog", "default", "events", id,
                "s3://warehouse/" + id + ".lance", "catalog-id", 1, 1, "3".repeat(64));
        return new LanceDeclarationClient.Intent(owner, acceptance, "alice", 1, 1, source,
                ByteString.copyFromUtf8("x".repeat(32)), ByteString.copyFromUtf8("declaration"));
    }
}
