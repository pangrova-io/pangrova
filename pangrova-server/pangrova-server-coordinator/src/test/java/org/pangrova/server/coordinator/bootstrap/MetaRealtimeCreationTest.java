package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.LanceDeclarationClient;
import org.pangrova.metastore.client.RealtimeEventPublicationClient.Genesis;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.SourceIdentity;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.planner.metadata.TableDeclarationCompiler;
import org.pangrova.protocol.catalog.NativeRealtimeGenesisCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DatasetSchemaFingerprintRequest;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceEventGenesisRequest;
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
