package org.pangrova.coordinator.streaming;

// behaviour: streaming.cdc-write-authority

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.enums.RealtimeCdcWriteQualification;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.RealtimeCdcWriteMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.exception.UnsupportedCdcTargetException;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcWriteAuthorityTest {

    @Test
    void parsesTheExplicitCdcWriteActions() {
        assertThat(CdcWriteAuthority.privileges(state("insert, update")))
                .containsExactlyInAnyOrder(Privilege.INSERT, Privilege.UPDATE);
        assertThat(CdcWriteAuthority.privileges(state("DELETE")))
                .containsExactly(Privilege.DELETE);
    }

    @Test
    void missingOrNonWritePrivilegesFailClosed() {
        assertThatThrownBy(() -> CdcWriteAuthority.privileges(state(null)))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("cdc.write.privileges");
        assertThatThrownBy(() -> CdcWriteAuthority.privileges(state("SELECT")))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("Invalid CDC write action");
        assertThatThrownBy(() -> CdcWriteAuthority.privileges(state(" , ")))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("at least one write action");
    }

    @Test
    void explicitEventTableModeRemainsDistinctFromBusinessMutation() {
        var ordinary = state("UPDATE,DELETE");
        var events = ordinary.toBuilder().streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY,
                "UPDATE,DELETE", StreamState.TARGET_KIND_PROPERTY, "EVENT_TABLE")).build();
        assertThat(ordinary.targetKind()).isEqualTo(org.pangrova.common.enums.CdcTargetKind.BUSINESS_ROWS);
        assertThat(events.targetKind()).isEqualTo(org.pangrova.common.enums.CdcTargetKind.EVENT_TABLE);
        assertThat(CdcWriteAuthority.privileges(events)).containsExactlyInAnyOrder(Privilege.UPDATE, Privilege.DELETE);
        var mode = new org.pangrova.coordinator.query.task.write.WriteAllocationIntent(
                org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle.MODE, Map.of());
        org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle handle = new EventHandle();
        var binding = org.pangrova.protocol.v2.WriteOutputBinding.newBuilder()
                .setConnector(org.pangrova.protocol.v2.ConnectorWriteBinding.getDefaultInstance()).build();
        var receipt = new org.pangrova.connector.api.commit.WriteAuthorizationReceipt(new byte[]{1},
                new org.pangrova.connector.api.commit.WriteDeclarationSnapshot(
                        new org.pangrova.connector.api.metadata.table.QualifiedTableName("catalog", "schema", "target"),
                        "0".repeat(64), "0".repeat(64), false));
        var plan = new CdcWriteAuthority.CdcWritePlan(handle, binding, receipt, mode);
        assertThat(plan.outputHandle().writeMode()).isEqualTo(mode.sqlWriteMode());
        assertThat(plan.writeBinding()).isEqualTo(binding);
    }

    @Test
    void rejectsUnsupportedGenerationsPermanentlyButLeavesWorkerShortagesTransient() {
        assertThatThrownBy(() -> allocateEvents(RealtimeCdcWriteQualification.UNSUPPORTED_TARGET))
                .isExactlyInstanceOf(UnsupportedCdcTargetException.class)
                .hasMessageContaining("Target table generation");
        assertThatThrownBy(() -> allocateEvents(RealtimeCdcWriteQualification.RUNTIME_UNAVAILABLE))
                .isExactlyInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("no qualified realtime event-table writer");
        assertThatThrownBy(() -> allocateEvents(RealtimeCdcWriteQualification.READY))
                .isExactlyInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("write authority reached");
    }

    private static void allocateEvents(RealtimeCdcWriteQualification qualification) {
        var events = state("INSERT").toBuilder().streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY,
                "INSERT", StreamState.TARGET_KIND_PROPERTY, "EVENT_TABLE")).build();
        var loader = CdcWriteAuthorityTest.class.getClassLoader();
        var catalog = (CatalogHandle) Proxy.newProxyInstance(loader, new Class<?>[] {CatalogHandle.class},
                (proxy, method, args) -> { throw new AssertionError("Unexpected binding: " + method); });
        var declaration = new ConnectorTableMetadata(new SchemaTableName("schema", "target"),
                RealtimeCdcEventSchema.names(), RealtimeCdcEventSchema.columns().stream()
                        .map(field -> new ConnectorTableMetadata.Column(field.name(), field.type())).toList(),
                Map.of(CdcTargetKind.PROPERTY, CdcTargetKind.EVENT_TABLE.name()));
        var metadata = (ConnectorMetadata) Proxy.newProxyInstance(loader,
                new Class<?>[] {ConnectorMetadata.class, RealtimeCdcWriteMetadata.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getTableHandle" -> new ConnectorTableHandle() {};
                    case "getTableMetadata" -> declaration;
                    case "realtimeCdcWriteQualification" -> qualification;
                    default -> throw new AssertionError("Unexpected allocation: " + method);
                });
        CdcWriteAuthority.allocate(events, catalog, metadata, new Session(), request -> {
            throw new AccessDeniedException("write authority reached");
        });
    }

    @Test
    void registeredPlanCarriesTheExactCdcSourceCommitIdentity() {
        var tracker = new org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker();
        var source = new CdcSourceCommitIdentity("stream", "epoch",
                List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 10, 20)),
                Optional.empty(), Optional.empty(),
                Optional.of(new CdcSourceIncarnation("kafka", "cluster/topic-id")));
        var receipt = new org.pangrova.connector.api.commit.WriteAuthorizationReceipt(
                new byte[]{1},
                new org.pangrova.connector.api.commit.WriteDeclarationSnapshot(
                        new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                                "catalog", "schema", "target"),
                        "0".repeat(64), "0".repeat(64), false));
        var plan = new CdcWriteAuthority.CdcWritePlan(new Handle(),
                org.pangrova.protocol.v2.WriteOutputBinding.newBuilder()
                        .setConnector(org.pangrova.protocol.v2.ConnectorWriteBinding.getDefaultInstance())
                        .build(), receipt,
                new org.pangrova.coordinator.query.task.write.WriteAllocationIntent(
                        "MERGE", java.util.Map.of()));
        plan.register(tracker, "q-cdc", "catalog", new Session(), source);

        assertThat(tracker.peekWriteState("q-cdc").cdcSource()).isEqualTo(source);
    }

    private static final class EventHandle implements org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle {
        @Override public org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation eventAllocation() {
            var base = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment("catalog", "fixture", 1),
                    "tenant-a", "event-table", 1, "file:///fixture/events", 7,
                    "_pangrova/prepared/" + "1".repeat(64) + ".manifest", new byte[32], new byte[32], 20,
                    "V2", "1".repeat(64), 1);
            return new org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation(base, "fixture-memwal",
                    java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"));
        }
    }

    private static final class Handle
            implements org.pangrova.connector.api.metadata.ConnectorOutputTableHandle { }

    private static final class Session implements org.pangrova.connector.api.session.ConnectorSession {
        @Override public String getUser() { return "creator"; }
        @Override public java.util.Optional<String> getCatalog() { return java.util.Optional.of("catalog"); }
        @Override public java.util.Optional<String> getSchema() { return java.util.Optional.of("schema"); }
        @Override public java.util.Map<String, String> getProperties() {
            return java.util.Map.of("tenant_id", "tenant-a");
        }
        @Override public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority>
                getQueryAuthority() {
            return java.util.Optional.empty();
        }
    }

    private static StreamState state(String privileges) {
        Map<String, String> properties = privileges == null
                ? Map.of()
                : Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, privileges);
        return new StreamState("stream", "tenant-a", "checkpoint-1",
                StreamLifecycleState.RUNNING, "catalog.schema.target", "kafka",
                Map.of("topic", "orders"), "debezium-json", properties,
                "creator", "coordinator-a", 1L, 1, null,
                0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
    }
}
