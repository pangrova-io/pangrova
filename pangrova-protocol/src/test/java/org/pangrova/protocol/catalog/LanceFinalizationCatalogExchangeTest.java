package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import java.io.IOException;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceFinalizationCatalogExchangeTest {
    @Test
    void opensOnlyTheOriginalCatalogLocatorAndHasNoCredentialFields() throws Exception {
        var locator = new LanceCompactionFinalCommand(1, LanceFinalizationRole.PRODUCER, UUID.randomUUID(),
                "a".repeat(64), "b".repeat(32), "c".repeat(64));
        var catalog = CatalogExecutionBinding.newBuilder().setConnectorProvider("lance")
                .setCatalogName("source").setCatalogIncarnationId("incarnation").setCatalogRevision(7)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var input = input(locator);
        var opened = LanceFinalizationCatalogExchange.Opened.from(locator, "tenant", catalog, input);
        assertThat(opened.tenant()).isEqualTo("tenant");
        opened.canonicalCatalog()[0] = 0;
        assertThat(opened.reopen(locator)).isEqualTo(catalog);
        var other = new LanceCompactionFinalCommand(1, LanceFinalizationRole.OBSERVER, locator.run(),
                locator.intentSha256(), locator.invocationId(), locator.requestSha256());
        assertThatThrownBy(() -> opened.reopen(other))
                .isInstanceOf(IOException.class).hasMessageContaining("locator differs");
        assertThatThrownBy(() -> LanceFinalizationCatalogExchange.Opened.from(locator, "tenant",
                catalog.toBuilder().setConnectorProvider("iceberg").build(), input))
                .isInstanceOf(IOException.class).hasMessageContaining("noncanonical");
        assertThatThrownBy(() -> LanceFinalizationCatalogExchange.Opened.from(locator, "tenant",
                catalog.toBuilder().setConfigurationFingerprint(Checksum.getDefaultInstance()).build(), input))
                .isInstanceOf(IOException.class).hasMessageContaining("noncanonical");
    }

    @Test
    void roundTripsOnlyTheExactDurableRoleAndFiniteOriginalAssignment() throws Exception {
        var run = UUID.randomUUID();
        var invocation = new org.pangrova.connector.api.metadata.SourcePrepareInvocation(run.toString(),
                "a".repeat(64), "b".repeat(32), LanceCompactionFinalCommand.pageIndex(LanceFinalizationRole.PRODUCER),
                LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.PRODUCER), "https://producer.example:8443/internal",
                java.util.HexFormat.of().parseHex("c".repeat(64)));
        var locator = LanceCompactionFinalCommand.from(LanceFinalizationRole.PRODUCER, invocation);
        var catalog = CatalogExecutionBinding.newBuilder().setConnectorProvider("lance")
                .setCatalogName("source").setCatalogIncarnationId("incarnation").setCatalogRevision(7)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var owner = new org.pangrova.execution.api.ownership.ExecutionAnchor(run.toString(),
                "coordinator", "incarnation", 8, java.time.Instant.EPOCH, java.time.Instant.ofEpochMilli(100));
        var producer = target("producer");
        var observer = target("observer");
        var lease = new LanceCompactionFinalWorkerLease(owner, 2, 75, producer, observer,
                LanceFinalizationRole.PRODUCER, 4096, 2048);
        var role = new LanceFinalizationCatalogExchange.RoleInput(lease, invocation);
        var opened = LanceFinalizationCatalogExchange.Opened.from(locator, "tenant", catalog, role);
        var decoded = CompactionStageFrames.encode(opened, LanceFinalizationCatalogExchange.MAX_FRAME_BYTES)
                .read(LanceFinalizationCatalogExchange.Opened.class);
        assertThat(decoded.reopen(locator)).isEqualTo(catalog);
        assertThat(decoded.roleInput().assignment()).isEqualTo(lease);
        assertThat(decoded.roleInput().invocation().requestSha256())
                .isEqualTo(invocation.requestSha256());

        var wrong = new LanceCompactionFinalWorkerLease(owner, 2, 75, producer, observer,
                LanceFinalizationRole.OBSERVER, 4096, 2048);
        assertThatThrownBy(() -> LanceFinalizationCatalogExchange.Opened.from(locator, "tenant", catalog,
                new LanceFinalizationCatalogExchange.RoleInput(wrong, invocation)))
                .hasMessageContaining("differs from its original issuance");
    }

    private static LanceFinalizationCatalogExchange.RoleInput input(LanceCompactionFinalCommand locator) {
        var anchor = new org.pangrova.execution.api.ownership.ExecutionAnchor(locator.run().toString(),
                "coordinator", "incarnation", 8, java.time.Instant.EPOCH, java.time.Instant.ofEpochMilli(100));
        var lease = new LanceCompactionFinalWorkerLease(anchor, 2, 75, target("producer"), target("observer"),
                locator.role(), 4096, 2048);
        var invocation = new org.pangrova.connector.api.metadata.SourcePrepareInvocation(locator.run().toString(),
                locator.intentSha256(), locator.invocationId(), LanceCompactionFinalCommand.pageIndex(locator.role()),
                LanceCompactionFinalCommand.afterPath(locator.role()), "https://producer.example:8443/internal",
                java.util.HexFormat.of().parseHex(locator.requestSha256()));
        return new LanceFinalizationCatalogExchange.RoleInput(lease, invocation);
    }

    private static LanceCompactionFinalWorkerLease.Target target(String name) {
        return new LanceCompactionFinalWorkerLease.Target(name,
                new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                        UUID.randomUUID().toString(), UUID.randomUUID().toString()));
    }

}
