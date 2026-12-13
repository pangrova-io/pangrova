package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease.Role;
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
        var locator = new LanceCompactionFinalCommand(1, Role.PRODUCER, UUID.randomUUID(),
                "a".repeat(64), "b".repeat(32), "c".repeat(64));
        var catalog = CatalogExecutionBinding.newBuilder().setConnectorProvider("lance")
                .setCatalogName("source").setCatalogIncarnationId("incarnation").setCatalogRevision(7)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        var opened = LanceFinalizationCatalogExchange.Opened.from(locator, "tenant", catalog);
        assertThat(opened.tenant()).isEqualTo("tenant");
        opened.canonicalCatalog()[0] = 0;
        assertThat(opened.reopen(locator)).isEqualTo(catalog);
        var other = new LanceCompactionFinalCommand(1, Role.OBSERVER, locator.run(),
                locator.intentSha256(), locator.invocationId(), locator.requestSha256());
        assertThatThrownBy(() -> opened.reopen(other))
                .isInstanceOf(IOException.class).hasMessageContaining("locator differs");
        assertThatThrownBy(() -> LanceFinalizationCatalogExchange.Opened.from(locator, "tenant",
                catalog.toBuilder().setConnectorProvider("iceberg").build()))
                .isInstanceOf(IOException.class).hasMessageContaining("noncanonical");
        assertThatThrownBy(() -> LanceFinalizationCatalogExchange.Opened.from(locator, "tenant",
                catalog.toBuilder().setConfigurationFingerprint(Checksum.getDefaultInstance()).build()))
                .isInstanceOf(IOException.class).hasMessageContaining("noncanonical");
    }
}
