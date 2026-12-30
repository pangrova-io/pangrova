package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableState;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceRetainedSourceAuthorityTest {
    @Test
    void physicalSelectorRequiresTheSameGenerationAndOriginalManifest(@TempDir Path warehouse) throws Exception {
        var pair = new LanceHistoricalReadTestData(warehouse).sdkPair();
        var deployment = new SourceCatalogDeployment(LanceHistoricalReadTestData.CATALOG, "sdk-history", 1);
        var catalog = LanceHistoricalReadFixture.readOnly(deployment, List.of(pair.before(), pair.after()));
        var first = pair.before().state();
        var live = LanceCatalogStore.decode(pair.after().state());
        var selector = LanceCatalogStore.state((LanceTableHandle) live.withTimeTravelSnapshot("1"));
        var original = SourceRetentionIdentity.from(catalog.snapshot(first).reference());
        assertThat(SourceRetentionIdentity.from(catalog.snapshot(selector).reference())).isEqualTo(original);
        assertThat(original.manifestSha256()).isEqualTo(LanceHistoricalReadTestData.hex(
                LanceHistoricalReadTestData.digest(pair.before().manifest())));
        assertThat(SourceRetentionIdentity.from(catalog.snapshot(pair.after().state()).reference()))
                .isNotEqualTo(original);

        var substituted = new SourceTableState(first.key(), first.tableId(), first.datasetUri(),
                first.generation() + 1, first.revision(), first.version(), first.rows(),
                first.schemaSha256(), first.payload());
        assertThatThrownBy(() -> catalog.snapshot(substituted)).hasMessageContaining("Selected source differs");
        var future = LanceCatalogStore.state((LanceTableHandle) live.withTimeTravelSnapshot("3"));
        assertThatThrownBy(() -> catalog.snapshot(future)).hasMessageContaining("Selected source differs");
    }
}
