package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.protocol.v2.DataSplit;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetSelectedSourceEvidenceTest {
    @Test
    void malformedFormatsCannotBypassTheCatalogProof() {
        for (String format : java.util.List.of("lance", "Paimon", "UNKNOWN", "iceberg")) {
            var split = split(format.toLowerCase(java.util.Locale.ROOT));
            assertThatThrownBy(() -> DatasetSelectedSourceEvidence.requireSplit(hold(format), split))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Unsupported connector format");
        }
    }

    @Test
    void catalogRequirementIsBoundToTheOriginalFormat() {
        assertThatCode(() -> DatasetSelectedSourceEvidence.requireSplit(hold("ICEBERG"), split("iceberg")))
                .doesNotThrowAnyException();
        for (String format : java.util.List.of("LANCE", "PAIMON")) {
            assertThatThrownBy(() -> DatasetSelectedSourceEvidence.requireSplit(
                    hold(format), split(format.toLowerCase(java.util.Locale.ROOT))))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> DatasetSelectedSourceEvidence.requireSplit(hold("ICEBERG"), split("lance")))
                .isInstanceOf(IllegalStateException.class);
    }

    private static DatasetSourceHold hold(String format) {
        return new DatasetSourceHold(new Source("catalog.db.events", "7", format, "uuid", "s3://bucket/events",
                "a".repeat(64)), "b".repeat(64), "original", "owner");
    }

    private static DataSplit split(String connector) {
        return DataSplit.newBuilder().setConnectorId(connector).setSplitId("split")
                .setSourceId("catalog.db.events").setSourceSnapshot("7").build();
    }
}
