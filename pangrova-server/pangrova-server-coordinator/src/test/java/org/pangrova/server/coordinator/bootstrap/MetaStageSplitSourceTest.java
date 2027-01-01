package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.governance.api.enums.QualityQueryType;
import org.pangrova.governance.api.lineage.SourceSnapshot;
import org.pangrova.governance.api.quality.QualityReadRequest;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaStageSplitSourceTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "sales", "orders");
    private static final String KEY = "lake.sales.orders";
    private static final SourceSnapshot COUNTED = new SourceSnapshot("iceberg", "71");

    @Test
    void onlyTheSampleMayUseAnExactCountSelector() {
        var ordinary = Optional.<QualityReadRequest>empty();
        var count = request(QualityQueryType.COUNTS, Map.of());
        for (var read : List.of(ordinary, count)) {
            assertThat(MetaStageSplitSource.requireSelection(Map.of(), TABLE, 71, read)).isEmpty();
            assertThatThrownBy(() -> MetaStageSplitSource.requireSelection(Map.of(KEY, 71L), TABLE, 71, read))
                    .isInstanceOf(SecurityException.class);
        }
        var sample = request(QualityQueryType.SAMPLES, Map.of(KEY, COUNTED));
        assertThat(MetaStageSplitSource.requireSelection(Map.of(KEY, 71L), TABLE, 71, sample)).contains(COUNTED);
        for (var changed : List.of(Map.<String, Long>of(), Map.of(KEY, 72L), Map.of("lake.sales.other", 71L),
                Map.of(KEY, 71L, "lake.sales.other", 71L))) {
            assertThatThrownBy(() -> MetaStageSplitSource.requireSelection(changed, TABLE, 71, sample))
                    .isInstanceOf(SecurityException.class);
        }
    }

    @Test
    void aFreshSelectionCannotReplaceTheObservedTableAndSnapshot() {
        for (var sources : List.of(Map.<String, SourceSnapshot>of(), Map.of("lake.sales.other", COUNTED),
                Map.of(KEY, COUNTED, "lake.sales.other", COUNTED), Map.of(KEY, new SourceSnapshot(null, "71")),
                Map.of(KEY, new SourceSnapshot("iceberg", "70")))) {
            var sample = request(QualityQueryType.SAMPLES, sources);
            assertThatThrownBy(() -> MetaStageSplitSource.requireSelection(Map.of(KEY, 71L), TABLE, 71, sample))
                    .isInstanceOf(SecurityException.class);
        }
    }

    private static Optional<QualityReadRequest> request(QualityQueryType type, Map<String, SourceSnapshot> sources) {
        return Optional.of(new QualityReadRequest(7, TABLE.catalog(), TABLE.schema(), TABLE.table(), UUID.randomUUID(),
                "id > 0", type, sources));
    }
}
