package org.pangrova.coordinator.streaming;

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcSourceInventory.PartitionExtent;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.KeyField;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.TransportKey;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.enums.CdcSourceScalarType;
import org.pangrova.streaming.api.source.CdcBufferBudget;
import org.pangrova.streaming.cdc.CdcRangeIngestSpec;
import org.pangrova.streaming.cdc.CdcTaskRange;
import org.pangrova.coordinator.streaming.CdcFixedKeyCohort.ObservedChange;
import org.pangrova.coordinator.streaming.CdcFixedKeyCohort.Scope;
import org.pangrova.types.enums.PangrovaType;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcFixedKeyCohortTest {
    private static final String DECLARATION = Sha256Digests.sha256Hex("fixture declaration");
    private static final String UPDATED_DECLARATION = Sha256Digests.sha256Hex("evolved fixture declaration");
    private static final TopicPartitionOffset FIRST = new TopicPartitionOffset("events", 0);
    private static final TopicPartitionOffset SECOND = new TopicPartitionOffset("events", 1);
    private static final List<Column> TARGET = List.of(new Column("id", PangrovaType.BIGINT, OptionalInt.of(1)));

    @Test
    void boundedInterleavedKeysRetainOnlyTheirOwnOffsetOrder() {
        var source = inventory(4, 4);
        var scope = scope(source, inventory(6, 7), DECLARATION, Map.of(FIRST, 4L, SECOND, 4L), 1024);
        var first = change(FIRST, 0, 1, DECLARATION);
        var second = change(SECOND, 1, 2, DECLARATION);
        var laterFirst = change(FIRST, 3, 1, DECLARATION);
        var laterSecond = change(SECOND, 3, 2, DECLARATION);
        var groups = CdcFixedKeyCohort.group(scope, List.of(second, first, laterSecond, laterFirst), TARGET);
        assertThat(groups).containsExactlyInAnyOrderEntriesOf(Map.of(
                CdcRow.of(Map.of("id", 1L)), List.of(first, laterFirst),
                CdcRow.of(Map.of("id", 2L)), List.of(second, laterSecond)));
    }

    @Test
    void schemaEvolutionAndMembershipChangeRequireAnotherIndependentObservation() {
        var source = inventory(4, 4);
        var valid = scope(source, source, DECLARATION, Map.of(FIRST, 4L, SECOND, 4L), 1024);
        assertThatThrownBy(() -> CdcFixedKeyCohort.group(valid,
                List.of(change(FIRST, 0, 1, UPDATED_DECLARATION)), TARGET))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("fixed key declaration");
        var related = change(FIRST, 0, 1, DECLARATION);
        var otherTable = new ObservedChange(related.source(), related.offset(), related.payloadBytes(), related.key(),
                new CdcEnvelope(CdcOperation.INSERT, "raw.customers", null, related.envelope().after(),
                        Optional.empty(), 1, Map.of()));
        assertThatThrownBy(() -> CdcFixedKeyCohort.group(valid, List.of(otherTable), TARGET))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("fixed key declaration");
        var expanded = new CdcSourceInventory("fixture", "topic", List.of(
                new PartitionExtent("events", 0, 0, 4), new PartitionExtent("events", 1, 0, 4),
                new PartitionExtent("events", 2, 0, 0)));
        assertThatThrownBy(() -> CdcFixedKeyCohort.group(
                scope(source, expanded, DECLARATION, Map.of(FIRST, 4L, SECOND, 4L), 1024), List.of(), TARGET))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("membership");
    }

    @Test
    void incompleteReadingAndBudgetExhaustionCannotFinishObservedCohort() {
        var source = inventory(4, 4);
        var incomplete = scope(source, source, DECLARATION, Map.of(FIRST, 4L, SECOND, 3L), 1024);
        assertThatThrownBy(() -> CdcFixedKeyCohort.group(incomplete, List.of(), TARGET))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("complete bounded ranges");
        var budget = scope(source, source, DECLARATION, Map.of(FIRST, 4L, SECOND, 4L), 63);
        assertThatThrownBy(() -> CdcFixedKeyCohort.group(budget,
                List.of(change(FIRST, 0, 1, DECLARATION), change(SECOND, 0, 2, DECLARATION)), TARGET))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("payload budget");
    }

    private static CdcSourceInventory inventory(long first, long second) {
        return new CdcSourceInventory("fixture", "topic", List.of(
                new PartitionExtent("events", 0, 0, first), new PartitionExtent("events", 1, 0, second)));
    }

    private static Scope scope(CdcSourceInventory before, CdcSourceInventory after, String keyDeclaration,
            Map<TopicPartitionOffset, Long> traversed, long payloadBytes) {
        var admitted = new CdcRangeIngestSpec("stream", "source", before.physicalSource(),
                List.of(new CdcTaskRange("events", 0, 0, 4), new CdcTaskRange("events", 1, 0, 4)),
                2, Duration.ofMillis(20), Duration.ofSeconds(1), new CdcBufferBudget(payloadBytes, 1024));
        return new Scope(admitted, before, after, "raw.events", keyDeclaration, traversed);
    }

    private static ObservedChange change(TopicPartitionOffset source, long offset, long id, String declaration) {
        var transport = new TransportKey(Optional.of("fixture.Key"), declaration, Sha256Digests.sha256Hex("key:" + id),
                List.of(new KeyField("id", CdcSourceScalarType.INT64, false, id)));
        var row = CdcRow.of(Map.of("id", id));
        return new ObservedChange(source, offset, 32, transport,
                new CdcEnvelope(CdcOperation.INSERT, "raw.events", null, row, Optional.empty(), 1, Map.of()));
    }
}
