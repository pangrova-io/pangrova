package org.pangrova.coordinator.streaming;

import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CdcTaskPlannerTest {

    @Test
    void plansTasksFromCommittedOffsetsAndCurrentLogEnds() {
        var reader = new Reader();
        var observed = CdcTaskPlanner.SourceOffsets.observe(reader);
        CdcTaskPlanner.CdcTaskPlan plan = CdcTaskPlanner.plan(
                stream(), observed, plan(), Map.of(new TopicPartitionOffset("orders", 0), 4L,
                        new TopicPartitionOffset("orders", 1), 0L),
                100L, 100L, 2, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);

        assertThat(plan.tasks()).hasSize(1);
        assertThat(plan.tasks().get(0).getAttempt().getTaskId()).isEqualTo("task-0");
        assertThat(plan.tasks().get(0).getCdcIngest().getRangesList())
                .extracting(range -> range.getTopic() + "@" + range.getPartition()
                        + ":" + range.getStartOffset() + "-" + range.getEndOffset())
                .containsExactlyInAnyOrder("orders@0:4-10", "orders@1:0-12");
        assertThat(plan.endOffsets()).containsEntry(
                new TopicPartitionOffset("orders", 0), 10L)
                .containsEntry(new TopicPartitionOffset("orders", 1), 12L);
        assertThat(reader.partitionReads).isZero();
        assertThat(reader.endOffsetReads).isZero();
        assertThat(reader.inventoryReads).isEqualTo(1);
    }

    @Test
    void acknowledgesOnlyOffsetsInTheBoundedBatch() {
        var first = new TopicPartitionOffset("orders", 0);
        var second = new TopicPartitionOffset("orders", 1);
        var plan = CdcTaskPlanner.plan(
                stream(), CdcTaskPlanner.SourceOffsets.observe(new Reader()), plan(), Map.of(first, 4L, second, 12L),
                3L, 3L, 2, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);

        assertThat(plan.endOffsets()).containsExactlyEntriesOf(Map.of(first, 7L));
        assertThat(plan.tasks()).singleElement().satisfies(task ->
                assertThat(task.getCdcIngest().getRangesList()).singleElement().satisfies(range -> {
                    assertThat(range.getStartOffset()).isEqualTo(4L);
                    assertThat(range.getEndOffset()).isEqualTo(7L);
                }));
    }

    @Test
    void boundedPublicationRotatesBusyPartitionsWithoutCroppingTheOriginalInventory() {
        var partitions = java.util.stream.IntStream.range(0, 6)
                .mapToObj(partition -> new CdcSourceInventory.PartitionExtent("orders", partition, 0, 30)).toList();
        var physical = new CdcSourceInventory(stream().sourceProvider(), "local-source-fixture", partitions);
        var observed = new CdcTaskPlanner.SourceOffsets(physical);
        Map<TopicPartitionOffset, Long> checkpoint = new HashMap<>();
        partitions.forEach(partition -> checkpoint.put(
                new TopicPartitionOffset(partition.topic(), partition.partition()), 0L));
        var policy = new CdcWatermarkPolicy(java.util.UUID.randomUUID(), Duration.ofSeconds(5), physical);
        Optional<TopicPartitionOffset> cursor = Optional.empty();
        for (int cycle = 0; cycle < 3; cycle++) {
            var next = planWindow(observed, checkpoint, 3L, 3L, 2,
                    new CdcTaskPlanner.BatchWindow(2, cursor));
            assertThat(next.tasks()).hasSize(2);
            assertThat(next.sourceIdentity(stream()).ranges()).hasSize(4);
            int first = (cycle * 4) % 6;
            var selected = java.util.stream.IntStream.range(0, 4)
                    .mapToObj(i -> new TopicPartitionOffset("orders", (first + i) % 6)).toList();
            assertThat(next.endOffsets().keySet()).containsExactlyInAnyOrderElementsOf(selected);
            var ranges = next.sourceIdentity(stream()).ranges();
            for (var range : ranges) {
                var key = new TopicPartitionOffset(range.topic(), range.partition());
                assertThat(range.startOffset()).isEqualTo(checkpoint.get(key));
                assertThat(range.endOffset()).isEqualTo(checkpoint.get(key) + 3L);
            }
            var evidence = ranges.stream().map(range -> new RangeEvidence(range, 1, 0, 1, 0,
                    Optional.of(Instant.EPOCH), Optional.of(Instant.EPOCH))).toList();
            var committed = next.sourceWithEventTime(stream(), evidence, Optional.of(policy), physical);
            assertThat(committed.watermarkPolicy()).contains(policy);
            next.requireCommittedSource(committed);
            checkpoint.putAll(next.endOffsets());
            cursor = next.nextStartAfter();
            assertThat(cursor).contains(selected.get(3));
        }
        assertThat(checkpoint.values()).containsOnly(6L);
    }

    @Test
    void partialLastPartitionResumesFromItsDurableOffsetAfterOtherPartitionsGetATurn() {
        var observed = new CdcTaskPlanner.SourceOffsets(inventory());
        var first = new TopicPartitionOffset("orders", 0);
        var second = new TopicPartitionOffset("orders", 1);
        Map<TopicPartitionOffset, Long> checkpoint = new HashMap<>(Map.of(first, 0L, second, 0L));
        var firstBatch = planWindow(observed, checkpoint, 3L, 12L, 2,
                new CdcTaskPlanner.BatchWindow(1, Optional.empty()));
        assertThat(firstBatch.endOffsets()).containsExactlyEntriesOf(Map.of(first, 6L));
        assertThat(firstBatch.nextStartAfter()).contains(first);
        checkpoint.putAll(firstBatch.endOffsets());
        var secondBatch = planWindow(observed, checkpoint, 3L, 12L, 2,
                new CdcTaskPlanner.BatchWindow(1, firstBatch.nextStartAfter()));
        assertThat(secondBatch.endOffsets()).containsExactlyEntriesOf(Map.of(second, 6L));
        checkpoint.putAll(secondBatch.endOffsets());
        var thirdBatch = planWindow(observed, checkpoint, 3L, 12L, 2,
                new CdcTaskPlanner.BatchWindow(1, secondBatch.nextStartAfter()));
        assertThat(thirdBatch.sourceIdentity(stream()).ranges()).containsExactly(
                new CdcSourceCommitIdentity.OffsetRange("orders", 0, 6, 9),
                new CdcSourceCommitIdentity.OffsetRange("orders", 0, 9, 10));
        checkpoint.putAll(thirdBatch.endOffsets());
        var last = planWindow(observed, checkpoint, 3L, 12L, 2,
                new CdcTaskPlanner.BatchWindow(1, thirdBatch.nextStartAfter()));
        assertThat(last.endOffsets()).containsExactlyEntriesOf(Map.of(second, 12L));
        checkpoint.putAll(last.endOffsets());
        assertThat(observed.isIdle(checkpoint)).isTrue();
        var idle = planWindow(observed, checkpoint, 3L, 12L, 2,
                new CdcTaskPlanner.BatchWindow(1, last.nextStartAfter()));
        assertThat(idle.nextStartAfter()).isEmpty();
        assertThat(idle.tasks()).isEmpty();
    }

    @Test
    void durableOldestPendingHintStartsNextCanonicalWindowWithoutChangingExactOffsets() {
        var keys = java.util.stream.IntStream.range(0, 5)
                .mapToObj(partition -> new TopicPartitionOffset("orders", partition)).toList();
        var observed = new CdcTaskPlanner.SourceOffsets(new CdcSourceInventory(
                stream().sourceProvider(), "local-source-fixture",
                keys.stream().map(key -> new CdcSourceInventory.PartitionExtent(
                        key.topic(), key.partition(), 0, 100)).toList()));
        var starts = new HashMap<TopicPartitionOffset, Long>();
        keys.forEach(key -> starts.put(key, 70L));
        // The oldest partition is now idle. The next one is the oldest pending
        // key; its persisted schedule selects the original exact checkpoint range.
        starts.put(keys.get(1), 100L);
        var order = List.of(keys.get(1), keys.get(4), keys.get(2), keys.get(0), keys.get(3));
        var cursor = observed.startAfterOldestPending(starts, order);
        assertThat(cursor).contains(keys.get(3));
        var plan = planWindow(observed, starts, 10L, 10L, 1, new CdcTaskPlanner.BatchWindow(2, cursor));
        assertThat(plan.endOffsets()).containsExactlyInAnyOrderEntriesOf(
                Map.of(keys.get(4), 80L, keys.get(0), 80L));
        assertThat(plan.sourceIdentity(stream()).ranges()).containsExactly(
                new CdcSourceCommitIdentity.OffsetRange("orders", 0, 70, 80),
                new CdcSourceCommitIdentity.OffsetRange("orders", 4, 70, 80));
        assertThat(observed.startAfterOldestPending(starts, List.of(keys.get(0)))).contains(keys.get(4));
    }

    @Test
    void standardWindowBoundsTheEntirePublicationAtExistingTaskRangeWidth() {
        var partitions = java.util.stream.IntStream.range(0, 70)
                .mapToObj(partition -> new CdcSourceInventory.PartitionExtent("orders", partition, 0, 2_000)).toList();
        Map<TopicPartitionOffset, Long> checkpoint = new HashMap<>();
        partitions.forEach(partition -> checkpoint.put(
                new TopicPartitionOffset(partition.topic(), partition.partition()), 0L));
        var observed = new CdcTaskPlanner.SourceOffsets(new CdcSourceInventory(
                stream().sourceProvider(), "local-source-fixture", partitions));
        var next = CdcTaskPlanner.plan(stream(), observed, plan(), checkpoint,
                1_000L, 1_000L, 8, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);
        assertThat(next.tasks()).hasSize(8);
        assertThat(next.endOffsets()).hasSize(64);
        assertThat(next.tasks()).allSatisfy(task -> assertThat(task.getCdcIngest().getRangesCount()).isEqualTo(8));
        assertThat(next.endOffsets().values()).containsOnly(1_000L);
        assertThat(next.nextStartAfter()).contains(new TopicPartitionOffset("orders", 63));
    }

    private static CdcTaskPlanner.CdcTaskPlan planWindow(CdcTaskPlanner.SourceOffsets source,
            Map<TopicPartitionOffset, Long> checkpoint, long rangeLimit, long partitionLimit,
            int rangesPerTask, CdcTaskPlanner.BatchWindow window) {
        return CdcTaskPlanner.plan(stream(), source, plan(), checkpoint, rangeLimit, partitionLimit,
                rangesPerTask, window, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);
    }

    @Test
    void persistedBatchSizeCapsEachPartitionAndExactReceiptWithoutWideningANarrowerCallerBound() {
        var first = new TopicPartitionOffset("orders", 0);
        var second = new TopicPartitionOffset("orders", 1);
        var starts = Map.of(first, 4L, second, 8L);
        var configured = stream().toBuilder().streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY,
                "INSERT,UPDATE,DELETE", "batch_size", "3")).build();
        assertThat(stream().batchOffsetsPerPartition()).isEqualTo(1_000);
        var plan = CdcTaskPlanner.plan(configured, CdcTaskPlanner.SourceOffsets.observe(new Reader()), plan(), starts,
                2L, 1_000L, 2, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);
        assertThat(plan.endOffsets()).containsExactlyInAnyOrderEntriesOf(Map.of(first, 7L, second, 11L));
        assertThat(plan.sourceIdentity(configured).ranges()).containsExactly(
                new CdcSourceCommitIdentity.OffsetRange("orders", 0, 4, 6),
                new CdcSourceCommitIdentity.OffsetRange("orders", 0, 6, 7),
                new CdcSourceCommitIdentity.OffsetRange("orders", 1, 8, 10),
                new CdcSourceCommitIdentity.OffsetRange("orders", 1, 10, 11));
        plan.requireCommittedSource(plan.sourceIdentity(configured));

        var narrower = CdcTaskPlanner.plan(configured, CdcTaskPlanner.SourceOffsets.observe(new Reader()), plan(),
                starts, 2L, 1L, 2, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);
        assertThat(narrower.endOffsets()).containsExactlyInAnyOrderEntriesOf(Map.of(first, 5L, second, 9L));

        var invalid = stream().toBuilder().streamProperties(Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY,
                "INSERT,UPDATE,DELETE", "batch_size", "1001")).build();
        assertThatThrownBy(() -> CdcTaskPlanner.plan(invalid, CdcTaskPlanner.SourceOffsets.observe(new Reader()),
                plan(), starts, 100L, 100L, 2, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("batch_size");
    }

    @Test
    void oneCanonicalCheckpointCoversEveryTaskAndRetainsItsStreamLifetimeAcrossOwnershipChanges() {
        var first = new TopicPartitionOffset("orders", 0);
        var second = new TopicPartitionOffset("orders", 1);
        var starts = Map.of(first, 4L, second, 8L);
        var plan = CdcTaskPlanner.plan(stream(), CdcTaskPlanner.SourceOffsets.observe(new Reader()), plan(), starts,
                2L, 6L, 2, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);
        assertThat(plan.tasks()).hasSize(3);
        var source = plan.sourceIdentity(stream());
        assertThat(source.sourceEpoch()).isEqualTo("checkpoint-1");
        assertThat(source.ranges()).containsExactly(
                new CdcSourceCommitIdentity.OffsetRange("orders", 0, 4, 6),
                new CdcSourceCommitIdentity.OffsetRange("orders", 0, 6, 8),
                new CdcSourceCommitIdentity.OffsetRange("orders", 0, 8, 10),
                new CdcSourceCommitIdentity.OffsetRange("orders", 1, 8, 10),
                new CdcSourceCommitIdentity.OffsetRange("orders", 1, 10, 12));
        plan.requireCommittedSource(source);
        assertThat(plan.endOffsets()).containsExactlyInAnyOrderEntriesOf(Map.of(first, 10L, second, 12L));
        // Actual local observations may complete in any task order but must cover every original range.
        var observed = source.ranges().stream().map(range -> new RangeEvidence(
                range, 0, 0, 0, 0, Optional.empty(), Optional.empty())).toList();
        var reordered = new java.util.ArrayList<>(observed);
        java.util.Collections.reverse(reordered);
        var observedSource = plan.sourceWithEventTime(stream(), reordered, Optional.empty(), inventory());
        assertThat(observedSource.ranges()).isEqualTo(source.ranges());
        assertThat(observedSource.eventTimeEvidence().orElseThrow().ranges()).hasSize(observed.size());
        plan.requireCommittedSource(observedSource);
        assertThatThrownBy(() -> plan.sourceWithEventTime(stream(), observed.subList(1, observed.size()),
                Optional.empty(), inventory()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("range membership");
        var replacement = stream().withReacquisition("replacement");
        assertThat(replacement.checkpointId()).isEqualTo(source.sourceEpoch());
        assertThatThrownBy(() -> plan.sourceIdentity(replacement))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("different stream revision");
        var replanned = CdcTaskPlanner.plan(replacement, CdcTaskPlanner.SourceOffsets.observe(new Reader()), plan(),
                starts, 2L, 6L, 2, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);
        assertThat(replanned.sourceIdentity(replacement)).isEqualTo(source);
    }

    @Test
    void qualifiedPolicyRetainsOriginalCompleteInventoryOnlyAfterExactSourceReobservation() {
        var before = new CdcSourceInventory(stream().sourceProvider(), "local-source-fixture", List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 0, 10),
                new CdcSourceInventory.PartitionExtent("orders", 1, 0, 12)));
        Reader reader = new Reader() {
            @Override public Optional<CdcSourceInventory> exactInventory() {
                return Optional.of(before);
            }
        };
        var observed = CdcTaskPlanner.SourceOffsets.observe(reader);
        assertThat(reader.partitionReads).isZero();
        assertThat(reader.endOffsetReads).isZero();
        var plan = CdcTaskPlanner.plan(stream(), observed, plan(), Map.of(
                new TopicPartitionOffset("orders", 0), 0L, new TopicPartitionOffset("orders", 1), 0L),
                100L, 100L, 2, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);
        var evidence = plan.sourceIdentity(stream()).ranges().stream().map(range -> new RangeEvidence(
                range, 1, 0, 1, 0, Optional.of(Instant.EPOCH), Optional.of(Instant.EPOCH))).toList();
        var enrollment = new CdcWatermarkPolicy(java.util.UUID.randomUUID(), Duration.ofSeconds(5), before);
        var after = new CdcSourceInventory(before.provider(), before.incarnation(), List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 0, 15),
                new CdcSourceInventory.PartitionExtent("orders", 1, 0, 13)));
        var qualified = plan.sourceWithEventTime(stream(), evidence, Optional.of(enrollment), after);
        assertThat(qualified.watermarkPolicy()).contains(enrollment);
        plan.requireCommittedSource(qualified);
        var replaced = new CdcSourceInventory(before.provider(), "different-source", after.partitions());
        assertThatThrownBy(() -> plan.sourceWithEventTime(stream(), evidence, Optional.of(enrollment),
                replaced)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("admitted physical source");
        var expanded = new CdcSourceInventory(before.provider(), before.incarnation(), List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 0, 15),
                new CdcSourceInventory.PartitionExtent("orders", 1, 0, 13),
                new CdcSourceInventory.PartitionExtent("orders", 2, 0, 0)));
        var expandedEvidence = plan.sourceWithEventTime(stream(), evidence, Optional.of(enrollment),
                expanded);
        assertThat(expandedEvidence.eventTimeEvidence()).isPresent();
        assertThat(expandedEvidence.watermarkPolicy()).isEmpty();
        var expired = new CdcSourceInventory(before.provider(), before.incarnation(), List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 1, 15),
                new CdcSourceInventory.PartitionExtent("orders", 1, 0, 13)));
        assertThatThrownBy(() -> plan.sourceWithEventTime(stream(), evidence, Optional.of(enrollment),
                expired)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("admitted physical source");
    }

    @Test
    void idlePlanDoesNotInventACommitOrCheckpoint() {
        var reader = new Reader();
        var observed = CdcTaskPlanner.SourceOffsets.observe(reader);
        var idle = CdcTaskPlanner.plan(stream(), observed, plan(), observed.endOffsets(),
                2L, 6L, 2, attempt(), security(), grant(), 4_102_444_800_000L,
                "00000000-0000-0000-0000-000000000001", 42L);
        assertThat(idle.tasks()).isEmpty();
        assertThat(idle.endOffsets()).isEmpty();
        assertThatThrownBy(() -> idle.sourceIdentity(stream()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("no durable checkpoint");
    }

    @Test
    void planningAndIdleUseOnlyTheCompleteFrozenInitialVector() {
        var observed = CdcTaskPlanner.SourceOffsets.observe(new Reader());
        var first = new TopicPartitionOffset("orders", 0);
        var second = new TopicPartitionOffset("orders", 1);
        var partial = Map.of(first, 4L);
        assertThat(observed.uninitialized(partial)).containsExactly(second);
        assertThatThrownBy(() -> observed.isIdle(partial))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("uninitialized");
        assertThatThrownBy(() -> CdcTaskPlanner.plan(stream(), observed, plan(), partial,
                100L, 100L, 2, attempt(), security(), grant(), 4_102_444_800_000L, "uuid", 42L))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("uninitialized");
        assertThatThrownBy(() -> observed.isIdle(Map.of(first, 4L, second, 0L,
                new TopicPartitionOffset("orders", 2), 0L)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("lost a durable checkpoint partition");
        var starts = Map.of(first, 10L, second, 7L);
        assertThat(observed.isIdle(starts)).isFalse();
        var plan = CdcTaskPlanner.plan(stream(), observed, plan(), starts, 100L, 100L, 2,
                attempt(), security(), grant(), 4_102_444_800_000L, "uuid", 42L);
        assertThat(plan.sourceIdentity(stream()).ranges()).containsExactly(
                new CdcSourceCommitIdentity.OffsetRange("orders", 1, 7, 12));
        assertThat(observed.isIdle(observed.endOffsets())).isTrue();
    }

    @Test
    void rejectsAnIncompleteSourceObservation() {
        var incomplete = new CdcSourceInventory(stream().sourceProvider(), inventory().incarnation(),
                List.of(new CdcSourceInventory.PartitionExtent("orders", 0, 0, 10)));
        var observed = new CdcTaskPlanner.SourceOffsets(incomplete);
        assertThatThrownBy(() -> observed.isIdle(Map.of(
                new TopicPartitionOffset("orders", 0), 10L,
                new TopicPartitionOffset("orders", 1), 12L)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("lost a durable checkpoint partition");
    }

    @Test
    void rejectsALogEndBehindTheDurableOffset() {
        var observed = CdcTaskPlanner.SourceOffsets.observe(new Reader());
        var behind = Map.of(new TopicPartitionOffset("orders", 0), 11L,
                new TopicPartitionOffset("orders", 1), 0L);
        assertThatThrownBy(() -> CdcTaskPlanner.plan(
                stream(), observed, plan(), behind, 100L, 100L, 2, attempt(), security(), grant(),
                4_102_444_800_000L, "00000000-0000-0000-0000-000000000001", 42L))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Invalid CDC source interval");
    }

    private static CdcSourceInventory inventory() {
        return new CdcSourceInventory(stream().sourceProvider(), "local-source-fixture", List.of(
                new CdcSourceInventory.PartitionExtent("orders", 0, 0, 10),
                new CdcSourceInventory.PartitionExtent("orders", 1, 0, 12)));
    }

    @Test
    void unknownPhysicalSourceCannotPlanByNumericOffsets() {
        Reader reader = new Reader() {
            @Override public Optional<CdcSourceInventory> exactInventory() {
                return Optional.empty();
            }
        };
        assertThatThrownBy(() -> CdcTaskPlanner.SourceOffsets.observe(reader))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("physical source");
        assertThat(reader.partitionReads).isZero();
        assertThat(reader.endOffsetReads).isZero();
    }

    private static class Reader implements CdcSourceReader {
        private int partitionReads;
        private int endOffsetReads;
        private int inventoryReads;

        @Override public Optional<CdcSourceInventory> exactInventory() {
            inventoryReads++;
            return Optional.of(inventory());
        }

        @Override public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
            throw new AssertionError("Planner must not poll");
        }
        @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("Planner must not commit offsets");
        }
        @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("Planner must not seek");
        }
        @Override public List<TopicPartitionOffset> partitions() {
            partitionReads++;
            return List.of(new TopicPartitionOffset("orders", 0),
                    new TopicPartitionOffset("orders", 1));
        }
        @Override public Map<TopicPartitionOffset, Long> endOffsets(
                Collection<TopicPartitionOffset> partitions) {
            endOffsetReads++;
            return Map.of(new TopicPartitionOffset("orders", 0), 10L,
                    new TopicPartitionOffset("orders", 1), 12L);
        }
        @Override public OptionalLong currentLag() {
            return OptionalLong.empty();
        }
        @Override public void close() {
        }
    }

    private static TaskAttemptId attempt() {
        return TaskAttemptId.newBuilder().setQueryOrJobId("query").setTaskId("task")
                .setPlanEpoch(1).setFencingToken(7).setControlEpoch(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId("coordinator").setOwnerIncarnation("process")
                        .setFencingToken(7))
                .build();
    }

    private static SecurityContext security() {
        return SecurityContext.newBuilder().setTenantId("tenant-a")
                .setPrincipal("creator").build();
    }

    private static StageResourceGrant grant() {
        return StageResourceGrant.newBuilder().setGrantId("grant")
                .setCpuSlots(1).setNativeMemoryBytes(1_048_576).build();
    }

    private static StreamState stream() {
        return new StreamState("stream", "tenant-a", "checkpoint-1",
                StreamLifecycleState.RUNNING, "catalog.schema.target", "kafka",
                Map.of("topic", "orders"), "debezium-json",
                Map.of(CdcWriteAuthority.PRIVILEGES_PROPERTY, "INSERT,UPDATE,DELETE"),
                "creator", "coordinator-a", 2L, 1, null,
                0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
    }

    private static CdcWriteAuthority.CdcWritePlan plan() {
        var receipt = new WriteAuthorizationReceipt(new byte[]{1},
                new WriteDeclarationSnapshot(new QualifiedTableName("catalog", "schema", "target"),
                        "0".repeat(64), "0".repeat(64), false));
        return new CdcWriteAuthority.CdcWritePlan(new Handle(),
                WriteOutputBinding.newBuilder()
                        .setConnector(ConnectorWriteBinding.newBuilder()
                                .setOutputHandle(org.pangrova.protocol.v2.SerializedConnectorOutputHandle
                                        .newBuilder().setTypeUrl("fixture").setCodecVersion(1)
                                        .setPayload(com.google.protobuf.ByteString.copyFrom(new byte[]{2}))
                                        .setPayloadChecksum(org.pangrova.protocol.checksum.ProtocolChecksums
                                                .sha256(new byte[]{2}))
                                        .addWriteColumnNames("id")))
                        .build(),
                receipt, new org.pangrova.coordinator.query.task.write.WriteAllocationIntent(
                        "MERGE", Map.of()));
    }

    private static final class Handle implements ConnectorOutputTableHandle { }
}
