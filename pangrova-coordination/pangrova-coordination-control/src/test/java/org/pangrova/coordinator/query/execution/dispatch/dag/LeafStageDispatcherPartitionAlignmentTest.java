package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.pangrova.coordinator.query.execution.dispatch.shuffle.ExchangeSourceBuilder;
import org.pangrova.coordinator.query.execution.split.QuerySplit;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.StageSplitPartitions;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.coordinator.scheduler.placement.DefaultWorkerSelector;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
import org.pangrova.scheduler.api.resource.SpillBudget;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShufflePublication;
import org.pangrova.shuffle.api.ShuffleServerEndpoint;
import org.pangrova.shuffle.api.ShuffleServiceAddress;
import org.pangrova.shuffle.api.coordinator.RecoveredShuffleRoutes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.stage.StageEdge;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.planner.analysis.PlanFragment;
import org.pangrova.planner.enums.ShuffleType;
import org.pangrova.protocol.v2.BatchSerde;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rex.RexBuilder;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * Verifies exchange partition identity and alignment between scan allocations and cache-affinity paths.
 */
class LeafStageDispatcherPartitionAlignmentTest {

    @Test
    void recoveredShuffleRequiresExplicitEmptyPartitionProof() {
        var stageEdge = new StageEdge(1, 2, ShuffleType.HASH, List.of(0), "exchange-original",
                2, BatchSerde.BATCH_SERDE_ARROW_BATCH, true);
        var published = new ShufflePublication("original-query", 1, 2, "original-allocation");
        var populated = new ShuffleCommitReceipt.Partition(0, 20, 1, "a".repeat(64));
        var empty = new ShuffleCommitReceipt.Partition(-1, 0, 0, "b".repeat(64));
        var complete = new ShuffleCommitReceipt(published, 1, "c".repeat(64), Map.of(0, populated, 1, empty));
        var accessOwner = ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                .setOwnerIncarnation("replacement").setFencingToken(3).build();
        var routes = new RecoveredShuffleRoutes(new ShuffleServiceAddress("control", 8081, "control-tls"),
                List.of(new ShuffleServerEndpoint("data", 8082, 0, 2, "data-tls")));
        var bound = ExchangeSourceBuilder.recoveredOriginalPartition(complete, stageEdge, accessOwner, routes, 1);
        var external = bound.getExternal();
        assertThat(external.hasReadCapability()).isFalse();
        assertThat(external.getSourcePartitionStart()).isOne();
        assertThat(external.getPublicationsCount()).isOne();
        var proof = external.getPublications(0);
        assertThat(proof.hasLastSequence()).isTrue();
        assertThat(proof.getLastSequence()).isEqualTo(-1);
        assertThat(proof.hasTotalBytes() && proof.hasTotalRows()).isTrue();
        assertThat(proof.getTotalBytes()).isZero();
        assertThat(proof.getTotalRows()).isZero();
        assertThat(java.util.HexFormat.of().formatHex(proof.getManifestSha256().toByteArray()))
                .isEqualTo(empty.manifestSha256());

        var missing = new ShuffleCommitReceipt(published, 1, "c".repeat(64), Map.of(0, populated));
        assertThatThrownBy(() -> ExchangeSourceBuilder.recoveredOriginalPartition(
                missing, stageEdge, accessOwner, routes, 1)).hasMessageContaining("original finalized edge");
    }

    @Test
    void frozenStageWriteOnlySelectsItsExactQualifiedActiveNativeProcess() {
        var candidate = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active(
                "stage", "worker.test", 8080, 9090);
        var identity = candidate.workerExecutionIdentity();
        String inventory = org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                candidate.capabilityInventory().toByteArray());
        var target = new org.pangrova.query.api.session.StageImportWritePermit.FrozenNativeWriter(
                candidate.workerId(), identity.admissionDomainId(), identity.incarnationId(), inventory);
        assertThat(LeafStageDispatcher.matchesFrozenStageWriter(target, candidate)).isTrue();
        var replacementIdentity = new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity(
                identity.admissionDomainId(), java.util.UUID.randomUUID().toString());
        var restarted = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active(
                candidate.workerId(), candidate.host(), 8080, 9090, replacementIdentity);
        assertThat(LeafStageDispatcher.matchesFrozenStageWriter(target, restarted)).isFalse();
        var saturated = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.withState(
                candidate.workerId(), candidate.host(), 8080, 9090,
                org.pangrova.scheduler.api.enums.HealthState.SUSPECT);
        assertThat(LeafStageDispatcher.matchesFrozenStageWriter(target, saturated)).isFalse();
        var differentInventory = new org.pangrova.query.api.session.StageImportWritePermit.FrozenNativeWriter(
                candidate.workerId(), identity.admissionDomainId(), identity.incarnationId(), "0".repeat(64));
        assertThat(LeafStageDispatcher.matchesFrozenStageWriter(differentInventory, candidate)).isFalse();
    }

    @Test
    void retainedPaimonHistoryRequiresItsOwnExactPlacementRole() {
        var ports = new NativeReadReceiptPorts();
        var catalog = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder().setCatalogName("lake").build();
        var accepted = new org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource(
                catalog, "tenant", "s3://bucket/warehouse/table", "lake.db.table$snapshots", false);
        var other = new org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource(
                catalog, "other", "s3://bucket/warehouse/table", "lake.db.table$snapshots", false);
        var worker = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active("history", "worker.test", 8080, 9090);
        var unrelated = org.pangrova.coordinator.worker.TestWorkerInfoBuilder.active("ordinary", "other.test", 8080, 9090);
        ports.bindPrivatePaimonOssLogicalRead((source, candidate) -> true);
        assertThat(ports.supportsPaimonSnapshotHistory(accepted, worker)).isFalse();
        ports.bindPrivatePaimonSnapshotHistory((scope, candidate) -> scope.equals(accepted) && candidate == worker);
        assertThat(ports.supportsPaimonSnapshotHistory(accepted, worker)).isTrue();
        assertThat(ports.supportsPaimonSnapshotHistory(other, worker)).isFalse();
        assertThat(ports.supportsPaimonSnapshotHistory(accepted, unrelated)).isFalse();
        assertThatThrownBy(() -> ports.bindPrivatePaimonSnapshotHistory((scope, candidate) -> true))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("already installed");
    }

    @Test
    void everyMaterializedDistributionStartsTheNativeProducer() {
        for (ShuffleType distribution : List.of(
                ShuffleType.HASH, ShuffleType.BROADCAST,
                ShuffleType.ROUND_ROBIN, ShuffleType.SINGLETON)) {
            int partitions = distribution == ShuffleType.SINGLETON ? 1 : 2;
            StageNode producer = stageNode(1, 1);
            StageNode consumer = stageNode(0, partitions);
            StageEdge edge = new StageEdge(1, 0, distribution,
                    distribution == ShuffleType.HASH ? List.of(0) : List.of(),
                    "exchange-1-to-0", partitions,
                    BatchSerde.BATCH_SERDE_ARROW_BATCH, true);
            StageDAG dag = StageDAG.fromNodes(
                    List.of(consumer, producer), Map.of(0, List.of(1)), List.of(edge));

            var config = LeafStageDispatcher.buildShuffleConfig(producer, dag);
            assertThat(config).as("%s producer must advertise Flight endpoint", distribution)
                    .isNotNull();
            assertThat(config.numPartitions()).isEqualTo(partitions);
            assertThat(config.serdeFormat()).isEqualTo(edge.batchSerde().name().substring("BATCH_SERDE_".length()));
            assertThat(config.compressionCodec()).isEqualTo("lz4");
            assertThat(config.partitionKeyIndices())
                    .containsExactlyElementsOf(edge.distributionKeys());
        }
    }

    @Test
    void externalShuffleRejectsBroadcastWithoutARegisteredExternalOutput() {
        StageNode producer = stageNode(1, 1);
        StageNode consumer = stageNode(0, 2);
        StageEdge edge = new StageEdge(1, 0, ShuffleType.BROADCAST,
                List.of(), "exchange-1-to-0", 2,
                BatchSerde.BATCH_SERDE_ARROW_BATCH, true);
        StageDAG dag = StageDAG.fromNodes(
                List.of(consumer, producer), Map.of(0, List.of(1)), List.of(edge));

        assertThatThrownBy(() -> LeafStageDispatcher.buildShuffleConfig(
                producer, dag, true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("External shuffle does not support");
    }

    @Test
    void externalShuffleMaterializesSingletonAndRoundRobinWithoutDirectFallback() {
        for (var distribution : List.of(ShuffleType.SINGLETON, ShuffleType.ROUND_ROBIN)) {
            int partitions = distribution == ShuffleType.SINGLETON ? 1 : 4;
            var producer = stageNode(1, 4);
            var consumer = stageNode(0, partitions);
            var edge = new StageEdge(1, 0, distribution, List.of(), "remote", partitions,
                    BatchSerde.BATCH_SERDE_ARROW_BATCH, true);
            var graph = StageDAG.fromNodes(List.of(consumer, producer), Map.of(0, List.of(1)), List.of(edge));
            var config = LeafStageDispatcher.buildShuffleConfig(producer, graph, true);
            assertThat(config.persistenceMode()).isEqualTo("MEMORY_AND_REMOTE");
            assertThat(config.serdeFormat()).isEqualTo("ARROW_BATCH");
            assertThat(config.numPartitions()).isEqualTo(partitions);
        }
    }

    @Test
    void remotePlacementCombinesThePrivateListenerWithTheOriginalReadRoleBeforeIssue() {
        var deployment = new WorkerShuffleDeployment("REMOTE", "pangrova");
        var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry(), deployment);
        var ordinary = remoteWorker("ordinary", 0, deployment);
        var secured = remoteWorker("secured", 8443, deployment);
        workers.registerWorker(ordinary);
        workers.registerWorker(secured);
        var selector = new DefaultWorkerSelector(workers,
                new TaskScheduler(new LoadBalancedStrategy(), ignored -> Optional.of("default")),
                null, new SpillBudget(0L)).bindStagePlacement(null);
        var output = LeafStageDispatcher.requireReadTransport(Optional.empty(), true, false).orElseThrow();
        var input = LeafStageDispatcher.requireReadTransport(Optional.empty(), false, true).orElseThrow();
        assertThat(selector.selectMatchingCohortWorker(null, List.of(), List.of(), 0, Map.of(), Map.of(), output)
                .workerId()).isEqualTo(secured.workerId());
        assertThat(selector.selectMatchingScanWorker(null, List.of(), List.of(), 1, Map.of(), input)
                .workerId()).isEqualTo(secured.workerId());
        java.util.function.Predicate<WorkerInfo> role = worker -> worker.workerId().equals(ordinary.workerId());
        var both = LeafStageDispatcher.requireReadTransport(Optional.of(role), true, true).orElseThrow();
        assertThatThrownBy(() -> selector.selectMatchingCohortWorker(
                null, List.of(), List.of(), 1, Map.of(), Map.of(), both))
                .isInstanceOf(NoAvailableWorkerException.class);
        assertThat(LeafStageDispatcher.requireReadTransport(Optional.of(role), false, false)).contains(role);
        assertThat(LeafStageDispatcher.requireReadTransport(Optional.empty(), false, false)).isEmpty();
    }

    private static WorkerInfo remoteWorker(String id, int privatePort, WorkerShuffleDeployment deployment) {
        var worker = TestWorkerInfoBuilder.active(id, id + ".test", 8080, 9090);
        return new WorkerInfo(id, worker.host(), worker.httpPort(), worker.transportPort(), 9091,
                worker.healthState(), worker.memoryPressure(), worker.cpuUtilization(), worker.inFlightTaskCount(),
                worker.availableMemoryBytes(), worker.lastHeartbeat(), worker.performanceScore(), "default",
                worker.protocolVersion(), null, List.of(), null, worker.capabilityInventory(), privatePort,
                worker.workerExecutionIdentity(), deployment);
    }

    @Test
    void exchangeConsumerAndRegisteredProducerCountsCannotBeCapacityTruncated() {
        var producer = stageNode(1, 8);
        var consumer = stageNode(0, 8);
        var edge = new StageEdge(1, 0, ShuffleType.HASH, List.of(0), "complete", 8,
                BatchSerde.BATCH_SERDE_ARROW_BATCH, true);
        var graph = StageDAG.fromNodes(List.of(consumer, producer), Map.of(0, List.of(1)), List.of(edge));
        assertThat(LeafStageDispatcher.taskCountForGraph(consumer, graph, false, 8, 4)).isEqualTo(8);
        assertThat(LeafStageDispatcher.taskCountForGraph(producer, graph, true, 2, 4)).isEqualTo(8);
        assertThat(LeafStageDispatcher.taskCountForGraph(producer, graph, false, 2, 4)).isEqualTo(2);
    }

    private static StageNode stageNode(int stageId, int parallelism) {
        var cluster = RelOptCluster.create(
                new VolcanoPlanner(), new RexBuilder(new JavaTypeFactoryImpl()));
        return new StageNode(stageId,
                new PlanFragment(LogicalValues.createOneRow(cluster), -1, -1),
                parallelism, "COMPUTE", List.of());
    }

    @Test
    void uniformSplitsTwoPartitions() {
        List<QuerySplit> splits = List.of(
                new QuerySplit(split("aaaa"), List.of("s3://bucket/file0.parquet")),
                new QuerySplit(split("bbbb"), List.of("s3://bucket/file1.parquet")),
                new QuerySplit(split("cccc"), List.of("s3://bucket/file2.parquet")),
                new QuerySplit(split("dddd"), List.of("s3://bucket/file3.parquet")));

        List<List<String>> paths = pathsFor(splits, 2);

        assertThat(paths).hasSize(2);
        // Equal-size splits retain input order under LPT assignment.
        assertThat(paths.get(0)).containsExactly(
                "s3://bucket/file0.parquet", "s3://bucket/file2.parquet");
        assertThat(paths.get(1)).containsExactly(
                "s3://bucket/file1.parquet", "s3://bucket/file3.parquet");
    }

    @Test
    void singlePartitionGetsAllPaths() {
        List<QuerySplit> splits = List.of(
                new QuerySplit(split("aaa"), List.of("s3://f1")),
                new QuerySplit(split("bb"), List.of("s3://f2")),
                new QuerySplit(split("c"), List.of("s3://f3")));

        List<List<String>> paths = pathsFor(splits, 1);

        assertThat(paths).hasSize(1);
        assertThat(paths.get(0)).containsExactly("s3://f1", "s3://f2", "s3://f3");
    }

    @Test
    void emptyInputProducesEmptyPartitions() {
        List<List<String>> paths = pathsFor(List.of(), 3);

        assertThat(paths).hasSize(3);
        for (int p = 0; p < 3; p++) {
            assertThat(paths.get(p)).isEmpty();
        }
    }

    @Test
    void multiFileSplitsAllPathsDistributed() {
        List<QuerySplit> splits = List.of(
                new QuerySplit(split("serialized-small-scan"),
                        List.of("s3://bucket/level-0/f1.parquet", "s3://bucket/level-1/f2.parquet"), 512),
                new QuerySplit(split("big"),
                        List.of("s3://bucket/data/f3.parquet"), 4096));

        List<List<String>> paths = pathsFor(splits, 2);

        assertThat(paths).hasSize(2);
        // Physical scan size determines placement.
        assertThat(paths.get(0)).containsExactly(
                "s3://bucket/data/f3.parquet");
        assertThat(paths.get(1)).containsExactly(
                "s3://bucket/level-0/f1.parquet", "s3://bucket/level-1/f2.parquet");
    }

    @Test
    void equalLengthDescriptorsWithUnequalScanRangesBalanceTheActualBytes() {
        long large = 512L * 1024 * 1024;
        long small = 512L * 1024;
        List<QuerySplit> splits = List.of(
                new QuerySplit(split("scan-a"), List.of("s3://a"), large),
                new QuerySplit(split("scan-b"), List.of("s3://b"), small),
                new QuerySplit(split("scan-c"), List.of("s3://c"), large),
                new QuerySplit(split("scan-d"), List.of("s3://d"), small));

        assertThat(pathsFor(splits, 2)).containsExactly(
                List.of("s3://a", "s3://b"), List.of("s3://c", "s3://d"));
    }

    @Test
    void equalBytesWithUnevenFileCountsBalancePhysicalOpens() {
        var splits = new java.util.ArrayList<QuerySplit>();
        for (int index = 0; index < 32; index++) {
            splits.add(paimonMergeSplit("group-" + index, 32));
            splits.add(paimonMergeSplit("file-" + index, 1));
        }

        var partitions = StageSplitPartitions.partitionSplits(splits, 2, QuerySplit::estimatedPlacementWeight);
        assertThat(partitions).allSatisfy(partition -> {
            var files = partition.stream().flatMap(split -> split.data().getFileDetail().getPaimon()
                    .getLsmLevelsList().stream()).flatMap(level -> level.getFilesList().stream()).toList();
            assertThat(files).hasSize(528);
            assertThat(files.stream().mapToLong(PhysicalFileReference::getFileSize).sum()).isEqualTo(512L << 20);
        });
    }

    private static QuerySplit paimonMergeSplit(String id, int fileCount) {
        long scanBytes = 16 * 1024 * 1024L;
        var paths = java.util.stream.IntStream.range(0, fileCount)
                .mapToObj(index -> "s3://bucket/" + id + "/" + index + ".parquet")
                .toList();
        var level = LsmLevelDetail.newBuilder();
        for (String path : paths) {
            level.addFiles(PhysicalFileReference.newBuilder().setOpaqueLocation(path)
                    .setFileSize(scanBytes / fileCount)
                    .setScan(PhysicalFileScanDetail.newBuilder()
                            .setPhysicalRows(3200 / fileCount).setRowEnd(3200 / fileCount)));
        }
        var detail = FileSplitDetail.newBuilder().setPaimon(PaimonSplitDetail.newBuilder()
                .setNeedsMerge(true).addLsmLevels(level));
        var data = DataSplit.newBuilder().setSplitId(id).setOpaqueLocation(paths.get(0))
                .setLength(scanBytes / fileCount).setFileDetail(detail).build();
        return QuerySplit.fromScanMetadata(data, List.of(paths.get(0)), scanBytes, 0L);
    }

    @Test
    void largeCohortsAssignEverySplitInDeterministicPartitionOrder() {
        var splits = java.util.stream.IntStream.range(0, 256)
                .mapToObj(index -> new QuerySplit(split("split-" + index), List.of("s3://" + index), 1))
                .toList();

        var paths = pathsFor(splits, 128);

        assertThat(paths).hasSize(128);
        for (int partition = 0; partition < paths.size(); partition++) {
            assertThat(paths.get(partition)).containsExactly(
                    "s3://" + partition, "s3://" + (partition + 128));
        }
    }

    @Test
    void splitsWithEmptyFilePaths() {
        List<QuerySplit> splits = List.of(
                new QuerySplit(split("aaaa"), List.of("s3://f1")),
                new QuerySplit(split("bbb"), List.of()),
                new QuerySplit(split("cc"), List.of("s3://f3")));

        List<List<String>> paths = pathsFor(splits, 2);

        // Verify no phantom paths appear
        int totalPaths = paths.stream().mapToInt(List::size).sum();
        assertThat(totalPaths).isEqualTo(2); // only f1 and f3
    }

    @Test
    void morePartitionsThanSplitsExtraPartitionsEmpty() {
        List<QuerySplit> splits = List.of(
                new QuerySplit(split("aaa"), List.of("s3://f1")));

        List<List<String>> paths = pathsFor(splits, 4);

        assertThat(paths).hasSize(4);
        assertThat(paths.get(0)).containsExactly("s3://f1");
        assertThat(paths.get(1)).isEmpty();
        assertThat(paths.get(2)).isEmpty();
        assertThat(paths.get(3)).isEmpty();
    }

    private static List<List<String>> pathsFor(
            List<QuerySplit> splits, int partitions) {
        var assigned = StageSplitPartitions
                .partitionSplits(splits, partitions, QuerySplit::estimatedPlacementWeight).stream()
                .map(partition -> partition.stream().flatMap(split -> split.filePaths().stream()).toList())
                .toList();
        return assigned;
    }
    private static DataSplit split(String id) {
        return DataSplit.newBuilder().setSplitId(id).build();
    }

}
