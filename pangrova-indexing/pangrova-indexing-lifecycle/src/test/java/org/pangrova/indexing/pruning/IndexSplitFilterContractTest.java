package org.pangrova.indexing.pruning;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;
import org.pangrova.persistence.indexing.api.metadata.IndexFileSelection;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.connector.api.index.predicate.CompositeEqual;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.index.predicate.OrPredicate;
import org.pangrova.connector.api.index.predicate.InList;
import org.pangrova.connector.api.index.predicate.IsNull;
import org.pangrova.connector.api.index.predicate.RangeQuery;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.iceberg.handle.IcebergSplit;
import org.pangrova.indexing.api.evaluation.IndexEvaluatedSplit;
import org.pangrova.indexing.evaluation.IndexEvalMetrics;
import org.pangrova.observability.api.metrics.DoubleHistogram;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.pruning.IndexHint;

import java.math.BigDecimal;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexSplitFilterContractTest {
    @Test
    void singleColumnBTreeSupportsOnlyExactNativeScalarContracts() {
        for (Comparable<?> value : List.of("text", 1, 1L, 1.0D, 1.0F)) {
            assertThat(IndexSplitFilter.hasNativeBTreeContract(hint(List.of("value"),
                    new EqualTo("value", value)))).isTrue();
            assertThat(IndexSplitFilter.hasNativeBTreeContract(hint(List.of("value"),
                    new RangeQuery("value", value, value, true, true)))).isTrue();
            assertThat(IndexSplitFilter.hasNativeBTreeContract(hint(List.of("value"),
                    new InList("value", List.of(value))))).isTrue();
        }
    }

    @Test
    void bTreeRejectsCompositeUnsupportedAndNonPruningPredicates() {
        assertThat(IndexSplitFilter.hasNativeBTreeContract(hint(List.of("first", "second"),
                new EqualTo("first", 1)))).isFalse();
        for (Comparable<?> value : List.of((short) 1, new BigDecimal("1.0"), UUID.randomUUID(), true)) {
            assertThat(IndexSplitFilter.hasNativeBTreeContract(hint(List.of("value"),
                    new EqualTo("value", value)))).isFalse();
        }
        assertThat(IndexSplitFilter.hasNativeBTreeContract(hint(List.of("value"),
                new IsNull("value")))).isFalse();
    }

    @Test
    void qualifiedCompositeOnlyMatchesTheCompleteOrderedTypedKey() {
        var columns = List.of("first", "second", "third");
        var tuple = new CompositeEqual(columns, List.of("text", 3, 7L));
        var descriptor = hint(columns, tuple).descriptor();
        var analyzer = new IndexPredicateAnalyzer();
        var first = new EqualTo("first", "text");
        var second = new EqualTo("second", 3);
        var third = new EqualTo("third", 7L);
        assertThat(analyzer.analyzeQualifiedComposite(List.of(third, first, second, first), List.of(descriptor)))
                .containsExactly(hint(columns, tuple));
        assertThat(IndexSplitFilter.hasNativeBTreeContract(hint(columns, tuple))).isTrue();
        assertThat(IndexSplitFilter.hasNativeBTreeContract(hint(List.of("second", "first", "third"), tuple)))
                .isFalse();
        assertThat(analyzer.analyzeQualifiedComposite(List.of(first, second), List.of(descriptor))).isEmpty();
        assertThat(analyzer.analyzeQualifiedComposite(List.of(first, second, third, new EqualTo("third", 8L)),
                List.of(descriptor))).isEmpty();
        assertThat(analyzer.analyzeQualifiedComposite(List.of(first, second, new EqualTo("third", 7.0)),
                List.of(descriptor))).isEmpty();
        assertThat(analyzer.analyzeQualifiedComposite(List.of(first, second,
                new OrPredicate("third", List.of(third, new EqualTo("third", 8L)))), List.of(descriptor))).isEmpty();
        assertThat(analyzer.analyze(List.of(first, second, third), List.of(descriptor)))
                .noneMatch(IndexSplitFilter::hasNativeBTreeContract);
    }

    @Test
    void hintOnlyPlanAvoidsParallelQueueAndKeepsPartialAvailability() {
        var fixture = hintOnlyFixture(false);
        var tasks = new AtomicInteger();
        var metrics = metrics(tasks);
        try (var filter = new IndexSplitFilter(fixture.metadata(), new IndexEvalConfig(metrics, 5000, 8))) {
            var result = filter.filterSplits(fixture.splits(), List.of(fixture.hint()),
                    "lake", null, "1", "selected-source", Map.of(), 0);
            assertThat(result).hasSize(128);
            assertThat(tasks).hasValue(0);
            for (int n = 0; n < result.size(); n++) {
                var evaluated = (IndexEvaluatedSplit) result.get(n);
                assertThat(evaluated.unwrap()).isSameAs(fixture.splits().get(n));
                var path = evaluated.unwrap().indexPruningFilePaths().get(0);
                assertThat(evaluated.evalResult().hintsForFile(path)).hasSize(n < 80 ? 1 : 0);
            }
        }
    }

    @Test
    void remoteHintsRequireTheSelectedPublicationVersionAndCatalog() {
        assertRemoteHint(StorageType.S3, "s3://bucket/wh/index.idx");
        assertRemoteHint(StorageType.OSS, "oss://bucket/wh/index.idx");
    }

    private static void assertRemoteHint(StorageType provider, String artifact) {
        var hint = hint(List.of("value"), new EqualTo("value", 7L));
        var source = exactIceberg(provider);
        String path = source.indexPruningFilePaths().get(0);
        var revision = new ExactObjectRevision(provider, "b".repeat(64), "wh/index.idx", "v1", 256);
        var mapped = new IndexFileMapping(hint.indexId(), path, artifact, 1, 256, "a".repeat(64), 0, "1", 0,
                Instant.EPOCH, 0, Optional.of(revision), "original", 2);
        var evaluated = (IndexEvaluatedSplit) remoteSelection(source, hint, mapped);
        var issued = evaluated.evalResult().hintsForFile(path).get(0);
        assertThat(issued.originalRevision()).contains(revision);
        assertThat(issued.catalogIncarnation()).isEqualTo("original");
        assertThat(issued.catalogRevision()).isEqualTo(2);
        var changed = new IndexFileMapping(hint.indexId(), path, artifact, 1, 256, mapped.checksum(), 0, "1", 0,
                Instant.EPOCH, 0, Optional.of(revision), "replacement", 2);
        assertThat(remoteSelection(source, hint, changed)).isSameAs(source);
        var unknown = new IndexFileMapping(hint.indexId(), path, artifact, 1, 256, mapped.checksum(), 0, "1", 0,
                Instant.EPOCH, 0);
        assertThat(remoteSelection(source, hint, unknown)).isSameAs(source);
        assertThat(source.indexPruningFilePaths()).containsExactly(path);
    }

    private static ConnectorSplit remoteSelection(ConnectorSplit source, IndexHint hint, IndexFileMapping mapping) {
        var scope = new ObjectScope("tenant", "lake", "raw", "original", 2);
        var selected = new IndexFileSelection(0, "1", "source", IndexType.BTREE, Optional.of(scope));
        var metadata = (IndexMetadataStore) Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class}, (proxy, method, arguments) -> {
                    assertThat(method.getName()).isEqualTo("batchGetIndexArtifacts");
                    assertThat(arguments[0]).isEqualTo(Map.of(hint.indexId(), selected));
                    return Map.of(hint.indexId(), Map.of(mapping.dataFilePath(), mapping));
                });
        try (var filter = new IndexSplitFilter(metadata, new IndexEvalConfig(null, 5000, 8))) {
            return filter.filterSplits(List.of(source), List.of(hint), "lake", null, "1", "source", Map.of(), 0)
                    .get(0);
        }
    }

    private static CanonicalConnectorSplit exactIceberg(StorageType provider) {
        String root = provider.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/wh/data";
        String path = root + "/file.parquet";
        var file = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "lake.raw.items", "1", path, path, 0, 64, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                        .setIceberg(IcebergSplitDetail.newBuilder()
                                .setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                .setSnapshotId(1).setDataFileSizeBytes(64)).build()));
        var raw = file.toBuilder().setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("original").setCatalogRevision(2).setConnectorProvider("iceberg")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]))).build();
        var revision = new ExactObjectRevision(provider, "c".repeat(64), "wh/data/file.parquet", "original", 64);
        var original = ExactSourceReadContract.attachIceberg(raw, revision, root);
        return new CanonicalConnectorSplit() {
            @Override public org.pangrova.protocol.v2.DataSplit toDataSplit() {
                return original;
            }

            @Override public List<String> indexPruningFilePaths() {
                return ExactSourceReadContract.indexPruningFilePaths(original);
            }
        };
    }

    @Test
    void explicitZeroWaitDoesNotScheduleEvaluation() {
        var fixture = hintOnlyFixture(false);
        var tasks = new AtomicInteger();
        try (var filter = new IndexSplitFilter(fixture.metadata(), new IndexEvalConfig(metrics(tasks), 0, 8))) {
            var result = filter.filterSplits(fixture.splits(), List.of(fixture.hint()),
                    "lake", null, "1", "selected-source", Map.of(), 0);
            assertThat(tasks).hasValue(0);
            assertThat(result).hasSize(128);
            for (int n = 0; n < result.size(); n++) {
                var split = result.get(n);
                assertThat(split instanceof IndexEvaluatedSplit evaluated ? evaluated.unwrap() : split)
                        .isSameAs(fixture.splits().get(n));
            }
        }
    }

    @Test
    void boundedEvaluationPreservesOrderAndExhaustsMultipleWindows() {
        var fixture = hintOnlyFixture(false);
        var tasks = new AtomicInteger();
        var active = new AtomicInteger();
        var peak = new AtomicInteger();
        try (var filter = new IndexSplitFilter(fixture.metadata(), new IndexEvalConfig(metrics(tasks), 5000, 4))) {
            var result = filter.evaluateBounded(fixture.splits(), split -> {
                int current = active.incrementAndGet();
                peak.accumulateAndGet(current, Math::max);
                try {
                    return fixture.splits().indexOf(split) % 2 == 0 ? split : null;
                } finally {
                    active.decrementAndGet();
                }
            });
            assertThat(result).containsExactlyElementsOf(java.util.stream.IntStream.range(0, 128)
                    .filter(i -> i % 2 == 0).mapToObj(fixture.splits()::get).toList());
            assertThat(tasks).hasValue(128);
            assertThat(active).hasValue(0);
            assertThat(peak.get()).isBetween(1, 4);
        }
    }

    @Test
    void deadlineStopsAdmissionAndDrainsActualRunningWorkBeforeFallback() throws Exception {
        var fixture = hintOnlyFixture(false);
        var tasks = new AtomicInteger();
        var entered = new CountDownLatch(2);
        var interrupted = new CountDownLatch(2);
        var allowDrain = new CountDownLatch(1);
        var active = new AtomicInteger();
        try (var filter = new IndexSplitFilter(fixture.metadata(), new IndexEvalConfig(metrics(tasks), 1000, 2))) {
            var result = CompletableFuture.supplyAsync(() -> filter.evaluateBounded(fixture.splits(), split -> {
                active.incrementAndGet();
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                    throw new AssertionError("Expected cancellation");
                } catch (InterruptedException expected) {
                    interrupted.countDown();
                    // An SDK can require cleanup after interruption. Keep the
                    // source owned until that actual operation has drained.
                    boolean drained = false;
                    while (!drained) {
                        try {
                            allowDrain.await();
                            drained = true;
                        } catch (InterruptedException ignored) {
                            // Repeated cancellation must not abandon cleanup.
                        }
                    }
                    return null;
                } finally {
                    active.decrementAndGet();
                }
            }));
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(active).hasValue(2);
                assertThat(result.isDone()).isFalse();
            } finally {
                allowDrain.countDown();
            }
            assertThat(result.get(5, TimeUnit.SECONDS)).containsExactlyElementsOf(fixture.splits());
            assertThat(tasks).hasValue(2);
            assertThat(active).hasValue(0);
        }
    }

    @Test
    void terminalEvaluationFailureCancelsAndDrainsItsSibling() {
        var fixture = hintOnlyFixture(false);
        var siblingEntered = new CountDownLatch(1);
        var active = new AtomicInteger();
        var failure = new CancellationException("query cancelled");
        try (var filter = new IndexSplitFilter(fixture.metadata(), new IndexEvalConfig(null, 5000, 2))) {
            assertThatThrownBy(() -> filter.evaluateBounded(fixture.splits(), split -> {
                if (split == fixture.splits().get(0)) {
                    try {
                        if (!siblingEntered.await(5, TimeUnit.SECONDS)) {
                            throw new AssertionError("Sibling did not start");
                        }
                    } catch (InterruptedException unexpected) {
                        throw new AssertionError(unexpected);
                    }
                    throw failure;
                }
                active.incrementAndGet();
                siblingEntered.countDown();
                try {
                    new CountDownLatch(1).await();
                    throw new AssertionError("Expected cancellation");
                } catch (InterruptedException expected) {
                    return split;
                } finally {
                    active.decrementAndGet();
                }
            })).isSameAs(failure);
            assertThat(active).hasValue(0);
        }
    }

    @Test
    void cancellationAfterMetadataLookupAbortsHintOnlyPlan() {
        var fixture = hintOnlyFixture(true);
        try (var filter = new IndexSplitFilter(fixture.metadata(), new IndexEvalConfig(null, 5000, 8))) {
            assertThatThrownBy(() -> filter.filterSplits(fixture.splits(), List.of(fixture.hint()),
                    "lake", null, "1", "selected-source", Map.of(), 0)).isInstanceOf(CancellationException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    private record HintOnlyFixture(List<ConnectorSplit> splits, IndexHint hint, IndexMetadataStore metadata) {}

    private static HintOnlyFixture hintOnlyFixture(boolean interrupt) {
        var hint = hint(List.of("value"), new EqualTo("value", 7L));
        List<ConnectorSplit> splits = new ArrayList<>();
        Map<String, IndexFileMapping> mappings = new HashMap<>();
        for (int n = 0; n < 128; n++) {
            String path = "file:///fixture/data-" + n + ".parquet";
            splits.add(IcebergSplit.builder(path, 0, 16, "parquet").tableName("lake.raw.items")
                    .snapshotId(1).dataFileSizeBytes(16).build());
            if (n < 80) {
                mappings.put(path, new IndexFileMapping(hint.indexId(), path, "file:///fixture/index-" + n,
                        1, 12, "a".repeat(64), 0, "1", 0, Instant.EPOCH, 0));
            }
        }
        var metadata = (IndexMetadataStore) Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class}, (proxy, method, arguments) -> {
                    if (!method.getName().equals("batchGetIndexArtifacts")) {
                        throw new AssertionError("Unexpected metadata method: " + method.getName());
                    }
                    if (interrupt) Thread.currentThread().interrupt();
                    return Map.of(hint.indexId(), mappings);
                });
        return new HintOnlyFixture(List.copyOf(splits), hint, metadata);
    }

    private static IndexEvalMetrics metrics(AtomicInteger tasks) {
        var provider = (MetricsProvider) Proxy.newProxyInstance(MetricsProvider.class.getClassLoader(),
                new Class<?>[] {MetricsProvider.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "createCounter" -> (LongCounter) value -> {};
                    case "createHistogram" -> (DoubleHistogram) value -> {
                        if (arguments[0].equals("pangrova.index.eval.parallel_tasks")) tasks.addAndGet((int) value);
                    };
                    default -> throw new AssertionError("Unexpected metric: " + method.getName());
                });
        return new IndexEvalMetrics(provider);
    }

    private static IndexHint hint(
            List<String> columns,
            org.pangrova.connector.api.index.predicate.IndexPredicate predicate) {
        var descriptor = new IndexDescriptor(
                "index-1", "idx", "lake", "raw", "items", columns, IndexType.BTREE,
                Map.of(), IndexState.READY, null, 0, "snapshot-1", "snapshot-1",
                Instant.EPOCH, Instant.EPOCH, "tenant");
        return new IndexHint(descriptor, predicate);
    }
}
