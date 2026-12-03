package org.pangrova.indexing.pruning;

import org.junit.jupiter.api.Test;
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
import java.util.UUID;
import java.util.concurrent.CancellationException;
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
    void explicitZeroWaitKeepsItsExistingParallelSemantics() {
        var fixture = hintOnlyFixture(false);
        var tasks = new AtomicInteger();
        try (var filter = new IndexSplitFilter(fixture.metadata(), new IndexEvalConfig(metrics(tasks), 0, 8))) {
            var result = filter.filterSplits(fixture.splits(), List.of(fixture.hint()),
                    "lake", null, "1", "selected-source", Map.of(), 0);
            assertThat(tasks).hasValue(128);
            assertThat(result).hasSize(128);
            for (int n = 0; n < result.size(); n++) {
                var split = result.get(n);
                assertThat(split instanceof IndexEvaluatedSplit evaluated ? evaluated.unwrap() : split)
                        .isSameAs(fixture.splits().get(n));
            }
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
