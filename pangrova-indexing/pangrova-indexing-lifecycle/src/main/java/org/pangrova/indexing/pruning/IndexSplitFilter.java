package org.pangrova.indexing.pruning;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.indexing.api.evaluation.CatalogIndexEvaluation;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexFileSelection;
import org.pangrova.indexing.evaluation.IndexEvaluationFailures;
import org.pangrova.indexing.api.pruning.IndexHint;
import org.pangrova.connector.api.index.NativeIndexCapability;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.evaluation.IndexEvalHint;
import org.pangrova.indexing.api.evaluation.IndexEvaluatedSplit;
import org.pangrova.indexing.api.evaluation.SplitIndexEvalResult;
import org.pangrova.connector.api.index.predicate.CompositeEqual;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.index.predicate.IndexPredicate;
import org.pangrova.connector.api.index.predicate.InList;
import org.pangrova.connector.api.index.predicate.RangeQuery;
import org.pangrova.connector.api.index.statistics.FileColumnStatistics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Function;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Filters splits using a hybrid L0/L1 coordinator + L2 worker architecture.
 * L0: file column statistics (min/max). L1: connector-native evaluation.
 * Surviving files get {@link IndexEvalHint} for worker-side L2 evaluation.
 * Safety: ordinary evaluation failures retain the split; authority and cancellation abort the query.
 */
@ThreadSafe
public final class IndexSplitFilter implements AutoCloseable {
    private static final int EXECUTOR_SHUTDOWN_SECONDS = 30;

    private static final Logger LOG = LoggerFactory.getLogger(IndexSplitFilter.class);
    /** Skip L1 when L0 already pruned this fraction of splits. */
    private static final double L0_PRUNE_SKIP_THRESHOLD = 0.95;
    /** Skip an index hint when its file mapping coverage is below this fraction. */
    private static final double COVERAGE_SKIP_THRESHOLD = 0.50;

    private final IndexMetadataStore metadataStore;
    private final IndexEvalConfig evalConfig;
    private final ExecutorService evalPool;

    /**
     * Creates an index split filter with the supplied metadata and evaluation policy.
     *
     * @param metadataStore     index metadata access
     * @param evalConfig        evaluation configuration (metrics, timeout, parallelism)
     */
    public IndexSplitFilter(
            IndexMetadataStore metadataStore,
            IndexEvalConfig evalConfig) {
        this.metadataStore = Objects.requireNonNull(metadataStore);
        this.evalConfig = Objects.requireNonNull(evalConfig);
        this.evalPool = evalConfig.evalParallelism() > 0
                ? ManagedExecutorFactory.newBoundedThreadPool("index-eval", evalConfig.evalParallelism(),
                        evalConfig.evalParallelism())
                : null;
    }

    @Override
    public void close() {
        ResourceCloser.shutdownExecutor(evalPool, java.time.Duration.ofSeconds(EXECUTOR_SHUTDOWN_SECONDS));
    }

    /** Exact selected-source pruning admission; identity is verified against the active manifest. */
    public List<ConnectorSplit> filterSplits(
            List<ConnectorSplit> splits,
            List<IndexHint> indexHints,
            String catalogName,
            CatalogIndexEvaluation accessorResolver,
            String querySnapshotToken,
            String sourceIdentity,
            Map<String, List<FileColumnStatistics>> fileStatistics,
            long limitK) {
        IndexEvaluationFailures.checkInterrupted();
        indexHints = indexHints.stream().filter(hint -> !hint.indexType().requiresNativeArtifact()).toList();
        // This must precede L0 as well as L1/L2: no unbound or mismatched
        // physical split may enter index-based evaluation.
        if (!qualifiesSource(splits, indexHints, querySnapshotToken, sourceIdentity)) return splits;

        List<String> dataFilePaths = splits.stream()
                .flatMap(split -> split.indexPruningFilePaths().stream())
                .distinct().toList();
        long metadataStart = System.nanoTime();
        Map<String, IndexFileSelection> selections = new HashMap<>();
        var deployment = IndexSplitSourceProof.originalCatalog(splits);
        for (IndexHint hint : indexHints) {
            var index = hint.descriptor();
            var scope = deployment.filter(catalog -> catalogName.equals(catalog.getCatalogName())
                    && index.catalogName().equals(catalog.getCatalogName()))
                    .map(catalog -> new ObjectScope(index.tenantId(), index.catalogName(), index.schemaName(),
                            catalog.getCatalogIncarnationId(), catalog.getCatalogRevision()));
            var selection = new IndexFileSelection(
                    hint.generation(), querySnapshotToken, sourceIdentity, hint.indexType(), scope);
            var previous = selections.putIfAbsent(hint.indexId(), selection);
            if (previous != null && !previous.equals(selection)) {
                throw new IllegalArgumentException("Conflicting generation selections for " + hint.indexId());
            }
        }
        var indexFileMappings = selectedArtifacts(selections, metadataStore.batchGetIndexArtifacts(
                selections, dataFilePaths));
        if (evalConfig.evalMetrics() != null) {
            evalConfig.evalMetrics().recordMetadataBatchLatency(
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - metadataStart));
        }
        var qualifying = new java.util.HashSet<String>();
        for (String indexId : selections.keySet()) {
            var mappings = indexFileMappings.getOrDefault(indexId, Map.of());
            if (!shouldSkipLowCoverage(indexId, mappings.size(), dataFilePaths.size()) && !mappings.isEmpty()) {
                qualifying.add(indexId);
            }
        }
        List<IndexHint> effectiveHints = indexHints.stream()
                .filter(hint -> qualifying.contains(hint.indexId())).toList();
        if (effectiveHints.isEmpty()) {
            return splits;
        }
        // Path-only L1 readers have no authority to open a versioned artifact.
        NativeIndexEvaluator nativeEvaluator = deployment.isPresent() ? null
                : resolveNativeEvaluator(catalogName, accessorResolver);
        List<NativeIndexCapability> nativeCapabilities = nativeEvaluator != null
                ? resolveNativeCapabilities(catalogName, accessorResolver)
                : List.of();

        var ctx = new SplitEvalContext(
                nativeEvaluator, nativeCapabilities,
                indexFileMappings, querySnapshotToken,
                fileStatistics, limitK, null);

        boolean parallel = shouldParallelize(nativeEvaluator);

        long evalStart = System.currentTimeMillis();
        List<ConnectorSplit> result = parallel
                ? filterParallel(splits, effectiveHints, ctx)
                : filterSerial(splits, effectiveHints, ctx);

        // LIMIT pruning: if query has LIMIT k, try to reduce to fully-matching files
        result = applyLimitPruning(result, effectiveHints, ctx);

        if (evalConfig.evalMetrics() != null) {
            long evalDuration = System.currentTimeMillis() - evalStart;
            int skipped = splits.size() - result.size();
            evalConfig.evalMetrics().recordFilterCall(evalDuration, splits.size(), skipped);
        }

        return result;
    }

    private static Map<String, Map<String, IndexFileMapping>> selectedArtifacts(
            Map<String, IndexFileSelection> selections, Map<String, Map<String, IndexFileMapping>> artifacts) {
        var selected = new HashMap<String, Map<String, IndexFileMapping>>();
        selections.forEach((id, selection) -> {
            var files = new HashMap<String, IndexFileMapping>();
            artifacts.getOrDefault(id, Map.of()).forEach((path, mapping) -> {
                if (!mapping.indexId().equals(id) || !mapping.dataFilePath().equals(path)
                        || mapping.generation() != selection.generation()) return;
                if (mapping.originalRevision().isPresent()) {
                    var deployment = selection.objectScope();
                    if (deployment.isEmpty()
                            || !deployment.orElseThrow().incarnation().equals(mapping.catalogIncarnation())
                            || deployment.orElseThrow().revision() != mapping.catalogRevision()) return;
                } else if (selection.objectScope().isPresent()
                        || mapping.indexFilePath().contains("://") && !mapping.indexFilePath().startsWith("file://")) {
                    return;
                }
                files.put(path, mapping);
            });
            if (!files.isEmpty()) selected.put(id, Map.copyOf(files));
        });
        return Map.copyOf(selected);
    }

    private boolean shouldParallelize(NativeIndexEvaluator evaluator) {
        // Pure L2 hint framing stays on the caller. All actual L1 IO uses the
        // bounded queue when enabled, including small queries.
        return evalPool != null && (evaluator != null || evalConfig.evalTimeoutMs() == 0);
    }

    private boolean qualifiesSource(List<ConnectorSplit> splits, List<IndexHint> hints,
            String snapshotToken, String sourceIdentity) {
        if (hints.isEmpty()) return false;
        boolean qualified = sourceIdentity != null && !sourceIdentity.isBlank()
                && IndexSplitSourceProof.qualifies(splits, hints, snapshotToken);
        if (!qualified && evalConfig.evalMetrics() != null) {
            evalConfig.evalMetrics().recordAvailabilityGapKeep();
        }
        return qualified;
    }

    private NativeIndexEvaluator resolveNativeEvaluator(
            String catalogName, CatalogIndexEvaluation resolver) {
        if (resolver == null) {
            return null;
        }
        try {
            NativeIndexEvaluator evaluator = resolver.resolveNativeIndexEvaluator(catalogName);
            if (evaluator == null) {
                LOG.warn("event=native_evaluator_unavailable catalog={} "
                        + "detail=L1 index filtering disabled, only L0 statistics pruning active",
                        catalogName);
            }
            return evaluator;
        } catch (org.pangrova.security.api.exception.AccessDeniedException | SecurityException authorityFailure) {
            throw authorityFailure;
        } catch (Exception e) {
            IndexEvaluationFailures.propagateIfTerminal(e);
            LOG.warn("event=native_evaluator_resolve_failed catalog={} error={} "
                    + "detail=L1 index filtering disabled, only L0 statistics pruning active",
                    catalogName, e.getMessage());
            if (evalConfig.evalMetrics() != null) {
                evalConfig.evalMetrics().recordNativeEvalFailure();
            }
            return null;
        }
    }

    private List<NativeIndexCapability> resolveNativeCapabilities(
            String catalogName, CatalogIndexEvaluation resolver) {
        try {
            return resolver.resolveNativeCapabilities(catalogName);
        } catch (org.pangrova.security.api.exception.AccessDeniedException | SecurityException authorityFailure) {
            throw authorityFailure;
        } catch (Exception e) {
            IndexEvaluationFailures.propagateIfTerminal(e);
            LOG.debug("event=native_capabilities_resolve_failed catalog={}", catalogName);
            return List.of();
        }
    }

    // ── Serial filtering ────────────────────────────────────────────────

    private List<ConnectorSplit> filterSerial(
            List<ConnectorSplit> splits,
            List<IndexHint> indexHints,
            SplitEvalContext ctx) {
        List<ConnectorSplit> result = new ArrayList<>(splits.size());
        int l0PruneCount = 0;
        for (ConnectorSplit split : splits) {
            IndexEvaluationFailures.checkInterrupted();
            List<String> filePaths = split.indexPruningFilePaths();
            if (filePaths.isEmpty() || shouldSkipL1Eval(l0PruneCount, splits.size())) {
                result.add(split);
                continue;
            }
            if (tryL0PruneAllFiles(filePaths, indexHints, ctx)) {
                l0PruneCount++;
                continue;
            }
            ConnectorSplit evaluated = evaluateAndWrapSplit(split, filePaths, indexHints, ctx);
            if (evaluated != null) {
                result.add(evaluated);
            }
        }
        return List.copyOf(result);
    }

    private boolean shouldSkipL1Eval(int l0PruneCount, int totalSplits) {
        if (totalSplits <= 0 || (double) l0PruneCount / totalSplits <= L0_PRUNE_SKIP_THRESHOLD) {
            return false;
        }
        if (evalConfig.evalMetrics() != null) {
            evalConfig.evalMetrics().recordCostSkip();
        }
        return true;
    }

    // ── Parallel filtering ──────────────────────────────────────────────

    private List<ConnectorSplit> filterParallel(
            List<ConnectorSplit> splits,
            List<IndexHint> indexHints,
            SplitEvalContext ctx) {
        L0PhaseResult l0Result = runL0Phase(splits, indexHints, ctx);
        if (shouldSkipL1Eval(l0Result.pruneCount, splits.size())) {
            return List.copyOf(l0Result.survivors);
        }
        return evaluateBounded(l0Result.survivors, split ->
                evaluateAndWrapSplit(split, split.indexPruningFilePaths(), indexHints, ctx));
    }

    private record L0PhaseResult(List<ConnectorSplit> survivors, int pruneCount) {}

    private L0PhaseResult runL0Phase(List<ConnectorSplit> splits, List<IndexHint> indexHints,
                                     SplitEvalContext ctx) {
        List<ConnectorSplit> survivors = new ArrayList<>(splits.size());
        int pruneCount = 0;
        for (ConnectorSplit split : splits) {
            IndexEvaluationFailures.checkInterrupted();
            List<String> filePaths = split.indexPruningFilePaths();
            if (filePaths.isEmpty() || !tryL0PruneAllFiles(filePaths, indexHints, ctx)) {
                survivors.add(split);
            } else {
                pruneCount++;
            }
        }
        return new L0PhaseResult(survivors, pruneCount);
    }

    /**
     * Own at most one window of tasks and one L1 deadline per filter call.
     * Queue overload, timeout and ordinary IO failure retain original splits;
     * terminal failures discard the complete evaluation result.
     */
    List<ConnectorSplit> evaluateBounded(List<ConnectorSplit> survivors,
            Function<ConnectorSplit, ConnectorSplit> evaluator) {
        var deadline = EvaluationDeadline.start(evalConfig.evalTimeoutMs());
        int window = evalConfig.evalParallelism();
        if (evalPool == null) {
            throw new IllegalStateException("Bounded index evaluation requires an executor");
        }
        List<ConnectorSplit> result = new ArrayList<>(survivors.size());
        int submitted = 0;
        int next = 0;
        try {
            while (next < survivors.size() && deadline.remainingNanos() > 0) {
                IndexEvaluationFailures.checkInterrupted();
                int first = next;
                List<OwnedEvaluation> tasks = new ArrayList<>(Math.min(window, survivors.size() - next));
                try {
                    while (tasks.size() < window && next < survivors.size()
                            && deadline.remainingNanos() > 0) {
                        IndexEvaluationFailures.checkInterrupted();
                        ConnectorSplit split = survivors.get(next);
                        OwnedEvaluation task = new OwnedEvaluation(() -> evaluator.apply(split));
                        try {
                            evalPool.execute(task);
                        } catch (RejectedExecutionException overloaded) {
                            // No pending work from this task: keep the remaining
                            // splits instead of amplifying shared pool pressure.
                            break;
                        }
                        tasks.add(task);
                        submitted++;
                        next++;
                    }
                    result.addAll(collectWindow(survivors.subList(first, next), tasks, deadline));
                } finally {
                    cancelAndDrain(tasks);
                }
                if (tasks.size() < window) {
                    break;
                }
            }
            IndexEvaluationFailures.checkInterrupted();
            result.addAll(survivors.subList(next, survivors.size()));
            return List.copyOf(result);
        } finally {
            if (evalConfig.evalMetrics() != null && submitted > 0) {
                evalConfig.evalMetrics().recordParallelTaskCount(submitted);
            }
        }
    }

    private record EvaluationDeadline(long started, long budget) {
        static EvaluationDeadline start(long timeoutMs) {
            return new EvaluationDeadline(System.nanoTime(), TimeUnit.MILLISECONDS.toNanos(timeoutMs));
        }

        long remainingNanos() {
            return Math.max(0, budget - (System.nanoTime() - started));
        }
    }

    private void cancelAndDrain(List<OwnedEvaluation> tasks) {
        // FutureTask.cancel(true) interrupts the actual executor thread.
        // A cancelled Future alone is NOT positive evidence that connector
        // IO stopped. Drain before returning the caller's source ownership.
        tasks.forEach(task -> {
            task.cancel(true);
            if (evalPool instanceof ThreadPoolExecutor executor) {
                executor.remove(task);
            }
        });
        tasks.forEach(OwnedEvaluation::awaitDrain);
    }

    private static final class OwnedEvaluation extends FutureTask<ConnectorSplit> {
        private boolean running;

        OwnedEvaluation(java.util.concurrent.Callable<ConnectorSplit> callable) {
            super(callable);
        }

        @Override
        public void run() {
            synchronized (this) {
                if (isCancelled()) {
                    return;
                }
                running = true;
            }
            try {
                super.run();
            } finally {
                synchronized (this) {
                    running = false;
                    notifyAll();
                }
            }
        }

        synchronized void awaitDrain() {
            boolean interrupted = false;
            try {
                while (running) {
                    try {
                        wait();
                    } catch (InterruptedException cancelled) {
                        interrupted = true;
                    }
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    List<ConnectorSplit> collectL1Results(List<ConnectorSplit> survivors,
            List<? extends Future<ConnectorSplit>> futures) {
        var deadline = EvaluationDeadline.start(evalConfig.evalTimeoutMs());
        try {
            return List.copyOf(collectWindow(survivors, futures, deadline));
        } catch (RuntimeException | Error failure) {
            futures.forEach(future -> future.cancel(true));
            throw failure;
        }
    }

    private List<ConnectorSplit> collectWindow(List<ConnectorSplit> survivors,
            List<? extends Future<ConnectorSplit>> futures, EvaluationDeadline deadline) {
        List<ConnectorSplit> result = new ArrayList<>(survivors.size());
        for (int i = 0; i < futures.size(); i++) {
            ConnectorSplit evaluated = awaitFuture(futures.get(i), survivors.get(i), i,
                    deadline.remainingNanos());
            if (evaluated != null) {
                result.add(evaluated);
            }
        }
        return result;
    }

    ConnectorSplit awaitFuture(Future<ConnectorSplit> future, ConnectorSplit fallback, int index) {
        return awaitFuture(future, fallback, index, TimeUnit.MILLISECONDS.toNanos(evalConfig.evalTimeoutMs()));
    }

    private ConnectorSplit awaitFuture(Future<ConnectorSplit> future, ConnectorSplit fallback,
            int index, long waitNanos) {
        try {
            IndexEvaluationFailures.checkInterrupted();
            return future.get(waitNanos, TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            IndexEvaluationFailures.checkInterrupted();
            if (evalConfig.evalMetrics() != null) {
                evalConfig.evalMetrics().recordTimeout();
            }
            LOG.debug("event=index_eval_timeout splitIndex={} timeoutMs={}", index, evalConfig.evalTimeoutMs());
            return fallback;
        } catch (Exception e) {
            IndexEvaluationFailures.propagateIfTerminal(e);
            if (e instanceof ExecutionException && e.getCause() instanceof Error fatal) {
                throw fatal;
            }
            LOG.warn("event=index_eval_parallel_failed error={}", e.getMessage());
            return fallback;
        }
    }

    // ── L0 pruning (delegated to L0StatisticsPruner) ──────────────────

    private boolean tryL0PruneAllFiles(
            List<String> filePaths,
            List<IndexHint> indexHints,
            SplitEvalContext ctx) {
        boolean pruned = L0StatisticsPruner.tryPruneAllFiles(filePaths, indexHints, ctx);
        if (pruned && evalConfig.evalMetrics() != null) {
            evalConfig.evalMetrics().recordL0Prune();
        }
        return pruned;
    }

    // ── L1 + Hint generation (per-split) ────────────────────────────────

    /** Evaluates a split through L1 (native) + generates L2 hints. Returns null if all files pruned. */
    private ConnectorSplit evaluateAndWrapSplit(
            ConnectorSplit split,
            List<String> dataFilePaths,
            List<IndexHint> indexHints,
            SplitEvalContext ctx) {
        if (dataFilePaths.isEmpty()) {
            return split;
        }
        Map<String, IndexEvalResult> fileResults = new HashMap<>();
        Map<String, List<IndexEvalHint>> fileHints = new HashMap<>();
        boolean anyKeep = false;
        for (String dataFilePath : dataFilePaths) {
            anyKeep |= evaluateFileWithIndex(
                    dataFilePath, indexHints, ctx, fileResults, fileHints);
        }
        return anyKeep
                ? new IndexEvaluatedSplit(split, new SplitIndexEvalResult(fileResults, fileHints))
                : null;
    }

    private boolean evaluateFileWithIndex(String dataFilePath, List<IndexHint> indexHints,
                                          SplitEvalContext ctx,
                                          Map<String, IndexEvalResult> fileResults,
                                          Map<String, List<IndexEvalHint>> fileHints) {
        IndexEvalResult l1Result = evaluateL1(dataFilePath, indexHints, ctx);
        if (l1Result == IndexEvalResult.SKIP) {
            fileResults.put(dataFilePath, IndexEvalResult.SKIP);
            return false;
        }
        List<IndexEvalHint> hints = buildEvalHints(dataFilePath, indexHints, ctx);
        if (!hints.isEmpty()) {
            fileHints.put(dataFilePath, hints);
        }
        fileResults.put(dataFilePath, IndexEvalResult.KEEP);
        return true;
    }

    /** L1: Native connector evaluation. Returns SKIP if no match, KEEP otherwise. */
    private IndexEvalResult evaluateL1(
            String dataFilePath,
            List<IndexHint> indexHints,
            SplitEvalContext ctx) {
        if (ctx.nativeEvaluator() == null) {
            return IndexEvalResult.KEEP;
        }
        trackDeleteFiles(dataFilePath, ctx);
        return invokeNativeEval(dataFilePath, indexHints, ctx);
    }

    private void trackDeleteFiles(String dataFilePath, SplitEvalContext ctx) {
        if (ctx.hasDeleteFiles(dataFilePath)) {
            LOG.debug("event=index_eval_with_delete_files file={}", dataFilePath);
            if (evalConfig.evalMetrics() != null) {
                evalConfig.evalMetrics().recordEvalWithDeleteFiles();
            }
        }
    }

    private IndexEvalResult invokeNativeEval(String dataFilePath, List<IndexHint> indexHints,
                                             SplitEvalContext ctx) {
        try {
            IndexEvaluationFailures.checkInterrupted();
            List<IndexPredicate> predicates = indexHints.stream()
                    .map(IndexHint::predicate).toList();
            IndexEvalResult nativeResult = ctx.nativeEvaluator().evaluate(
                    dataFilePath, predicates, ctx.nativeCapabilities());
            IndexEvaluationFailures.checkInterrupted();
            return nativeResult == IndexEvalResult.SKIP
                    ? IndexEvalResult.SKIP : IndexEvalResult.KEEP;
        } catch (Exception e) {
            IndexEvaluationFailures.propagateIfTerminal(e);
            LOG.warn("event=native_eval_failed file={} error={} "
                    + "detail=file retained conservatively",
                    dataFilePath, e.getMessage());
            if (evalConfig.evalMetrics() != null) {
                evalConfig.evalMetrics().recordNativeEvalFailure();
            }
            return IndexEvalResult.KEEP;
        }
    }

    /** Builds L2 eval hints from index metadata for a single data file. No index data loaded. */
    private List<IndexEvalHint> buildEvalHints(
            String dataFilePath,
            List<IndexHint> indexHints,
            SplitEvalContext ctx) {
        List<IndexEvalHint> hints = new ArrayList<>();
        for (IndexHint hint : indexHints) {
            IndexEvalHint evalHint = buildSingleHint(dataFilePath, hint, ctx);
            if (evalHint != null) {
                hints.add(evalHint);
            }
        }
        return hints;
    }

    private IndexEvalHint buildSingleHint(String dataFilePath, IndexHint hint, SplitEvalContext ctx) {
        if (hint.indexType() == IndexType.BLOOM_FILTER
                && !hasNativeBloomKeyContract(hint.predicate())) {
            // The protocol string variant also carries Calcite DATE/TIMESTAMP
            // and DECIMAL fallback values. Their toString() is not the index
            // writer's verified canonical key, so Native must not prune them.
            return null;
        }
        if (hint.indexType() == IndexType.BTREE && !hasNativeBTreeContract(hint)) {
            return null;
        }
        Map<String, IndexFileMapping> fileMappings = ctx.indexFileMappings()
                .getOrDefault(hint.indexId(), Map.of());
        IndexFileMapping mapping = fileMappings.get(dataFilePath);
        if (mapping == null || mapping.generation() != hint.generation()) {
            return null;
        }
        return new IndexEvalHint(hint.indexId(), hint.indexType(),
                hint.predicate(), mapping.indexFilePath(), mapping.generation(),
                mapping.indexSizeBytes(), mapping.checksum(), mapping.originalRevision(),
                mapping.catalogIncarnation(), mapping.catalogRevision());
    }

    static boolean hasNativeBTreeContract(IndexHint hint) {
        if (hint.predicate() instanceof CompositeEqual composite) {
            return hint.descriptor().columnNames().equals(composite.columns());
        }
        if (hint.descriptor().columnNames().size() != 1) {
            return false;
        }
        if (hint.predicate() instanceof EqualTo equal) {
            return hasNativeBTreeKeyContract(equal.value());
        }
        if (hint.predicate() instanceof RangeQuery range) {
            return (range.lower() != null || range.upper() != null)
                    && (range.lower() == null || hasNativeBTreeKeyContract(range.lower()))
                    && (range.upper() == null || hasNativeBTreeKeyContract(range.upper()));
        }
        if (hint.predicate() instanceof InList inList) {
            return !inList.values().isEmpty()
                    && inList.values().stream().allMatch(IndexSplitFilter::hasNativeBTreeKeyContract);
        }
        return false;
    }

    private static boolean hasNativeBTreeKeyContract(Comparable<?> value) {
        return value instanceof String || value instanceof Integer || value instanceof Long
                || value instanceof Double || value instanceof Float;
    }

    private static boolean hasNativeBloomKeyContract(IndexPredicate predicate) {
        if (predicate instanceof EqualTo equal) {
            return hasNativeBloomKeyContract(equal.value());
        }
        if (predicate instanceof InList in) {
            return in.values().stream().allMatch(IndexSplitFilter::hasNativeBloomKeyContract);
        }
        return false;
    }

    private static boolean hasNativeBloomKeyContract(Comparable<?> value) {
        return value instanceof String || value instanceof Long
                || value instanceof Integer || value instanceof Boolean;
    }

    private boolean shouldSkipLowCoverage(String indexId, int mappedFiles, int totalDataFiles) {
        if (totalDataFiles <= 0) {
            return false;
        }
        double coverage = (double) mappedFiles / totalDataFiles;
        if (coverage >= COVERAGE_SKIP_THRESHOLD) {
            return false;
        }
        LOG.debug("event=index_coverage_skip indexId={} coverage={}", indexId, coverage);
        if (evalConfig.evalMetrics() != null) {
            evalConfig.evalMetrics().recordCoverageSkip();
        }
        return true;
    }

    // ── LIMIT pruning (delegated to LimitPruningStrategy) ──────────────

    private List<ConnectorSplit> applyLimitPruning(
            List<ConnectorSplit> filtered,
            List<IndexHint> indexHints,
            SplitEvalContext ctx) {
        return LimitPruningStrategy.apply(filtered, indexHints, ctx);
    }
}
