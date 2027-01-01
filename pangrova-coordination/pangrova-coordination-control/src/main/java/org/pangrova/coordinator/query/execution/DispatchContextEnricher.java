/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.coordinator.query.execution;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.indexing.IndexAwareSplitFetcher;
import org.pangrova.planner.retrieval.vector.VectorSearchRewriter;
import org.pangrova.parser.api.ast.Expression;
import org.pangrova.parser.api.ast.Literal;
import org.pangrova.parser.api.ast.LiteralValue;
import org.pangrova.parser.api.ast.Query;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.parser.api.ast.TableRef;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.rerank.RerankerInjectionRule;
import org.pangrova.planner.rerank.RerankerPlanNode;
import org.pangrova.planner.rerank.FullTextScoringNode;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Comparator;
import java.util.Locale;
import java.util.function.Supplier;

/**
 * Enriches a {@link DispatchQueryContext} with vector search and reranker metadata
 * extracted from the query plan and parsed statement.
 */
final class DispatchContextEnricher {

    private static final Logger LOG = LoggerFactory.getLogger(DispatchContextEnricher.class);

    private final IndexAwareSplitFetcher indexAwareSplitFetcher;
    private volatile QueryDispatcher.PhysicalIndexLookup physical;
    synchronized void installPhysicalIndexLookup(QueryDispatcher.PhysicalIndexLookup p){
        if(physical!=null)throw new IllegalStateException("Native query index lookup already installed");
        physical=java.util.Objects.requireNonNull(p);
    }

    DispatchContextEnricher(IndexAwareSplitFetcher indexAwareSplitFetcher) {
        this.indexAwareSplitFetcher = indexAwareSplitFetcher;
    }

    DispatchQueryContext enrichWithVectorSearch(
            PlannedQuery plannedQuery, DispatchQueryContext ctx,
            String queryId, String tenantId) {
        return enrichWithVectorSearch(plannedQuery,ctx,queryId,tenantId,null);
    }
    DispatchQueryContext enrichWithVectorSearch(PlannedQuery plannedQuery,DispatchQueryContext ctx,
            String queryId,String tenantId,String principal){
        var current=physical;
        var vectorNode = VectorSearchRewriter.tryRewrite(
                plannedQuery,
                (table, column) -> current!=null ? (principal==null ? List.of() :
                        current.candidates(queryId,tenantId,principal,table,column,plannedQuery.splitSources(),ctx.snapshotOverrides())) : lookupVectorIndexes(
                        tenantId, table, column, plannedQuery.splitSources(), ctx.snapshotOverrides()));
        if (vectorNode.isEmpty()) {
            return ctx;
        }
        // The selected descriptor was admitted against the exact read in one
        // lookup. Do not re-read a newer generation to bind metadata to its old ID.
        var chosen = vectorNode.orElseThrow();
        var vsNode = chosen.withSearchMetadata(chosen.indexSnapshot(), chosen.indexSnapshot(),
                chosen.indexFreshnessEpochMs());
        LOG.info("event=vector_search_detected queryId={} table={} column={} topK={} metric={} indexId={}",
                queryId, vsNode.tableName(), vsNode.vectorColumn(),
                vsNode.topK(), vsNode.metric(), vsNode.indexId());
        return ctx.withVectorSearch(vsNode);
    }

    DispatchQueryContext enrichWithReranker(
            Supplier<List<SplitSourceDescriptor>> sources,
            DispatchQueryContext ctx, Statement statement, String queryId, String tenantId) {
        if (!(statement instanceof Query query)) {
            return ctx;
        }
        String tableName = extractTableName(query);
        int topK = extractTopK(query);
        var rerankerPlan = RerankerInjectionRule.analyze(query, tableName, topK);
        if (rerankerPlan.isEmpty()) {
            return ctx;
        }
        LOG.info("event=reranker_detected queryId={} strategy={} sources={} topK={} hybrid={}",
                queryId,
                rerankerPlan.get().strategy().getClass().getSimpleName(),
                rerankerPlan.get().sources().size(),
                rerankerPlan.get().topK(),
                rerankerPlan.get().isHybrid());
        return ctx.withRerankerPlan(bindFullTextIndexes(
                rerankerPlan.get(), ctx, tenantId, sources.get()));
    }

    private static String extractTableName(Query query) {
        if (query.from().isEmpty()) {
            return "";
        }
        TableRef first = query.from().get(0);
        return String.join(".", first.name().parts());
    }

    private static int extractTopK(Query query) {
        if (query.limit().isEmpty()) {
            return 0;
        }
        Expression limitExpr = query.limit().get();
        if (limitExpr instanceof Literal lit
                && lit.value() instanceof LiteralValue.IntegerValue iv) {
            return (int) iv.value();
        }
        return 0;
    }

    private List<IndexDescriptor> lookupVectorIndexes(
            String tenantId, String tableName, String columnName,
            List<SplitSourceDescriptor> sources, Map<String, Long> overrides) {
        return lookupIndexes(tenantId, tableName, columnName, sources, overrides);
    }

    private RerankerPlanNode bindFullTextIndexes(
            RerankerPlanNode plan, DispatchQueryContext ctx, String tenantId,
            List<org.pangrova.planner.analysis.SplitSourceDescriptor> sources) {
        List<RerankerPlanNode.RetrievalSource> boundSources = plan.sources().stream()
                .map(source -> bindFullTextSource(source, ctx, tenantId, sources))
                .toList();
        return new RerankerPlanNode(
                plan.strategy(), boundSources, plan.topK(),
                plan.queryText(), plan.targetColumns());
    }

    private RerankerPlanNode.RetrievalSource bindFullTextSource(
            RerankerPlanNode.RetrievalSource source,
            DispatchQueryContext ctx,
            String tenantId,
            List<org.pangrova.planner.analysis.SplitSourceDescriptor> sources) {
        if (!(source instanceof RerankerPlanNode.FullTextSource fullText)) {
            return source;
        }
        FullTextScoringNode node = fullText.scoringNode();
        IndexDescriptor descriptor = lookupIndexes(
                tenantId, node.tableName(), node.column(), sources, ctx.snapshotOverrides()).stream()
                .filter(index -> index.indexType() == IndexType.INVERTED)
                .filter(index -> index.state() == IndexState.READY)
                .filter(DispatchContextEnricher::isNativeBm25)
                .filter(index -> index.lastIndexedSnapshotId() != null
                        && !index.lastIndexedSnapshotId().isBlank())
                .max(Comparator.comparingInt(IndexDescriptor::generation)
                        .thenComparing(IndexDescriptor::indexId))
                .orElseThrow(() -> new PangrovaException(
                        PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                        "MATCH/BM25_SCORE requires a READY Native BM25 index with "
                                + "analyzer=standard-v1 for " + node.tableName()
                                + "." + node.column()));
        FullTextScoringNode bound = node.withIndexBinding(
                descriptor.indexId(),
                descriptor.generation(),
                descriptor.lastIndexedSnapshotId(),
                descriptor.lastIndexedSnapshotId(),
                freshnessEpochMillis(descriptor));
        return new RerankerPlanNode.FullTextSource(bound);
    }

    private List<IndexDescriptor> lookupIndexes(
            String tenantId, String tableName, String columnName,
            List<SplitSourceDescriptor> sources, Map<String, Long> overrides) {
        if (indexAwareSplitFetcher == null) {
            return List.of();
        }
        return indexAwareSplitFetcher.lookupIndexesForQuery(
                tenantId, tableName, columnName, sources, overrides);
    }

    private static boolean isNativeBm25(IndexDescriptor descriptor) {
        String algorithm = descriptor.properties().getOrDefault("algorithm", "BM25")
                .trim().toUpperCase(Locale.ROOT).replace('-', '_');
        String analyzer = descriptor.properties().getOrDefault(
                "analyzer", "standard-v1").trim().toLowerCase(Locale.ROOT);
        return algorithm.equals("BM25") && analyzer.equals("standard-v1");
    }

    private static long freshnessEpochMillis(IndexDescriptor descriptor) {
        return descriptor.updatedAt() == null ? 0 : descriptor.updatedAt().toEpochMilli();
    }

}
