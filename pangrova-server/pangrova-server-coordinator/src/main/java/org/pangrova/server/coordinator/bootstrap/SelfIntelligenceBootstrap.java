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
package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.indexing.api.enums.IndexState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Bootstraps and schedules control-plane workload analysis and registers
 * embedding SQL tasks. Index maintenance belongs to the durable indexing lifecycle.
 *
 * <p>Extracted from QueryBootstrap to keep that class within the 500-line limit
 * while isolating workload advice from durable data management.</p>
 */
final class SelfIntelligenceBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(SelfIntelligenceBootstrap.class);
    private static final int PATTERN_CAPACITY = 10_000;
    private static final long LAYOUT_INITIAL_DELAY_MINUTES = 10;
    private static final long LAYOUT_INTERVAL_MINUTES = 60;
    private final ModuleIntegrationBootstrap moduleBootstrap;
    private final ScheduledExecutorService schedulerExecutor;
    private final org.pangrova.ai.control.embedding.EmbeddingModelRegistry
            embeddingModelRegistry;

    private org.pangrova.planner.advisor.QueryPatternRecorder patternRecorder;
    private org.pangrova.coordinator.ai.layout.DataLayoutAdvisor layoutAdvisor;
    private java.util.concurrent.ScheduledFuture<?> layoutFuture;

    SelfIntelligenceBootstrap(
            ModuleIntegrationBootstrap moduleBootstrap,
            ScheduledExecutorService schedulerExecutor,
            org.pangrova.ai.control.embedding.EmbeddingModelRegistry
                    embeddingModelRegistry) {
        this.moduleBootstrap = moduleBootstrap;
        this.schedulerExecutor = schedulerExecutor;
        this.embeddingModelRegistry = embeddingModelRegistry;
    }

    void initialize(QueryExecutionBootstrap queryExecutionBootstrap) {
        patternRecorder = new org.pangrova.planner.advisor.QueryPatternRecorder(PATTERN_CAPACITY);
        layoutAdvisor = new org.pangrova.coordinator.ai.layout.DataLayoutAdvisor(patternRecorder);
        if (queryExecutionBootstrap != null && embeddingModelRegistry != null) {
            queryExecutionBootstrap.registerEmbeddingModelTasks(embeddingModelRegistry);
            LOG.info("event=embedding_model_tasks_registered");
        }
        scheduleLayoutAdvisor();
        LOG.info("event=self_intelligence_initialized patternCapacity={}", PATTERN_CAPACITY);
    }

    void wireIntoQueryDispatcher(
            org.pangrova.coordinator.query.execution.QueryDispatcher queryDispatcher) {
        if (queryDispatcher == null) {
            return;
        }
        queryDispatcher.setSelfIntelligence(patternRecorder);
        LOG.info("event=self_intelligence_wired_into_pipeline");
    }

    private void scheduleLayoutAdvisor() {
        layoutFuture = schedulerExecutor.scheduleWithFixedDelay(() -> {
            try {
                runLayoutAdvisorCycle();
            } catch (Exception e) {
                LOG.debug("event=layout_advisor_cycle_error", e);
            }
        }, LAYOUT_INITIAL_DELAY_MINUTES, LAYOUT_INTERVAL_MINUTES, TimeUnit.MINUTES);
    }

    private void runLayoutAdvisorCycle() {
        if (layoutAdvisor == null || patternRecorder == null || patternRecorder.size() == 0) {
            return;
        }
        IndexingBootstrap indexing = moduleBootstrap != null ? moduleBootstrap.getIndexingBootstrap() : null;
        if (indexing == null || indexing.getMetadataStore() == null) {
            return;
        }
        LOG.debug("event=layout_advisor_cycle patternCount={}", patternRecorder.size());
        var readyIndexes = indexing.getMetadataStore()
                .findIndexesByState(IndexState.READY);
        java.util.Set<String> tableNames = new java.util.HashSet<>();
        for (var idx : readyIndexes) {
            tableNames.add(idx.catalogName() + "." + idx.schemaName() + "." + idx.tableName());
        }
        for (String tableName : tableNames) {
            layoutAdvisor.recommend(tableName).ifPresent(r ->
                    LOG.info("event=layout_recommendation table={} partitionKey={} sortKey={} sampleSize={}",
                            r.tableName(), r.recommendedPartitionKey(),
                            r.recommendedSortKey(), r.sampleSize()));
        }
    }

    /** Stops periodic admission; the shared scheduler must still join its entered callbacks. */
    void stopScheduling() {
        if (layoutFuture != null) layoutFuture.cancel(false);
    }
}
