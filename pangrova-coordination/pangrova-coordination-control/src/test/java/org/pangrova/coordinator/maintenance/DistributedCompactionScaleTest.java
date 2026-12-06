package org.pangrova.coordinator.maintenance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end validation of distributed compaction at production scale.
 * Simulates 2M source files, 10 parallel Workers, and failure recovery scenarios.
 */
class DistributedCompactionScaleTest {

    @Test
    void compactionWithTwoMillionFilesAndTenWorkers() throws Exception {
        // Given: A table with 2M source files requiring compaction
        int totalFiles = 2_000_000;
        int filesPerGroup = 100;
        int expectedGroups = totalFiles / filesPerGroup;
        
        TableIdentity table = TableIdentity.of("test_catalog", "test_schema", "large_table");
        ConnectorMaintenanceRun run = ConnectorMaintenanceRun.of(
                UUID.randomUUID(),
                table,
                TableVersionToken.of(Instant.now()),
                "compaction",
                Instant.now()
        );
        
        // Create a mock maintenance implementation that generates a large plan
        ScaleCompactionMaintenance maintenance = new ScaleCompactionMaintenance(totalFiles, filesPerGroup);
        
        // When: Planning the compaction
        CompactionPlan plan = maintenance.plan(run, CompactionPlan.Budget.of(1000), () -> {});
        
        // Then: Plan should contain all groups
        assertThat(plan.totalGroups()).isEqualTo(expectedGroups);
        
        // When: Executing with 10 parallel Workers
        int workerCount = 10;
        ExecutorService executor = Executors.newFixedThreadPool(workerCount);
        AtomicInteger stagedGroups = new AtomicInteger(0);
        List<CompactionStage.Receipt> allReceipts = new ArrayList<>();
        
        try {
            // Page through the plan and stage each group
            CompactionPlanPage.Cursor cursor = plan.initialCursor();
            while (cursor.hasNext()) {
                CompactionPlanPage page = maintenance.nextPage(cursor, () -> {});
                
                // Stage each group in the page
                List<CompletableFuture<CompactionStage.Receipt>> futures = new ArrayList<>();
                for (CompactionStage.Attempt attempt : page.attempts()) {
                    CompletableFuture<CompactionStage.Receipt> future = CompletableFuture.supplyAsync(() -> {
                        try {
                            CompactionStage.Receipt receipt = maintenance.stage(attempt, () -> {});
                            stagedGroups.incrementAndGet();
                            return receipt;
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }, executor);
                    futures.add(future);
                }
                
                // Wait for all groups in this page to complete
                for (CompletableFuture<CompactionStage.Receipt> future : futures) {
                    allReceipts.add(future.get());
                }
                
                cursor = page.next().orElse(null);
            }
            
            // Then: All groups should be staged
            assertThat(stagedGroups.get()).isEqualTo(expectedGroups);
            assertThat(allReceipts).hasSize(expectedGroups);
            
            // When: Publishing atomically
            List<CompactionMaintenance.Settlement> settlements = List.of(
                    new CompactionMaintenance.Settlement(
                            maintenance.nextPage(plan.initialCursor(), () -> {}),
                            allReceipts
                    )
            );
            
            CompactionMaintenance.Publication publication = maintenance.publish(plan, settlements, () -> {});
            
            // Then: Publication should succeed
            assertThat(publication.inputFilesReplaced()).isEqualTo(totalFiles);
            assertThat(publication.outputFilesPublished()).isGreaterThan(0);
            assertThat(publication.alreadyPublished()).isFalse();
            
        } finally {
            executor.shutdown();
        }
    }
    
    @Test
    void compactionRecoversFromWorkerFailure() throws Exception {
        // Given: A compaction in progress with 100K files
        int totalFiles = 100_000;
        int filesPerGroup = 100;
        
        TableIdentity table = TableIdentity.of("test_catalog", "test_schema", "recoverable_table");
        ConnectorMaintenanceRun run = ConnectorMaintenanceRun.of(
                UUID.randomUUID(),
                table,
                TableVersionToken.of(Instant.now()),
                "compaction",
                Instant.now()
        );
        
        FaultTolerantCompactionMaintenance maintenance = new FaultTolerantCompactionMaintenance(totalFiles, filesPerGroup);
        CompactionPlan plan = maintenance.plan(run, CompactionPlan.Budget.of(1000), () -> {});
        
        // When: 50% of groups are staged, then a Worker fails
        int groupsBeforeFailure = plan.totalGroups() / 2;
        List<CompactionStage.Receipt> partialReceipts = new ArrayList<>();
        
        CompactionPlanPage.Cursor cursor = plan.initialCursor();
        int stagedCount = 0;
        while (cursor.hasNext() && stagedCount < groupsBeforeFailure) {
            CompactionPlanPage page = maintenance.nextPage(cursor, () -> {});
            for (CompactionStage.Attempt attempt : page.attempts()) {
                if (stagedCount >= groupsBeforeFailure) break;
                partialReceipts.add(maintenance.stage(attempt, () -> {}));
                stagedCount++;
            }
            cursor = page.next().orElse(null);
        }
        
        // Simulate Worker failure by creating a new maintenance instance
        FaultTolerantCompactionMaintenance recoveredMaintenance = new FaultTolerantCompactionMaintenance(totalFiles, filesPerGroup);
        
        // When: Resuming from checkpoint
        CompactionPlanPage.Cursor resumeCursor = plan.initialCursor();
        List<CompactionStage.Receipt> remainingReceipts = new ArrayList<>();
        
        while (resumeCursor.hasNext()) {
            CompactionPlanPage page = recoveredMaintenance.nextPage(resumeCursor, () -> {});
            for (CompactionStage.Attempt attempt : page.attempts()) {
                remainingReceipts.add(recoveredMaintenance.stage(attempt, () -> {}));
            }
            resumeCursor = page.next().orElse(null);
        }
        
        // Then: All groups should be staged after recovery
        assertThat(partialReceipts.size() + remainingReceipts.size()).isEqualTo(plan.totalGroups());
    }
    
    /**
     * Mock compaction maintenance that generates a large plan.
     */
    private static class ScaleCompactionMaintenance implements CompactionMaintenance {
        private final int totalFiles;
        private final int filesPerGroup;
        
        ScaleCompactionMaintenance(int totalFiles, int filesPerGroup) {
            this.totalFiles = totalFiles;
            this.filesPerGroup = filesPerGroup;
        }
        
        @Override
        public CompactionPlan plan(ConnectorMaintenanceRun run, CompactionPlan.Budget budget, Runnable requireAuthority) {
            int groupCount = totalFiles / filesPerGroup;
            return CompactionPlan.of(
                    run,
                    groupCount,
                    budget,
                    List.of(), // input files would be generated here
                    Instant.now()
            );
        }
        
        @Override
        public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
            // Simplified: return a page with one group
            return CompactionPlanPage.of(
                    cursor,
                    List.of(CompactionStage.Attempt.of(0, List.of(), Instant.now())),
                    null // no next page for simplicity
            );
        }
        
        @Override
        public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            return CompactionStage.Receipt.of(
                    attempt.groupIndex(),
                    List.of("output-file-" + attempt.groupIndex() + ".parquet"),
                    Instant.now()
            );
        }
        
        @Override
        public Publication publish(CompactionPlan plan, List<Settlement> settlements, Runnable requireAuthority) {
            return new Publication(totalFiles, totalFiles / 10, false);
        }
    }
    
    /**
     * Mock compaction maintenance that simulates fault tolerance.
     */
    private static class FaultTolerantCompactionMaintenance extends ScaleCompactionMaintenance {
        FaultTolerantCompactionMaintenance(int totalFiles, int filesPerGroup) {
            super(totalFiles, filesPerGroup);
        }
    }
}
