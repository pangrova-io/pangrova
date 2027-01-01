package org.pangrova.coordinator.scheduler.placement;

import org.pangrova.coordinator.exception.CohortCapacityPendingException;

import org.pangrova.scheduler.api.resource.SpillBudget;
import java.util.List;
import java.util.Map;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import java.util.function.ToIntFunction;
import java.util.function.ToLongFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import org.pangrova.coordinator.worker.PreparedWorkerGrants;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;
import org.pangrova.scheduler.placement.ExactModelResolver;
import org.pangrova.ai.control.model.EmbeddingModelExecutionAdmission;
import org.pangrova.ai.api.model.AiModelCatalogDescriptor;
import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.ai.control.model.AiModelExecutionAdmission;
import org.pangrova.ai.control.model.AiModelRegistry;
import org.pangrova.ai.control.embedding.EmbeddingModelRegistry;
import org.pangrova.ai.control.exception.ModelNotFoundException;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.security.api.authorization.ModelAccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.scheduler.placement.WorkerCapabilityMatcher;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.protocol.v2.StageResourceGrant;

/**
 * Selects workers for task dispatch using load-based scheduling with optional
 * cache-affinity routing for data-local placement.
 */
public final class DefaultWorkerSelector implements WorkerSelector {

    private static final long MIN_TASK_MEMORY_BYTES = 64L * 1024 * 1024;
    private static final long MAX_GOVERNED_MEDIA_BYTES_PER_TASK = 64L * 1024 * 1024;

    private final WorkerManager workerManager;
    private final TaskScheduler taskScheduler;
    private final CacheAffinityAssigner cacheAffinityAssigner;
    private final SpillBudget spillBudget;
    private final EmbeddingModelRegistry embeddingModelRegistry;
    private final AiModelRegistry aiModelRegistry;
    private final ModelAccessControl modelAuthority;
    private final ToIntFunction<WorkerInfo> localPlacementLoad;
    private final Function<WorkerInfo, PreparedWorkerGrants> preparedGrants;
    private final Predicate<PreparedWorkerGrants.Attempt> retainedGrant;
    private final ClusterCapacity stageCapacity;

    /** Creates a selector without an embedding catalog; embedding execution is denied. */
    public DefaultWorkerSelector(WorkerManager workerManager,
                                 TaskScheduler taskScheduler,
                                 CacheAffinityAssigner cacheAffinityAssigner,
                                 SpillBudget spillBudget) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget, null);
    }

    /** Creates a selector backed by the control-plane embedding model catalog. */
    public DefaultWorkerSelector(
            WorkerManager workerManager,
            TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner,
            SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget,
                embeddingModelRegistry, worker -> 0, worker -> 0L);
    }

    /** Uses local task ownership to cover the gap between Worker heartbeats. */
    public DefaultWorkerSelector(
            WorkerManager workerManager,
            TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner,
            SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry,
            ToIntFunction<WorkerInfo> localPlacementLoad) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget,
                embeddingModelRegistry, null, localPlacementLoad, worker -> 0L);
    }

    private DefaultWorkerSelector(
            WorkerManager workerManager,
            TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner,
            SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry,
            AiModelRegistry aiModelRegistry,
            ToIntFunction<WorkerInfo> localPlacementLoad,
            ToLongFunction<WorkerInfo> preparedGrantBytes) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget,
                embeddingModelRegistry, aiModelRegistry, null, localPlacementLoad,
                aggregateOnly(preparedGrantBytes), ignored -> true, null);
    }

    /** Uses unentered bytes for sizing only; aggregate observations do not authorize capacity deferral. */
    public DefaultWorkerSelector(WorkerManager workerManager, TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner, SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry, ToIntFunction<WorkerInfo> localPlacementLoad,
            ToLongFunction<WorkerInfo> preparedGrantBytes) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget,
                embeddingModelRegistry, null, localPlacementLoad, preparedGrantBytes);
    }

    private static Function<WorkerInfo, PreparedWorkerGrants> aggregateOnly(ToLongFunction<WorkerInfo> bytes) {
        java.util.Objects.requireNonNull(bytes, "preparedGrantBytes");
        return worker -> new PreparedWorkerGrants(bytes.applyAsLong(worker), List.of());
    }

    /** Uses the original PREPARED attempt witness from the same locally owned grant observation. */
    public DefaultWorkerSelector(WorkerManager workerManager, TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner, SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry, ToIntFunction<WorkerInfo> localPlacementLoad,
            Function<WorkerInfo, PreparedWorkerGrants> preparedGrants,
            Predicate<PreparedWorkerGrants.Attempt> retainedGrant) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget,
                embeddingModelRegistry, null, null, localPlacementLoad, preparedGrants, retainedGrant, null);
    }

    /** Placement without local grant witnesses still requires the model authority. */
    public DefaultWorkerSelector(WorkerManager workerManager, TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner, SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry, ModelAccessControl modelAuthority) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget,
                embeddingModelRegistry, null, modelAuthority);
    }

    /** Placement without local grant witnesses uses both installed catalogs and the model authority. */
    public DefaultWorkerSelector(WorkerManager workerManager, TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner, SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry, AiModelRegistry aiModelRegistry,
            ModelAccessControl modelAuthority) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget,
                embeddingModelRegistry, aiModelRegistry, modelAuthority, worker -> 0,
                aggregateOnly(worker -> 0L), ignored -> true, null);
    }

    /** Requires the invoking principal to hold USAGE MODEL before a governed model is placed. */
    public DefaultWorkerSelector(WorkerManager workerManager, TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner, SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry, ModelAccessControl modelAuthority,
            ToIntFunction<WorkerInfo> localPlacementLoad,
            Function<WorkerInfo, PreparedWorkerGrants> preparedGrants,
            Predicate<PreparedWorkerGrants.Attempt> retainedGrant) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget,
                embeddingModelRegistry, null, modelAuthority, localPlacementLoad,
                preparedGrants, retainedGrant, null);
    }

    /** Requires both the exact catalogs and the invoking principal's model usage authority. */
    public DefaultWorkerSelector(WorkerManager workerManager, TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner, SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry, AiModelRegistry aiModelRegistry,
            ModelAccessControl modelAuthority,
            ToIntFunction<WorkerInfo> localPlacementLoad,
            Function<WorkerInfo, PreparedWorkerGrants> preparedGrants,
            Predicate<PreparedWorkerGrants.Attempt> retainedGrant) {
        this(workerManager, taskScheduler, cacheAffinityAssigner, spillBudget,
                embeddingModelRegistry, aiModelRegistry, modelAuthority, localPlacementLoad,
                preparedGrants, retainedGrant, null);
    }

    private DefaultWorkerSelector(
            WorkerManager workerManager,
            TaskScheduler taskScheduler,
            CacheAffinityAssigner cacheAffinityAssigner,
            SpillBudget spillBudget,
            EmbeddingModelRegistry embeddingModelRegistry,
            AiModelRegistry aiModelRegistry,
            ModelAccessControl modelAuthority,
            ToIntFunction<WorkerInfo> localPlacementLoad,
            Function<WorkerInfo, PreparedWorkerGrants> preparedGrants,
            Predicate<PreparedWorkerGrants.Attempt> retainedGrant,
            ClusterCapacity stageCapacity) {
        this.workerManager = workerManager;
        this.taskScheduler = taskScheduler;
        this.cacheAffinityAssigner = cacheAffinityAssigner;
        this.spillBudget = spillBudget;
        this.embeddingModelRegistry = embeddingModelRegistry;
        this.aiModelRegistry = aiModelRegistry;
        this.modelAuthority = modelAuthority;
        this.localPlacementLoad = java.util.Objects.requireNonNull(localPlacementLoad, "localPlacementLoad");
        this.preparedGrants = java.util.Objects.requireNonNull(preparedGrants, "preparedGrants");
        this.retainedGrant = java.util.Objects.requireNonNull(retainedGrant, "retainedGrant");
        this.stageCapacity = stageCapacity;
    }

    @Override
    public WorkerInfo select(String tenantId) {
        List<WorkerInfo> candidates = workerManager.getActiveWorkers();
        return taskScheduler.selectWorkerForTenant(MIN_TASK_MEMORY_BYTES, candidates, tenantId)
                .orElseThrow(NoAvailableWorkerException::new);
    }

    @Override
    public WorkerInfo selectMatching(String tenantId, java.util.function.Predicate<WorkerInfo> requirement) {
        var candidates = workerManager.getActiveWorkers().stream().filter(requirement).toList();
        return taskScheduler.selectWorkerForTenant(MIN_TASK_MEMORY_BYTES, candidates, tenantId)
                .orElseThrow(() -> new NoAvailableWorkerException(
                        "No eligible Worker advertises the required capability"));
    }

    @Override
    public WorkerSelector bindStagePlacement(String tenantId) {
        return new DefaultWorkerSelector(workerManager, taskScheduler.bindTenant(tenantId),
                cacheAffinityAssigner, spillBudget, embeddingModelRegistry, aiModelRegistry,
                modelAuthority, localPlacementLoad, preparedGrants, retainedGrant, measureCapacity());
    }

    @Override
    public int eligibleCdcWorkers(String tenantId, long fixedBytes) {
        long required = requiredCdcBytes(fixedBytes);
        return taskScheduler.eligibleWorkersForTenant(required, cdcCandidates(required), tenantId).size();
    }

    @Override
    public WorkerInfo selectForCdc(String tenantId, long fixedBytes) {
        long required = requiredCdcBytes(fixedBytes);
        return taskScheduler.selectWorkerForTenant(required, cdcCandidates(required), tenantId)
                .orElseThrow(() -> new NoAvailableWorkerException(
                        "No eligible CDC backend has room for the task reservation"));
    }

    private static long requiredCdcBytes(long fixedBytes) {
        if (fixedBytes < 0) throw new IllegalArgumentException("Negative CDC memory reservation");
        return Math.max(MIN_TASK_MEMORY_BYTES, fixedBytes);
    }

    private List<WorkerInfo> cdcCandidates(long required) {
        return workerManager.getActiveWorkers().stream()
                .filter(WorkerInfo::cdcIngestSupported)
                .filter(worker -> availableForCohort(worker, preparedGrants.apply(worker)) >= required)
                .toList();
    }

    @Override
    public int activeWorkerCount() {
        return schedulableWorkers().size();
    }

    @Override
    public int estimateMaximumTaskDrivers(int activeWorkers, int parallelism) {
        return taskCpuSlots(activeWorkers, parallelism, parallelism);
    }

    private static int taskCpuSlots(int workerCount, int parallelism, int totalParallelism) {
        return parallelism > 1 ? Math.max(2, workerCount * 4 / totalParallelism) : 2;
    }

    @Override
    public StageResourceGrant computeResourceLimit(
            int parallelism, int concurrentStages, WorkerInfo selectedWorker) {
        WorkerInfo target = requireCurrentTarget(selectedWorker);
        return resourceGrant(parallelism, concurrentStages, target.availableMemoryBytes());
    }

    @Override
    public StageResourceGrant computeCohortResourceLimit(int parallelism, int concurrentStages,
            WorkerInfo selectedWorker, int tasksOnWorker) {
        if (tasksOnWorker <= 0) throw new IllegalArgumentException("A cohort target must have tasks");
        var target = requireCurrentTarget(selectedWorker);
        var observed = preparedGrants.apply(target);
        long perTaskBudget = availableForCohort(target, observed) / tasksOnWorker;
        if (perTaskBudget < MIN_TASK_MEMORY_BYTES) {
            if (target.availableMemoryBytes() / tasksOnWorker >= MIN_TASK_MEMORY_BYTES) {
                throw CohortCapacityPendingException.revalidation(observed, retainedGrant);
            }
            throw new NoAvailableWorkerException("Complete cohort no longer fits Worker " + target.workerId());
        }
        return resourceGrant(parallelism, concurrentStages, perTaskBudget);
    }

    private WorkerInfo requireCurrentTarget(WorkerInfo selectedWorker) {
        java.util.Objects.requireNonNull(selectedWorker, "selectedWorker must not be null");
        WorkerInfo target = workerManager.getWorker(selectedWorker.workerId());
        if (target == null
                || !java.util.Objects.equals(target.workerExecutionIdentity(), selectedWorker.workerExecutionIdentity())
                || !taskScheduler.isEligible(MIN_TASK_MEMORY_BYTES, target, null)) {
            throw new NoAvailableWorkerException("Selected Worker incarnation is no longer schedulable: "
                    + selectedWorker.workerId());
        }
        return target;
    }

    private StageResourceGrant resourceGrant(int parallelism, int concurrentStages, long targetBudget) {
        ClusterCapacity capacity = stageCapacity != null ? stageCapacity : measureCapacity();
        int totalParallelism = Math.max(parallelism * concurrentStages, 1);
        long perTaskMemory = Math.min(targetBudget,
                Math.max(capacity.availableMemoryBytes() / totalParallelism, MIN_TASK_MEMORY_BYTES));
        int perTaskThreads = taskCpuSlots(capacity.workers(), parallelism, totalParallelism);
        return TaskMemoryGrant.serializedOutput(perTaskMemory)
                .setGrantId("unbound-stage-grant")
                .setCpuSlots(perTaskThreads)
                .setSpillBytes(spillBudget.maxSpillBytes())
                .setObjectStoreReadBytes(perTaskMemory)
                .setObjectStoreWriteBytes(spillBudget.maxSpillBytes())
                .setMediaBytes(Math.min(perTaskMemory, MAX_GOVERNED_MEDIA_BYTES_PER_TASK))
                .build();
    }

    @Override
    public WorkerInfo requireLocalWorker(String tenantId, WorkerInfo original,
            List<org.pangrova.protocol.v2.OperatorBinding> bindings) {
        return taskScheduler.eligibleWorkersForTenant(MIN_TASK_MEMORY_BYTES, workerManager.getActiveWorkers(), tenantId)
                .stream().filter(current -> current.workerId().equals(original.workerId())
                        && original.workerExecutionIdentity() != null
                        && original.workerExecutionIdentity().equals(current.workerExecutionIdentity())
                        && WorkerCapabilityMatcher.supports(current.capabilityInventory(), bindings))
                .findFirst().orElseThrow(() -> new NoAvailableWorkerException(
                        "Local shuffle's original Worker incarnation cannot execute this task"));
    }

    private ClusterCapacity measureCapacity() {
        var workers = schedulableWorkers();
        long availableMemory = 0;
        for (var worker : workers) {
            availableMemory += worker.availableMemoryBytes();
        }
        return new ClusterCapacity(workers.size(), availableMemory);
    }

    private record ClusterCapacity(int workers, long availableMemoryBytes) {}

    private List<WorkerInfo> schedulableWorkers() {
        return taskScheduler.eligibleWorkers(
                MIN_TASK_MEMORY_BYTES, workerManager.getActiveWorkers(), null);
    }

    @Override
    public WorkerInfo selectWithCacheAffinity(String tenantId, List<String> splitFilePaths) {
        CacheAffinityAssigner assigner = cacheAffinityAssigner;
        if (assigner == null || !assigner.hasWorkers() || splitFilePaths.isEmpty()) {
            return select(tenantId);
        }
        List<WorkerInfo> active = taskScheduler.eligibleWorkersForTenant(
                MIN_TASK_MEMORY_BYTES,
                workerManager.getActiveWorkers(),
                tenantId);
        if (active.isEmpty()) {
            throw new NoAvailableWorkerException();
        }

        // F-CHAIN-CACHE-02: prefer workers whose CacheCatalogSummary
        // (recently-accessed file paths reported via heartbeat) covers the
        // requested split file paths. Real cache-hit signal, not just hash
        // affinity. Falls back to consistent-hash placement when no worker
        // has the files cached yet (initial load / cold cache).
        WorkerInfo cacheHit = selectByCachedFiles(active, splitFilePaths);
        if (cacheHit != null) {
            return cacheHit;
        }

        WorkerInfo preferred = findPreferred(
                active, assigner.preferredWorkers(splitFilePaths, 3));
        if (preferred != null) {
            return preferred;
        }
        return taskScheduler.selectWorker(MIN_TASK_MEMORY_BYTES, active)
                .orElseThrow(NoAvailableWorkerException::new);
    }

    private static WorkerInfo findPreferred(
            List<WorkerInfo> active, List<String> preferredWorkerIds) {
        for (String preferredId : preferredWorkerIds) {
            for (WorkerInfo worker : active) {
                if (worker.workerId().equals(preferredId)) {
                    return worker;
                }
            }
        }
        return null;
    }

    @Override
    public WorkerInfo selectForBindings(
            String tenantId,
            List<String> splitFilePaths,
            List<org.pangrova.protocol.v2.OperatorBinding> bindings) {
        if (bindings == null || bindings.isEmpty()) {
            return selectWithCacheAffinity(
                    tenantId, splitFilePaths == null ? List.of() : splitFilePaths);
        }
        var active = taskScheduler.eligibleWorkersForTenant(
                MIN_TASK_MEMORY_BYTES, workerManager.getActiveWorkers(), tenantId);
        return selectBoundWorker(active, splitFilePaths, bindings);
    }

    private WorkerInfo selectBoundWorker(List<WorkerInfo> candidates, List<String> splitFilePaths,
            List<OperatorBinding> bindings) {
        List<WorkerInfo> capable = candidates.stream()
                .filter(worker -> WorkerCapabilityMatcher.supports(worker.capabilityInventory(), bindings))
                .toList();
        if (capable.isEmpty()) {
            throw new NoAvailableWorkerException(
                    "No active worker provides every exact typed capability, "
                            + "artifact format and model required by the task");
        }
        List<String> paths = splitFilePaths == null ? List.of() : splitFilePaths;
        WorkerInfo cacheHit = selectByCachedFiles(capable, paths);
        if (cacheHit != null) {
            return cacheHit;
        }
        return taskScheduler.selectWorker(MIN_TASK_MEMORY_BYTES, capable)
                .orElseThrow(() -> new NoAvailableWorkerException(
                        "Exact-capability workers have insufficient available resources"));
    }

    @Override
    public WorkerInfo selectScanWorker(String tenantId, List<String> paths, List<OperatorBinding> bindings,
            long scanWork,
            Map<WorkerExecutionIdentity, Double> windowWork) {
        var candidates = taskScheduler.eligibleWorkersForTenant(
                MIN_TASK_MEMORY_BYTES, workerManager.getActiveWorkers(), tenantId);
        return selectScanWorker(candidates, paths, bindings, scanWork, windowWork);
    }

    @Override
    public WorkerInfo selectCohortWorker(String tenantId, List<String> paths, List<OperatorBinding> bindings,
            long work, Map<WorkerExecutionIdentity, Double> windowWork,
            Map<WorkerExecutionIdentity, Integer> assignedTasks) {
        return selectMatchingCohortWorker(tenantId, paths, bindings, work, windowWork, assignedTasks, worker -> true);
    }

    @Override
    public WorkerInfo selectMatchingScanWorker(String tenantId, List<String> paths,
            List<OperatorBinding> bindings, long work, Map<WorkerExecutionIdentity, Double> windowWork,
            Predicate<WorkerInfo> requirement) {
        var candidates = taskScheduler.eligibleWorkersForTenant(
                MIN_TASK_MEMORY_BYTES, workerManager.getActiveWorkers(), tenantId).stream()
                .filter(requirement).toList();
        return selectScanWorker(candidates, paths, bindings, work, windowWork);
    }

    @Override
    public WorkerInfo selectMatchingCohortWorker(String tenantId, List<String> paths,
            List<OperatorBinding> bindings, long work, Map<WorkerExecutionIdentity, Double> windowWork,
            Map<WorkerExecutionIdentity, Integer> assignedTasks, Predicate<WorkerInfo> requirement) {
        var eligible = taskScheduler.eligibleWorkersForTenant(
                MIN_TASK_MEMORY_BYTES, workerManager.getActiveWorkers(), tenantId).stream()
                .filter(requirement).toList();
        var measured = eligible.stream().map(worker -> new CohortCapacity(worker, preparedGrants.apply(worker)))
                .toList();
        var candidates = measured.stream()
                .filter(candidate -> hasCohortSlot(candidate.worker(), candidate.available(), assignedTasks))
                .map(CohortCapacity::worker).toList();
        // Only defer when the immutable tenant scope, exact capabilities and cohort assignment
        // could fit the current authoritative heartbeat without known unentered local grants.
        if (candidates.stream().noneMatch(worker -> supportsBindings(worker, bindings))) {
            var blockers = measured.stream().filter(candidate -> supportsBindings(candidate.worker(), bindings)
                    && hasCohortSlot(candidate.worker(), candidate.worker().availableMemoryBytes(), assignedTasks)
                    && !hasCohortSlot(candidate.worker(), candidate.available(), assignedTasks))
                    .map(CohortCapacity::prepared).toList();
            if (!blockers.isEmpty()) {
                long potentialSlots = eligible.stream().filter(worker -> supportsBindings(worker, bindings))
                        .mapToLong(worker -> Math.min(Integer.MAX_VALUE,
                                worker.availableMemoryBytes() / MIN_TASK_MEMORY_BYTES))
                        .sum();
                throw CohortCapacityPendingException.selection(potentialSlots, blockers, retainedGrant);
            }
        }
        // Zero-source-work tasks (for example, exchange consumers) still occupy a
        // real Worker slot. Rank only the already admitted cohort candidates by
        // exact local/heartbeat load plus this cohort's unissued assignments.
        // Do not let the rank bypass capacity, and retain ordinary tie policy.
        if (work <= 0) {
            var leastLoaded = WorkerPlacementWork.leastLoadedCohort(
                    candidates, bindings, assignedTasks, localPlacementLoad);
            if (bindings == null || bindings.isEmpty()) {
                return taskScheduler.selectWorker(MIN_TASK_MEMORY_BYTES, leastLoaded)
                        .orElseThrow(NoAvailableWorkerException::new);
            }
            return selectBoundWorker(leastLoaded, List.of(), bindings);
        }
        return selectScanWorker(candidates, paths, bindings, work, windowWork);
    }

    private static boolean hasCohortSlot(WorkerInfo worker, long available,
            Map<WorkerExecutionIdentity, Integer> assignedTasks) {
        return available / MIN_TASK_MEMORY_BYTES
                > assignedTasks.getOrDefault(worker.workerExecutionIdentity(), 0);
    }

    private static boolean supportsBindings(WorkerInfo worker, List<OperatorBinding> bindings) {
        return bindings == null || bindings.isEmpty()
                || WorkerCapabilityMatcher.supports(worker.capabilityInventory(), bindings);
    }

    private record CohortCapacity(WorkerInfo worker, PreparedWorkerGrants prepared) {
        long available() { return availableForCohort(worker, prepared); }
    }

    private static long availableForCohort(WorkerInfo worker, PreparedWorkerGrants prepared) {
        return Math.max(0, worker.availableMemoryBytes() - Math.min(worker.availableMemoryBytes(), prepared.bytes()));
    }

    private WorkerInfo selectScanWorker(List<WorkerInfo> candidates, List<String> paths,
            List<OperatorBinding> bindings, long scanWork,
            Map<WorkerExecutionIdentity, Double> windowWork) {
        var leastLoaded = WorkerPlacementWork.leastLoaded(
                candidates, bindings, scanWork, windowWork, localPlacementLoad);
        if (leastLoaded.isEmpty()) throw new NoAvailableWorkerException();

        if (!paths.isEmpty()) {
            WorkerInfo cacheHit = selectByCachedFiles(leastLoaded, paths);
            if (cacheHit != null) return cacheHit;
            if (bindings.isEmpty() && cacheAffinityAssigner != null && cacheAffinityAssigner.hasWorkers()) {
                WorkerInfo preferred = findPreferred(leastLoaded, cacheAffinityAssigner.preferredWorkers(paths, 3));
                if (preferred != null) return preferred;
            }
        }
        return taskScheduler.selectWorker(MIN_TASK_MEMORY_BYTES, leastLoaded)
                .orElseThrow(NoAvailableWorkerException::new);
    }

    /**
     * Catalog failures are reported apart from worker absence: retrying a dispatch cannot fix an
     * unregistered model or an unwired catalog, and callers treat {@link NoAvailableWorkerException}
     * as a transient topology condition.
     */
    @Override
    public org.pangrova.protocol.v2.ModelAvailability resolveExactModel(
            String modelName,
            org.pangrova.protocol.v2.CapabilityRef capability,
            org.pangrova.security.api.identity.UserIdentity user) {
        requireModelUsage(user, modelName);
        if (EmbeddingModelExecutionAdmission.isEmbeddingCapability(capability)) {
            if (embeddingModelRegistry == null) {
                throw new PangrovaException(PangrovaErrorCode.AI_EMBEDDING_CATALOG_UNAVAILABLE,
                        "Embedding model catalog is not configured; governed model invocation is denied");
            }
            org.pangrova.ai.api.embedding.EmbeddingModelDescriptor descriptor =
                    embeddingModelRegistry.find(modelName, user)
                            .orElseThrow(() -> new ModelNotFoundException(modelName));
            org.pangrova.protocol.v2.ModelAvailability availability = resolveWorkerModel(
                    modelName, capability);
            EmbeddingModelExecutionAdmission.requireCompatible(descriptor, availability);
            return availability;
        }
        if (AiModelExecutionAdmission.isGenerationCapability(capability)) {
            AiModelCatalogDescriptor descriptor = null;
            if (aiModelRegistry != null) {
                descriptor = aiModelRegistry.find(modelName, user)
                        .orElseThrow(() -> new ModelNotFoundException(modelName));
                AiModelKind expected = AiModelExecutionAdmission.kindFor(capability);
                if (descriptor.kind() != expected) {
                    throw new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                            "AI model '" + modelName + "' is registered as " + descriptor.kind()
                                    + " and cannot serve " + capability.getCapabilityId());
                }
            }
            org.pangrova.protocol.v2.ModelAvailability availability = resolveWorkerModel(
                    modelName, capability);
            if (descriptor != null) {
                AiModelExecutionAdmission.requireCompatible(descriptor, availability);
            }
            return availability;
        }
        return resolveWorkerModel(modelName, capability);
    }

    private org.pangrova.protocol.v2.ModelAvailability resolveWorkerModel(
            String modelName, org.pangrova.protocol.v2.CapabilityRef capability) {
        return ExactModelResolver.resolve(
                workerManager.getActiveWorkers().stream()
                        .map(org.pangrova.coordinator.worker.WorkerInfo::capabilityInventory).toList(),
                modelName, capability);
    }

    /**
     * Every governed AI capability is advertised by Native with the model-usage
     * privilege, so the invoking principal must hold it before a deployment is
     * resolved. A selector without a model authority cannot invoke models.
     */
    private void requireModelUsage(org.pangrova.security.api.identity.UserIdentity user, String modelName) {
        if (modelAuthority == null) {
            throw new AccessDeniedException(
                    "No model access control is configured; governed model invocation is denied");
        }
        if (user == null) {
            throw new AccessDeniedException("Anonymous access to a governed model is not allowed");
        }
        modelAuthority.checkCanUseModel(user, modelName);
    }

    /**
     * F-CHAIN-CACHE-02: Selects the active worker whose
     * {@link org.pangrova.coordination.api.heartbeat.CacheCatalogSummary#cachedFilePaths()}
     * (reported via heartbeat) covers the most of the requested file paths.
     * Membership is evaluated per-candidate (no constant locality term that
     * cancels out), so the score actually differentiates workers. Returns
     * {@code null} when no worker has any of the requested files cached.
     */
    private static WorkerInfo selectByCachedFiles(List<WorkerInfo> active, List<String> filePaths) {
        WorkerInfo best = null;
        int bestHits = 0;
        for (WorkerInfo w : active) {
            if (w.cacheSummary() == null || w.cacheSummary().isEmpty()) {
                continue;
            }
            int hits = 0;
            for (String path : filePaths) {
                if (w.cacheSummary().mightContain(path)) {
                    hits++;
                }
            }
            if (hits > bestHits) {
                bestHits = hits;
                best = w;
            }
        }
        return best;
    }

    @Override
    public WorkerInfo selectExcluding(String tenantId, String excludeWorkerId) {
        List<WorkerInfo> candidates = workerManager.getActiveWorkers();
        if (excludeWorkerId != null) {
            candidates = candidates.stream()
                    .filter(w -> !w.workerId().equals(excludeWorkerId))
                    .toList();
        }
        return taskScheduler.selectWorkerForTenant(MIN_TASK_MEMORY_BYTES, candidates, tenantId)
                .orElseThrow(NoAvailableWorkerException::new);
    }
}
