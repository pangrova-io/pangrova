package org.pangrova.connector.iceberg;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.iceberg.write.IcebergCompactionGroupCodec;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionStageReadBudget;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/** Explicit original retained stage resources; never an implicit deployment or remote authority. */
@Internal
public final class IcebergCompactionWorkerResources implements CompactionWorkerResources {
    private final SourceCatalogDeclaration declaration;
    private final String tenant;
    private final Map<String, String> resolved;
    private final IcebergCompactionAdmission.WorkerAccess stageAccess;
    private final Path drafts;
    private final IcebergReservedFileIO.Limits limits;
    private final Optional<NativeSortBudget> nativeSort;
    private final boolean deleteAware;

    /** The already qualified host supplies the same original catalog and bounded stage resources. */
    public IcebergCompactionWorkerResources(SourceCatalogDeclaration declaration, String tenant,
            Map<String, String> resolved, IcebergCompactionAdmission.WorkerAccess stageAccess, Path drafts,
            IcebergReservedFileIO.Limits limits) {
        this(declaration, tenant, resolved, stageAccess, drafts, limits, Optional.empty());
    }

    /** Explicit same-host Native sorter; the original default remains SDK-only ordinary compaction. */
    public IcebergCompactionWorkerResources(SourceCatalogDeclaration declaration, String tenant,
            Map<String, String> resolved, IcebergCompactionAdmission.WorkerAccess stageAccess, Path drafts,
            IcebergReservedFileIO.Limits limits, Optional<NativeSortBudget> nativeSort) {
        this(declaration, tenant, resolved, stageAccess, drafts, limits, nativeSort, false);
    }

    /** The original host installs exactly one physical role; no role confers an additional grant. */
    public IcebergCompactionWorkerResources(SourceCatalogDeclaration declaration, String tenant,
            Map<String, String> resolved, IcebergCompactionAdmission.WorkerAccess stageAccess, Path drafts,
            IcebergReservedFileIO.Limits limits, Optional<NativeSortBudget> nativeSort, boolean deleteAware) {
        this.nativeSort = Objects.requireNonNull(nativeSort);
        this.deleteAware = deleteAware;
        if (deleteAware && nativeSort.isPresent()) {
            throw new IllegalArgumentException("Iceberg delete-aware and Native sort roles are independent");
        }
        if (nativeSort.isPresent() && limits.spoolBytes() > nativeSort.orElseThrow().sdkSpoolBytes()) {
            throw new IllegalArgumentException("Iceberg SDK drafts exceed the original Native sort spool allocation");
        }
        this.declaration = Objects.requireNonNull(declaration);
        this.tenant = Objects.requireNonNull(tenant);
        this.resolved = Map.copyOf(resolved);
        this.stageAccess = Objects.requireNonNull(stageAccess);
        this.drafts = Objects.requireNonNull(drafts);
        this.limits = Objects.requireNonNull(limits);
        if (!"iceberg".equals(declaration.provider()) || tenant.isBlank()
                || !drafts.isAbsolute() || !Files.isDirectory(drafts)) {
            throw new IllegalArgumentException("Original Iceberg Worker requires its exact bounded stage owner");
        }
    }

    /** Recognition only; actual V249 recorded parent/metadata/group and V306 rechecks happen during open. */
    @Override
    public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
        return supports(declaration, tenant, request, work, limits.spoolBytes(), limits.windowBytes(),
                limits.readStreams(), nativeSort, deleteAware);
    }

    static boolean supports(SourceCatalogDeclaration declaration, String tenant, TaskRequest request,
            CompactionStageCodec.Work work, long spoolBytes, int windowBytes, int readStreams,
            Optional<NativeSortBudget> nativeSort) {
        return supports(declaration, tenant, request, work, spoolBytes, windowBytes, readStreams, nativeSort, false);
    }

    static boolean supports(SourceCatalogDeclaration declaration, String tenant, TaskRequest request,
            CompactionStageCodec.Work work, long spoolBytes, int windowBytes, int readStreams,
            Optional<NativeSortBudget> nativeSort, boolean deleteAware) {
        try {
            CanonicalTaskRequests.validateForAdmission(request);
            if (!CompactionStageCodec.decodeTask(request).equals(work)
                    || !tenant.equals(request.getSecurity().getTenantId())) return false;
            var original = CompactionStageRequest.admitted(request);
            original.requireDeployment(declaration);
            var attempt = work.attempt();
            var plan = attempt.plan();
            if (!"ICEBERG".equals(plan.table().format())
                    || !matchesGroup(attempt.group(), nativeSort.isPresent(), deleteAware)
                    || !fitsGrant(request, attempt, spoolBytes, windowBytes, readStreams, nativeSort, deleteAware)) {
                return false;
            }
            IcebergReservedWritePlan.location(declaration, plan.table().location());
            return declaration.allowedTenants().isEmpty() || declaration.allowedTenants().contains(tenant);
        } catch (IllegalArgumentException | IllegalStateException | ArithmeticException unsupported) {
            return false;
        }
    }

    private static boolean matchesGroup(org.pangrova.connector.api.compaction.CompactionPlan.Group group,
            boolean nativeSort, boolean deleteAware) {
        if (nativeSort) return !deleteAware && IcebergCompactionGroupCodec.isSortedReference(group);
        return deleteAware ? IcebergCompactionAdmission.isDeleteAwareReference(group)
                : IcebergCompactionGroupCodec.isOrdinaryReference(group);
    }

    private static boolean fitsGrant(TaskRequest request, CompactionStage.Attempt attempt, long spoolBytes,
            int windowBytes, int readStreams, Optional<NativeSortBudget> nativeSort, boolean deleteAware) {
        var budget = attempt.plan().budget();
        var grant = request.getResourceGrant();
        if (nativeSort.isPresent() != grant.hasCompactionNativeSort()
                || nativeSort.isPresent() && !nativeSort.orElseThrow().equals(NativeSortBudget.original(grant))) {
            return false;
        }
        long output = budget.maxOutputBytesPerGroup();
        long input = attempt.group().inputBytes();
        long read = grant.getObjectStoreReadBytes();
        long effectiveSpool = IcebergReservedFileIO.Limits.boundedSpool(spoolBytes, grant.getSpillBytes());
        if (deleteAware) {
            IcebergRetainedCompactionStage.requireDeleteHeapReservation(
                    request, attempt.group().workingSetBytes(), windowBytes, readStreams, 0);
        }
        return budget.maxOutputFilesPerGroup() >= 2 && output <= effectiveSpool
                && output <= grant.getObjectStoreWriteBytes()
                && input <= read && output <= read - input
                && attempt.group().workingSetBytes() <= grant.getJvmHeapBytes()
                && (long) windowBytes * readStreams <= grant.getJvmHeapBytes();
    }

    @Override
    public Lease open(TaskRequest request, CompactionStageCodec.Work work) {
        if (!supports(request, work)) throw new IllegalArgumentException("Original Iceberg stage differs");
        var stopped = new AtomicBoolean();
        Runnable active = () -> requireActive(request, stopped);
        active.run();
        var original = CompactionStageRequest.admitted(request);
        var source = stageAccess.openIssuedStage(original);
        var stageReads = new CompactionStageReadBudget(source.metadata().bytes());
        if (!declaration.equals(source.declaration())
                || !stageReads.coveredBy(work.attempt(), request.getResourceGrant().getObjectStoreReadBytes())) {
            throw new IllegalStateException("Iceberg stage metadata exceeds its actual declared resource grant");
        }
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(declaration,
                source.original().admission().parent().plan().scope(), resolved);
        var taskLimits = limits.forGrant(request.getResourceGrant().getSpillBytes());
        var physical = nativeSort.isPresent()
                ? IcebergRetainedCompactionStage.openSorted(request, source,
                        () -> ObjectStoreProviders.openExplicit(profile), drafts, taskLimits, active)
                : deleteAware ? IcebergRetainedCompactionStage.openDeleteAware(request, source,
                        () -> ObjectStoreProviders.openExplicit(profile), drafts, taskLimits, active)
                : IcebergRetainedCompactionStage.openOrdinary(request, source,
                        () -> ObjectStoreProviders.openExplicit(profile), drafts, taskLimits, active);
        return new StageLease(request, source, physical, stopped, nativeSort);
    }

    private static void requireActive(TaskRequest request, AtomicBoolean stopped) {
        if (stopped.get() || Thread.currentThread().isInterrupted()
                || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original Iceberg Worker stage is no longer active");
        }
    }

    private static final class StageLease implements Lease {
        private final TaskRequest request;
        private final IcebergCompactionAdmission.StageSource source;
        private final IcebergRetainedCompactionStage physical;
        private final AtomicBoolean stopped;
        private final Optional<NativeSortBudget> nativeSort;

        private StageLease(TaskRequest request, IcebergCompactionAdmission.StageSource source,
                IcebergRetainedCompactionStage physical, AtomicBoolean stopped, Optional<NativeSortBudget> nativeSort) {
            this.request = request;
            this.source = source;
            this.physical = physical;
            this.stopped = stopped;
            this.nativeSort = nativeSort;
        }

        @Override public void requireActive() {
            IcebergCompactionWorkerResources.requireActive(request, stopped);
            source.requireActive().run();
        }

        @Override public Optional<NativeSortBudget> nativeSortBudget() {
            return nativeSort;
        }

        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            if (nativeSort.isPresent()) throw new IllegalStateException("Iceberg sorted stage requires Native");
            return execute(attempt, requireActive, null);
        }

        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive,
                NativeSortResources resources) {
            if (nativeSort.isEmpty() || !nativeSort.orElseThrow().equals(resources.budget())) {
                throw new IllegalArgumentException("Iceberg Native sort owner differs from the original allocation");
            }
            return execute(attempt, requireActive, resources);
        }

        private CompactionStage.Receipt execute(CompactionStage.Attempt attempt, Runnable requireActive,
                NativeSortResources resources) {
            if (!source.request().attempt().equals(attempt)) {
                throw new IllegalArgumentException("Iceberg Worker received a different original stage attempt");
            }
            requireActive();
            Runnable checkpoint = () -> {
                requireActive.run();
                IcebergCompactionWorkerResources.requireActive(request, stopped);
            };
            return resources == null ? physical.execute(checkpoint) : physical.execute(checkpoint, resources);
        }

        @Override public void cancel() {
            stopped.set(true);
            physical.cancel();
        }

        @Override public void close() {
            stopped.set(true);
            physical.close();
        }
    }
}
