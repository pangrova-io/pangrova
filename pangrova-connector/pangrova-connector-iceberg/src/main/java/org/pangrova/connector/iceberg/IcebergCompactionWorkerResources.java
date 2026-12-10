package org.pangrova.connector.iceberg;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.iceberg.write.IcebergCompactionGroupCodec;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.task.CanonicalTaskRequests;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/** Explicit original ordinary retained stage resources; never an implicit deployment or remote authority. */
@Internal
public final class IcebergCompactionWorkerResources implements CompactionWorkerResources {
    private final SourceCatalogDeclaration declaration;
    private final String tenant;
    private final Map<String, String> resolved;
    private final IcebergCompactionAdmission.Provider authority;
    private final Path drafts;
    private final IcebergReservedFileIO.Limits limits;

    /** The already qualified host supplies the same original catalog and bounded stage resources. */
    public IcebergCompactionWorkerResources(SourceCatalogDeclaration declaration, String tenant,
            Map<String, String> resolved, IcebergCompactionAdmission.Provider authority, Path drafts,
            IcebergReservedFileIO.Limits limits) {
        this.declaration = Objects.requireNonNull(declaration);
        this.tenant = Objects.requireNonNull(tenant);
        this.resolved = Map.copyOf(resolved);
        this.authority = Objects.requireNonNull(authority);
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
        try {
            CanonicalTaskRequests.validateForAdmission(request);
            if (!CompactionStageCodec.decodeTask(request).equals(work)
                    || !tenant.equals(request.getSecurity().getTenantId())) return false;
            var original = CompactionStageRequest.admitted(request);
            original.requireDeployment(declaration);
            var attempt = work.attempt();
            var plan = attempt.plan();
            if (!"ICEBERG".equals(plan.table().format())
                    || !IcebergCompactionGroupCodec.isOrdinaryReference(attempt.group())
                    || !fitsGrant(request, attempt)) return false;
            IcebergReservedWritePlan.location(declaration, plan.table().location());
            return declaration.allowedTenants().isEmpty() || declaration.allowedTenants().contains(tenant);
        } catch (IllegalArgumentException | IllegalStateException unsupported) {
            return false;
        }
    }

    private boolean fitsGrant(TaskRequest request, CompactionStage.Attempt attempt) {
        var budget = attempt.plan().budget();
        var grant = request.getResourceGrant();
        long output = budget.maxOutputBytesPerGroup();
        long input = attempt.group().inputBytes();
        long read = grant.getObjectStoreReadBytes();
        return budget.maxOutputFilesPerGroup() >= 2 && output <= limits.spoolBytes()
                && limits.spoolBytes() <= grant.getSpillBytes() && output <= grant.getObjectStoreWriteBytes()
                && input <= read && output <= read - input
                && attempt.group().workingSetBytes() <= grant.getJvmHeapBytes()
                && (long) limits.windowBytes() * limits.readStreams() <= grant.getJvmHeapBytes();
    }

    @Override
    public Lease open(TaskRequest request, CompactionStageCodec.Work work) {
        if (!supports(request, work)) throw new IllegalArgumentException("Original ordinary Iceberg stage differs");
        var stopped = new AtomicBoolean();
        Runnable active = () -> requireActive(request, stopped);
        active.run();
        var original = CompactionStageRequest.admitted(request);
        var source = authority.openIcebergCompactionStage(original);
        long available = request.getResourceGrant().getObjectStoreReadBytes() - work.attempt().group().inputBytes()
                - work.attempt().plan().budget().maxOutputBytesPerGroup();
        if (!declaration.equals(source.declaration()) || source.metadata().bytes() > available) {
            throw new IllegalStateException("Iceberg stage metadata exceeds its actual declared resource grant");
        }
        var profile = IcebergReservedWritePlan.resolvedCompactionProfile(declaration,
                source.original().admission().parent().plan().scope(), resolved);
        var physical = IcebergRetainedCompactionStage.openOrdinary(request, source,
                () -> ObjectStoreProviders.openExplicit(profile), drafts, limits, active);
        return new StageLease(request, source, physical, stopped);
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

        private StageLease(TaskRequest request, IcebergCompactionAdmission.StageSource source,
                IcebergRetainedCompactionStage physical, AtomicBoolean stopped) {
            this.request = request;
            this.source = source;
            this.physical = physical;
            this.stopped = stopped;
        }

        @Override public void requireActive() {
            IcebergCompactionWorkerResources.requireActive(request, stopped);
            source.requireActive().run();
        }

        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            if (!source.request().attempt().equals(attempt)) {
                throw new IllegalArgumentException("Iceberg Worker received a different original stage attempt");
            }
            requireActive();
            return physical.execute(() -> {
                requireActive.run();
                IcebergCompactionWorkerResources.requireActive(request, stopped);
            });
        }

        @Override public void cancel() { stopped.set(true); }

        @Override public void close() {
            stopped.set(true);
            physical.close();
        }
    }
}
