package org.pangrova.connector.lance.compaction;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.lance.LanceCompactionTableState;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.NativeLanceRewriteLease;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/** Original ordinary SDK maintenance resources. This class has no provider credentials, publication or dispatch. */
@Internal
public final class LanceSdkCompactionCatalogFormat implements LanceCompactionCatalogFormat {
    @Override public LanceCompactionAuthority.StageSource openPlanningSource(SourceCatalogDeclaration declaration,
            CompactionPlanningRequest request, PlanningAccess original) {
        if (!"lance".equals(declaration.provider()) || !request.matchesDeployment(declaration)
                || (!declaration.allowedTenants().isEmpty() && !declaration.allowedTenants().contains(request.tenant()))
                || !supportsOriginalStorage(declaration, request.table().location())) {
            throw new IllegalArgumentException("Original ordinary Lance metadata planning is unavailable");
        }
        return Objects.requireNonNull(original.open(request));
    }

    @Override public SourceTableState finalizationReplacement(LanceCompactionAuthority.Admission admission,
            LanceCompactionVerifiedClosure.Observed observed) {
        return LanceCompactionTableState.replacement(admission, observed);
    }

    @Override public boolean supportsWorkerCompaction(SourceCatalogDeclaration declaration, TaskRequest request,
            CompactionStageCodec.Work work, long spoolLimit) {
        try {
            CanonicalTaskRequests.validateForAdmission(request);
            String tenant = request.getSecurity().getTenantId();
            var attempt = work.attempt();
            var plan = attempt.plan();
            var profile = LanceOrdinaryRewriteGroup.fromRecordedAttempt(attempt).profile();
            return CompactionStageCodec.decodeTask(request).equals(work)
                    && matchesDeployment(declaration, work, tenant)
                    && "LANCE".equals(plan.table().format())
                    && supportsOriginalStorage(declaration, plan.table().location())
                    && !request.getSecurity().getPrincipal().isBlank()
                    && fitsGrant(request, attempt, profile, spoolLimit);
        } catch (IllegalArgumentException | IllegalStateException absent) {
            return false;
        }
    }

    private static boolean matchesDeployment(SourceCatalogDeclaration declaration, CompactionStageCodec.Work work,
            String tenant) {
        var catalog = work.catalog();
        return "lance".equals(declaration.provider()) && declaration.provider().equals(catalog.getConnectorProvider())
                && declaration.deployment().catalog().equals(catalog.getCatalogName())
                && declaration.deployment().incarnation().equals(catalog.getCatalogIncarnationId())
                && declaration.deployment().revision() == catalog.getCatalogRevision()
                && CatalogDeploymentFingerprint.checksum(declaration).equals(catalog.getConfigurationFingerprint())
                && !tenant.isBlank() && (declaration.allowedTenants().isEmpty()
                        || declaration.allowedTenants().contains(tenant));
    }

    private static boolean supportsOriginalStorage(SourceCatalogDeclaration declaration, String tableLocation) {
        return LanceCompactionStorageRoute.originalVersionedRoute(declaration.properties().get("warehouse"),
                tableLocation);
    }

    private static boolean fitsGrant(TaskRequest request, CompactionStage.Attempt attempt,
            LanceOrdinaryRewriteGroup.Profile profile, long spoolLimit) {
        var grant = request.getResourceGrant();
        long output = attempt.plan().budget().maxOutputBytesPerGroup();
        return output <= spoolLimit && output <= grant.getSpillBytes() && output <= grant.getObjectStoreWriteBytes()
                && grant.getObjectStoreReadBytes() >= attempt.group().inputBytes()
                && output <= grant.getObjectStoreReadBytes() - attempt.group().inputBytes()
                && profile.nativeBytes() <= grant.getNativeMemoryBytes();
    }

    @Override public CompactionWorkerResources workerCompactionResources(SourceCatalogDeclaration declaration,
            String tenant, Map<String, String> resolvedCatalog, WorkerAccess original,
            Path drafts, long fileLimit, long spoolLimit) {
        // Existing explicit host selects this service and resolves its declaration. Connector does not receive
        // or construct a second Native/provider owner or act on these raw settings.
        Objects.requireNonNull(resolvedCatalog);
        Objects.requireNonNull(original);
        if (tenant == null || tenant.isBlank()
                || !drafts.isAbsolute() || !Files.isDirectory(drafts) || fileLimit <= 0 || spoolLimit < fileLimit) {
            throw new IllegalArgumentException("Original Lance maintenance authority is not installed");
        }
        return new Resources(declaration, tenant, original, spoolLimit);
    }

    private final class Resources implements CompactionWorkerResources {
        private final SourceCatalogDeclaration declaration;
        private final String tenant;
        private final WorkerAccess original;
        private final long spoolLimit;

        private Resources(SourceCatalogDeclaration declaration, String tenant, WorkerAccess original,
                long spoolLimit) {
            this.declaration = declaration;
            this.tenant = tenant;
            this.original = original;
            this.spoolLimit = spoolLimit;
        }

        @Override public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
            return tenant.equals(request.getSecurity().getTenantId())
                    && supportsWorkerCompaction(declaration, request, work, spoolLimit);
        }

        @Override public Lease open(TaskRequest request, CompactionStageCodec.Work work) {
            if (!supports(request, work)) throw new IllegalArgumentException("Original Lance maintenance differs");
            var stageRequest = CompactionStageRequest.admitted(request);
            var opened = Objects.requireNonNull(original.open(stageRequest));
            var group = opened.source().btreeContributor().isPresent()
                    ? LanceOrdinaryRewriteGroup.fromRecordedAttempt(work.attempt())
                    : LanceOrdinaryRewriteGroup.fromAttempt(work.attempt());
            group.requireOriginal(opened.source(), work.attempt(), request.getResourceGrant());
            return new StageLease(work.attempt(), opened, group.profile().nativeBytes());
        }
    }

    private static final class StageLease implements NativeLanceRewriteLease {
        private final CompactionStage.Attempt original;
        private final LanceCompactionAuthority.Stage opened;
        private final AtomicBoolean cancelled = new AtomicBoolean();

        private final long nativeBytes;

        private StageLease(CompactionStage.Attempt original, LanceCompactionAuthority.Stage opened, long nativeBytes) {
            this.nativeBytes = nativeBytes;
            this.original = original;
            this.opened = opened;
        }
        @Override public void requireActive() {
            if (cancelled.get()) throw new IllegalStateException("Original Lance maintenance lease is retired");
        }
        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            throw new UnsupportedOperationException("Lance ordinary compaction needs its original Native Worker role");
        }
        @Override public Optional<NativeLanceRewriteLease.Budget> nativeRewriteBudget() {
            return Optional.of(new NativeLanceRewriteLease.Budget(nativeBytes));
        }
        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable checkpoint,
                NativeLanceRewriteLease.Resources resources) {
            if (!original.equals(attempt)) throw new IllegalArgumentException("Original Lance stage identity differs");
            requireActive();
            opened.objects().requireActive();
            return resources.rewrite(opened, () -> {
                checkpoint.run();
                requireActive();
            });
        }
        @Override public void cancel() { cancelled.set(true); }
        @Override public void close() { cancelled.set(true); }
    }
}
