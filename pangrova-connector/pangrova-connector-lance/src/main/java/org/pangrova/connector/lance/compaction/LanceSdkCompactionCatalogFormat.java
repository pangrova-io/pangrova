package org.pangrova.connector.lance.compaction;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.NativeLanceRewriteLease;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.task.CanonicalTaskRequests;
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
                || !request.table().location().startsWith("s3://")
                || !declaration.properties().getOrDefault("warehouse", "").startsWith("s3://")) {
            throw new IllegalArgumentException("Original ordinary Lance metadata planning is unavailable");
        }
        return Objects.requireNonNull(original.open(request));
    }

    @Override public boolean supportsWorkerCompaction(SourceCatalogDeclaration declaration, TaskRequest request,
            CompactionStageCodec.Work work, long spoolLimit) {
        try {
            CanonicalTaskRequests.validateForAdmission(request);
            String tenant = request.getSecurity().getTenantId();
            var attempt = work.attempt();
            var plan = attempt.plan();
            var profile = LanceOrdinaryRewriteGroup.fromAttempt(attempt).profile();
            return CompactionStageCodec.decodeTask(request).equals(work)
                    && matchesDeployment(declaration, work, tenant)
                    && "LANCE".equals(plan.table().format()) && plan.table().location().startsWith("s3://")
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
                        || declaration.allowedTenants().contains(tenant))
                && declaration.properties().getOrDefault("warehouse", "").startsWith("s3://");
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
            String tenant, Map<String, String> resolvedCatalog, ManagedSourceCatalog catalog,
            Path drafts, long fileLimit, long spoolLimit) {
        // Existing explicit host selects this service and resolves its declaration. Connector does not receive
        // or construct a second Native/provider owner or act on these raw settings.
        Objects.requireNonNull(resolvedCatalog);
        Objects.requireNonNull(catalog);
        if (!(catalog instanceof LanceCompactionAuthority.Provider provider) || tenant == null || tenant.isBlank()
                || !drafts.isAbsolute() || !Files.isDirectory(drafts) || fileLimit <= 0 || spoolLimit < fileLimit) {
            throw new IllegalArgumentException("Original Lance maintenance authority is not installed");
        }
        return new Resources(declaration, tenant, catalog, provider.lanceCompactionAuthority(), spoolLimit);
    }

    private final class Resources implements CompactionWorkerResources {
        private final SourceCatalogDeclaration declaration;
        private final String tenant;
        private final ManagedSourceCatalog catalog;
        private final LanceCompactionAuthority authority;
        private final long spoolLimit;

        private Resources(SourceCatalogDeclaration declaration, String tenant, ManagedSourceCatalog catalog,
                LanceCompactionAuthority authority, long spoolLimit) {
            this.declaration = declaration;
            this.tenant = tenant;
            this.catalog = catalog;
            this.authority = Objects.requireNonNull(authority);
            this.spoolLimit = spoolLimit;
        }

        @Override public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
            return tenant.equals(request.getSecurity().getTenantId())
                    && supportsWorkerCompaction(declaration, request, work, spoolLimit);
        }

        @Override public Lease open(TaskRequest request, CompactionStageCodec.Work work) {
            if (!supports(request, work)) throw new IllegalArgumentException("Original Lance maintenance differs");
            var stageRequest = CompactionStageRequest.admitted(request);
            var head = catalog.load(stageRequest.key()).orElseThrow();
            var source = catalog.snapshot(head);
            var admission = new LanceCompactionAuthority.Admission(
                    stageRequest.principal(), work.attempt().plan(), source);
            var opened = authority.openStage(admission, stageRequest);
            return new StageLease(work.attempt(), opened);
        }
    }

    private static final class StageLease implements NativeLanceRewriteLease {
        private final CompactionStage.Attempt original;
        private final LanceCompactionAuthority.Stage opened;
        private final AtomicBoolean cancelled = new AtomicBoolean();

        private StageLease(CompactionStage.Attempt original, LanceCompactionAuthority.Stage opened) {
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
            return Optional.of(new NativeLanceRewriteLease.Budget(
                    LanceOrdinaryRewriteGroup.fromAttempt(original).profile().nativeBytes()));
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
