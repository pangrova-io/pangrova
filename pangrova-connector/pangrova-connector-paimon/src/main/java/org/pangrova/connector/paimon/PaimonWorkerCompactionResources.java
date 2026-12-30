package org.pangrova.connector.paimon;

import org.pangrova.connector.api.metadata.ManagedPaimonCatalogProperties;
import org.pangrova.connector.paimon.enums.PaimonRetainedCompactionCohort;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonMowCompactionReference;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;
import org.pangrova.protocol.catalog.PaimonDynamicHashCompactionReference;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionStageReadBudget;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.StageResourceGrant;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * Deployment-scoped Worker resources for the retained ordinary Paimon SDK cohort.
 * Only the borrowed host can reopen an already issued task and its reservation
 * authority. The Worker cannot create a maintenance owner or commit a snapshot.
 * No Paimon SDK object crosses the generic Worker resource port.
 */
@Internal
public final class PaimonWorkerCompactionResources implements CompactionWorkerResources {
    private final SourceCatalogDeclaration declaration;
    private final PaimonRetainedCompactionCohort cohort;
    private final String tenant;
    private final Map<String, String> resolved;
    private final PaimonCompactionAuthority.WorkerAccess authority;
    private final Path drafts;
    private final DraftBudget host;
    private final Function<StorageProfile, ObjectStoreAccessorProvider> providers;

    /** Builds the tenant-local resources from the already resolved immutable deployment. */
    public PaimonWorkerCompactionResources(SourceCatalogDeclaration declaration, String tenant,
            Map<String, String> resolvedCatalog,
            PaimonCompactionAuthority.WorkerAccess authority, Path drafts, long fileLimit, long spoolLimit,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers) {
        this(declaration, tenant, resolvedCatalog, authority, drafts, fileLimit, spoolLimit, providers, false);
    }

    PaimonWorkerCompactionResources(SourceCatalogDeclaration declaration, String tenant,
            Map<String, String> resolvedCatalog, PaimonCompactionAuthority.WorkerAccess authority,
            Path drafts, long fileLimit, long spoolLimit,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers,
            boolean mow) {
        this(declaration, tenant, resolvedCatalog, authority, drafts, fileLimit, spoolLimit, providers,
                mow ? PaimonRetainedCompactionCohort.FIXED_MOW : PaimonRetainedCompactionCohort.ORIGINAL);
    }

    PaimonWorkerCompactionResources(SourceCatalogDeclaration declaration, String tenant,
            Map<String, String> resolvedCatalog, PaimonCompactionAuthority.WorkerAccess authority,
            Path drafts, long fileLimit, long spoolLimit,
            Function<StorageProfile, ObjectStoreAccessorProvider> providers, PaimonRetainedCompactionCohort cohort) {
        this.cohort = Objects.requireNonNull(cohort);
        this.declaration = Objects.requireNonNull(declaration);
        this.tenant = Objects.requireNonNull(tenant);
        if (tenant.isBlank() || (!declaration.allowedTenants().isEmpty()
                && !declaration.allowedTenants().contains(tenant))) {
            throw new IllegalArgumentException("Tenant does not belong to this Paimon Worker deployment");
        }
        this.resolved = Map.copyOf(resolvedCatalog);
        this.authority = Objects.requireNonNull(authority);
        this.drafts = Objects.requireNonNull(drafts);
        if (!drafts.isAbsolute() || !Files.isDirectory(drafts)) {
            throw new IllegalArgumentException("Invalid Paimon Worker staging directory");
        }
        this.host = DraftBudget.host(fileLimit, spoolLimit);
        this.providers = Objects.requireNonNull(providers);
        if (!"paimon".equals(declaration.provider()) || !ManagedPaimonCatalogProperties.usesMeta(resolved)
                || !ManagedPaimonCatalogProperties.usesMeta(declaration.properties())) {
            throw new IllegalArgumentException("Expected an enrolled Paimon catalog declaration");
        }
        var installed = new PaimonConnectorFactory().storageContract();
        CatalogStorageRoutingContract.requireInstalledIdentity(installed, declaration.storageContract());
        CatalogStorageRoutingContract.validateResolved(installed, declaration.properties(), resolved);
        // Reject alternate filesystem or SDK-specific routes before any provider opens.
        PaimonObjectStoreCatalog.route(resolved);
    }

    /** Recognition is metadata-only. Membership, provider capability and lease are checked by open. */
    @Override
    public boolean supports(TaskRequest request, CompactionStageCodec.Work work) {
        return tenant.equals(request.getSecurity().getTenantId())
                && recognizes(declaration, request, work, host.spoolBytes(), cohort);
    }

    static boolean recognizes(SourceCatalogDeclaration declaration, TaskRequest request, CompactionStageCodec.Work work,
            long spoolLimit) {
        return recognizes(declaration, request, work, spoolLimit, false);
    }

    static boolean recognizes(SourceCatalogDeclaration declaration, TaskRequest request, CompactionStageCodec.Work work,
            long spoolLimit, boolean mow) {
        return recognizes(declaration, request, work, spoolLimit,
                mow ? PaimonRetainedCompactionCohort.FIXED_MOW : PaimonRetainedCompactionCohort.ORIGINAL);
    }

    static boolean recognizes(SourceCatalogDeclaration declaration, TaskRequest request,
            CompactionStageCodec.Work work, long spoolLimit, PaimonRetainedCompactionCohort cohort) {
        CanonicalTaskRequests.validateForAdmission(request);
        if (!CompactionStageCodec.decodeTask(request).equals(work)) return false;
        var target = declaration.deployment();
        var binding = work.catalog();
        var plan = work.attempt().plan();
        var grant = request.getResourceGrant();
        return "paimon".equals(declaration.provider()) && ManagedPaimonCatalogProperties.usesMeta(declaration.properties())
                && declaration.provider().equals(binding.getConnectorProvider())
                && target.catalog().equals(binding.getCatalogName())
                && target.incarnation().equals(binding.getCatalogIncarnationId())
                && target.revision() == binding.getCatalogRevision()
                && CatalogDeploymentFingerprint.checksum(declaration).equals(binding.getConfigurationFingerprint())
                && (declaration.allowedTenants().isEmpty()
                        || declaration.allowedTenants().contains(request.getSecurity().getTenantId()))
                && "PAIMON".equals(plan.table().format())
                && matchesRole(cohort, work.attempt().group())
                && coversTask(work.attempt(), grant, spoolLimit)
                && extraRoleMetadata(cohort, work.attempt(), grant.getObjectStoreReadBytes()) > 0;
    }

    private static long extraRoleMetadata(PaimonRetainedCompactionCohort cohort,
            CompactionStage.Attempt attempt, long bytes) {
        return switch (cohort) {
            case ORIGINAL -> bytes;
            case FIXED_MOW -> PaimonMowCompactionReference.metadataReadBytes(attempt, bytes);
            case DYNAMIC_HASH -> PaimonDynamicHashCompactionReference.metadataReadBytes(attempt, bytes);
            case LOOKUP_MOR -> PaimonLookupMorCompactionReference.metadataReadBytes(attempt, bytes);
        };
    }

    static boolean matchesRole(PaimonRetainedCompactionCohort cohort, CompactionPlan.Group group) {
        boolean mow = PaimonMowCompactionReference.fromOriginalGroup(group).isPresent();
        boolean dynamic = PaimonCompactionGroupCodec.isDynamicHashReference(group.inputReference());
        boolean lookup = PaimonLookupMorCompactionReference.fromOriginalGroup(group).isPresent();
        return switch (cohort) {
            case ORIGINAL -> !mow && !dynamic && !lookup;
            case FIXED_MOW -> mow && !dynamic && !lookup;
            case DYNAMIC_HASH -> !mow && dynamic && !lookup;
            case LOOKUP_MOR -> !mow && !dynamic && lookup;
        };
    }

    /** The original input includes aligned SDK sidecars; each output is also independently read back. */
    static boolean coversTask(CompactionStage.Attempt attempt, StageResourceGrant grant, long spoolLimit) {
        long output = attempt.plan().budget().maxOutputBytesPerGroup();
        return output <= DraftBudget.effectiveSpool(spoolLimit, grant.getSpillBytes())
                && output <= grant.getObjectStoreWriteBytes()
                && attempt.group().workingSetBytes() <= grant.getJvmHeapBytes()
                // The exact SDK schema is nonempty. Preflight admits no read envelope
                // with zero bytes left for its required metadata.
                && new CompactionStageReadBudget(1).coveredBy(attempt, grant.getObjectStoreReadBytes());
    }

    /** Tighten the existing exact SDK schema read by the remainder, never its other independent hard bounds. */
    static PaimonManifestClosure.Budget schemaBudget(CompactionStage.Attempt attempt, long readBytes) {
        if (!new CompactionStageReadBudget(1).coveredBy(attempt, readBytes)) {
            throw new IllegalArgumentException("Paimon original read grant lacks its required metadata allowance");
        }
        long remainder = readBytes - attempt.group().inputBytes() - attempt.plan().budget().maxOutputBytesPerGroup();
        var sdk = PaimonManifestClosure.Budget.maximum();
        return new PaimonManifestClosure.Budget(Math.min(remainder, sdk.metadataBytes()),
                sdk.metadataOpens(), sdk.records(), sdk.uniqueObjects(), sdk.pathBytes());
    }

    @Override
    public Lease open(TaskRequest request, CompactionStageCodec.Work work) {
        if (!supports(request, work)) {
            throw new IllegalArgumentException("Worker request differs from its enrolled Paimon deployment or budget");
        }
        var attempt = work.attempt();
        long readBytes = request.getResourceGrant().getObjectStoreReadBytes();
        var schemaBudget = schemaBudget(attempt, readBytes);
        if (cohort != PaimonRetainedCompactionCohort.ORIGINAL) {
            schemaBudget = new PaimonManifestClosure.Budget(Math.min(schemaBudget.metadataBytes(),
                    extraRoleMetadata(cohort, attempt, readBytes)),
                    schemaBudget.metadataOpens(), schemaBudget.records(),
                    schemaBudget.uniqueObjects(), schemaBudget.pathBytes());
        }
        // Only the existing original issuance can supply a source and reservation session.
        var reservation = authority.openIssuedStage(request);
        var recorded = reservation.recorded();
        if (!declaration.equals(recorded.admission().declaration()) || !attempt.equals(reservation.attempt())) {
            throw new IllegalStateException("Paimon Worker differs from the original catalog or issuance");
        }
        var scope = recorded.admission().publication().root().scope();
        var location = PaimonObjectStoreCatalog.retainedRoute(resolved, scope.tableRoot());
        PaimonCatalogAppendSession.requireRetainedRoute(scope, location);
        var budget = attempt.plan().budget();
        var physical = new PaimonCompactionGroupBudget(
                PaimonManifestClosure.Budget.MAX_OBJECTS, budget.maxInputBytesPerGroup(),
                PaimonManifestClosure.Budget.MAX_OBJECTS, budget.maxOutputBytesPerGroup());
        var task = host.forTask(request.getResourceGrant().getSpillBytes(), budget.maxOutputBytesPerGroup());
        var grant = request.getResourceGrant();
        long rowBound = Math.min(grant.getJvmHeapBytes(), attempt.group().workingSetBytes());
        return new StageLease(reservation, location, physical, work, task, schemaBudget,
                new PaimonStageReadBudget(grant.getObjectStoreReadBytes()), rowBound);
    }

    /** Effective limits never exceed either the SDK's existing bounds or this original task's grant. */
    record DraftBudget(long fileBytes, long spoolBytes) {
        DraftBudget {
            if (fileBytes <= 0 || fileBytes > PaimonSharedObjectFileIO.MAX_METADATA_BYTES
                    || spoolBytes < fileBytes || spoolBytes > PaimonWriteStage.MAX_SPOOL_BYTES) {
                throw new IllegalArgumentException("Invalid Paimon compaction draft limits");
            }
        }

        static DraftBudget host(long file, long spool) {
            if (file <= 0 || spool < file) throw new IllegalArgumentException("Invalid Worker draft ceilings");
            return new DraftBudget(Math.min(file, PaimonSharedObjectFileIO.MAX_METADATA_BYTES),
                    Math.min(spool, PaimonWriteStage.MAX_SPOOL_BYTES));
        }

        static long effectiveSpool(long host, long grant) {
            return Math.min(Math.min(host, PaimonWriteStage.MAX_SPOOL_BYTES), grant);
        }

        DraftBudget forTask(long grant, long maxOutput) {
            long spool = effectiveSpool(spoolBytes, grant);
            if (maxOutput > spool) throw new IllegalArgumentException("Paimon original output exceeds its grant");
            return new DraftBudget(Math.min(fileBytes, maxOutput), spool);
        }
    }

    /** Scoped SDK session and already issued physical reservation. Never creates authority locally. */
    private final class StageLease implements Lease {
        private final PaimonCompactionAuthority.StageReservations reservation;
        private final ObjectLocation location;
        private final PaimonCompactionGroupBudget physical;
        private final CompactionStageCodec.Work work;
        private final DraftBudget task;
        private final PaimonManifestClosure.Budget schemaBudget;
        private final PaimonStageReadBudget reads;
        private final long rowBound;
        private final PaimonRetainedCompactionPlanning.Opening opening = new PaimonRetainedCompactionPlanning.Opening();
        private PaimonCompactionScratch local;

        StageLease(PaimonCompactionAuthority.StageReservations reservation, ObjectLocation location,
                PaimonCompactionGroupBudget physical, CompactionStageCodec.Work work, DraftBudget task,
                PaimonManifestClosure.Budget schemaBudget, PaimonStageReadBudget reads, long rowBound) {
            this.reads = reads;
            this.rowBound = rowBound;
            this.task = task;
            this.schemaBudget = schemaBudget;
            this.reservation = reservation;
            this.location = location;
            this.physical = physical;
            this.work = work;
        }

        @Override public void requireActive() { reservation.requireActive(); }

        /** The Worker's cancellation reaches the SDK stage it currently owns. */
        @Override public void cancel() { opening.requestCancellation(); }

        @Override
        public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable active) {
            if (!work.attempt().equals(attempt)) {
                throw new IllegalArgumentException("Paimon Worker lease has a different original attempt");
            }
            active.run();
            try {
                if (local != null) throw new IllegalStateException("Paimon Worker lease already staged");
                // Resource acquisition occurs after the Worker owns the lease, so a
                // partial opening or close failure cannot lose the original owner.
                var session = opening.open(reservation, location, () -> providers.apply(location.profile()),
                        physical, schemaBudget, reads, rowBound, cohort, active);
                var cursor = PaimonCompactionMaintenance.issuedCursor(attempt.plan(), work.pageOrdinal());
                var page = session.nextPage(cursor, active);
                local = PaimonCompactionScratch.open(drafts);
                var spill = local.createSpill();
                return session.stage(page, attempt, reservation, local.drafts(), spill,
                        task.fileBytes(), task.spoolBytes(),
                        active).receipt();
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot execute retained Paimon Worker stage", failure);
            }
        }

        @Override public void close() {
            try {
                opening.close();
                if (local != null) {
                    local.close();
                    local = null;
                }
            } catch (IOException failure) {
                throw new UncheckedIOException("Paimon Worker stage has not joined", failure);
            }
        }
    }
}
