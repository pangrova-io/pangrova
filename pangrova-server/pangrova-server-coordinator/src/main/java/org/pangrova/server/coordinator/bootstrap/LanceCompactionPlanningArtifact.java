package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.coordinator.query.statement.LanceQualifiedFinalization;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningClient;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningDispatch;
import org.pangrova.coordinator.query.statement.LanceRecordedPlanningIssuance;
import org.pangrova.coordinator.query.statement.WorkerCompactionPlanningLease;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.LanceRecordedCompactionPlanningFormat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Opt-in Lance composition for the existing recorded Worker maintenance host. No configuration grants a role. */
@Internal
public final class LanceCompactionPlanningArtifact {
    /** Existing registered Worker and current authority must authenticate the already admitted preparation. */
    @FunctionalInterface
    public interface WorkerPlanner {
        LanceOrdinaryPlanResult.Prepared prepare(CompactionPlanningRequest request,
                LanceCompactionAuthority.StageSource retained, LanceOrdinaryRewriteGroup.Profile profile,
                Runnable requireOwned) throws IOException;
    }

    /** Resolves only the independently qualified planner already bound to this original admission. */
    @FunctionalInterface
    public interface OriginalPlannerSource {
        OriginalPlanner requireOriginal(CompactionPlanningRequest request,
                LanceCompactionAuthority.StageSource retained, LanceOrdinaryRewriteGroup.Profile profile);
    }

    /** Independently qualified target and its immutable same-run issuance. */
    public record OriginalPlanner(LanceRecordedPlanningClient.OriginalPlanner target,
            LanceRecordedPlanningIssuance issued) {
        public OriginalPlanner {
            Objects.requireNonNull(target);
            Objects.requireNonNull(issued);
        }
    }

    /** Connects the recorded format SPI to the original enrolled Native Worker over the existing private channel. */
    public static WorkerPlanner registeredWorker(LanceRecordedPlanningDispatch remote, OriginalPlannerSource planners) {
        Objects.requireNonNull(remote);
        Objects.requireNonNull(planners);
        return (request, retained, profile, fence) -> {
            fence.run();
            var original = planners.requireOriginal(request, retained, profile);
            var result = remote.prepare(original.target(), original.issued(), request, retained, profile);
            fence.run();
            return result;
        };
    }

    /** Fetches only the original fenced owner and bounded role grants; must not renew or create an execution. */
    @FunctionalInterface
    public interface GrantSource {
        LanceQualifiedFinalization.Grants original(CompactionPlanningRequest request);
    }

    private final ConnectorServiceAccess inventory;
    private final Map<String, String> resolved;
    private final LanceQualifiedFinalization finalization;
    private final WorkerPlanner nativePlanner;
    private final LanceRecordedPlanningRuns originalRuns;
    private final GrantSource grants;
    private final boolean indexed;

    /** Composes only the installed original catalog and authenticated Worker planning routes. */
    LanceCompactionPlanningArtifact(ConnectorServiceAccess inventory, Map<String, String> resolved,
            LanceQualifiedFinalization finalization, WorkerPlanner nativePlanner, GrantSource grants,
            LanceRecordedPlanningRuns originalRuns, LanceCoordinatorRoleEvidence evidence) {
        this.indexed = evidence.indexed();
        this.inventory = Objects.requireNonNull(inventory);
        this.resolved = Map.copyOf(resolved);
        this.finalization = Objects.requireNonNull(finalization);
        this.nativePlanner = Objects.requireNonNull(nativePlanner);
        this.grants = Objects.requireNonNull(grants);
        this.originalRuns = Objects.requireNonNull(originalRuns);
    }

    /** The already qualified original catalog role retains the same source for planning and either terminal state. */
    public WorkerCompactionRunHost.RecordedPlanner recordedPlanner(SourceCatalogDeclaration declaration,
            ManagedSourceCatalog catalog, LanceOrdinaryRewriteGroup.Profile profile) {
        if (!(catalog instanceof LanceCompactionAuthority.Provider provider)) {
            throw new IllegalArgumentException("Original Lance maintenance catalog is not available");
        }
        var authority = provider.lanceCompactionAuthority();
        return (request, current) -> {
            current.run();
            if (!request.matchesDeployment(declaration) || (!declaration.allowedTenants().isEmpty()
                    && !declaration.allowedTenants().contains(request.tenant()))) {
                throw new IllegalArgumentException("Recorded Lance planning requires the original deployment");
            }
            var original = LanceCompactionAuthority.usesOss(request.table())
                    ? authority.reopenOriginalOssMaintenanceSource(new LanceCompactionAuthority.OssMaintenanceSource(
                            request.key(), request.table(), request.run().versionBefore())).snapshot()
                    : catalog.snapshot(catalog.load(request.key()).orElseThrow());
            var admission = new LanceCompactionAuthority.PlanningAdmission(request, original, indexed);
            var retained = authority.openPlanningSource(admission);
            var assignment = new LanceRecordedPlanningSourceEndpoint.Assignment(authority, admission, profile);
            return open(declaration, assignment, retained, () -> authority.openPlanningSource(admission),
                    authority::completeNoRewrite, ignored -> authority, current);
        };
    }

    WorkerCompactionRunHost.RecordedPlanner recordedPlanner(SourceCatalogDeclaration declaration,
            MetaLanceMaintenanceSource source, LanceOrdinaryRewriteGroup.Profile profile) {
        return (request, current) -> {
            current.run();
            if (indexed || !request.matchesDeployment(declaration) || (!declaration.allowedTenants().isEmpty()
                    && !declaration.allowedTenants().contains(request.tenant()))) {
                throw new IllegalArgumentException("Expected ordinary Lance planning on the admitted deployment");
            }
            var selected = source.select(request);
            var assignment = new LanceRecordedPlanningSourceEndpoint.Assignment(
                    source::assigned, selected.admission(), profile);
            var original = LanceRecordedPlanningCommand.from(request, selected.members(), profile);
            return open(declaration, assignment, selected.members(), () -> {
                var reopened = source.select(request).members();
                original.requireOriginal(request, reopened, profile);
                return reopened;
            }, source::completeNoRewrite, plan -> new MetaLanceCompactionPublication(source, selected, selected.slots(plan),
                    profile, current), current);
        };
    }

    private WorkerCompactionPlanningLease open(SourceCatalogDeclaration declaration,
            LanceRecordedPlanningSourceEndpoint.Assignment assignment, LanceCompactionAuthority.StageSource retained,
            java.util.function.Supplier<LanceCompactionAuthority.StageSource> reopen,
            java.util.function.Consumer<LanceCompactionAuthority.NoRewrite> completeEmpty,
            java.util.function.Function<org.pangrova.connector.api.compaction.CompactionPlan,
                    LanceCompactionAuthority> writer, Runnable current) {
        var admission = assignment.original();
        var request = admission.request();
        var original = admission.source();
        var profile = assignment.profile();
        var locator = LanceRecordedPlanningCommand.from(request, retained, profile);
        LanceOrdinaryPlanResult.Prepared actual;
        try (var ignored = originalRuns.hold(locator,
                () -> assignment, current)) {
            actual = prepare(request, retained, profile, current);
        }
        actual.requireOriginal(request, reopen.get());
        boolean empty = actual.pages().size() == 1 && actual.pages().get(0).groups().isEmpty();
        var publishing = empty ? Optional.<WorkerCompactionPlanningLease.PublicationInvoker>empty()
                : Optional.of(finalization.originalPublisher(writer.apply(actual.plan()),
                        () -> inventory.acquireService(declaration.provider(), LanceCompactionCatalogFormat.class)
                                .orElseThrow(() -> new IllegalStateException("Original Lance publisher missing")),
                        request, original, profile, retained.btreeContributor(), grants.original(request),
                        current));
        WorkerCompactionPlanningLease.NoRewriteInvoker complete = (plan, page, fence) -> {
            fence.run();
            actual.requireNoRewrite(plan, page);
            completeEmpty.accept(new LanceCompactionAuthority.NoRewrite(
                    new LanceCompactionAuthority.Admission(request.principal(), plan, original),
                    request, actual, page));
        };
        var host = ConnectorServiceLease.captureHostContext();
        var planning = new LanceRecordedCompactionPlanningFormat.OriginalAccess() {
            @Override
            public LanceOrdinaryPlanResult.Prepared prepare(CompactionPlanningRequest next, Runnable fence) {
                return host.call(() -> {
                    requireSame(request, next, fence);
                    return actual;
                });
            }

            @Override
            public LanceCompactionAuthority.StageSource reopen(CompactionPlanningRequest next, Runnable fence) {
                return host.call(() -> {
                    requireSame(request, next, fence);
                    return reopen.get();
                });
            }
        };
        var service = inventory.acquireService(declaration.provider(), LanceRecordedCompactionPlanningFormat.class)
                .orElseThrow(() -> new IllegalStateException("Original Lance recorded planner is not installed"));
        return WorkerCompactionPlanningLease.open(service, request, planning, resolved,
                publishing, Optional.of(complete), Optional.empty(), current);
    }

    private LanceOrdinaryPlanResult.Prepared prepare(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource retained, LanceOrdinaryRewriteGroup.Profile profile,
            Runnable current) {
        try {
            return Objects.requireNonNull(nativePlanner.prepare(request, retained, profile, current));
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static void requireSame(CompactionPlanningRequest original, CompactionPlanningRequest next,
            Runnable current) {
        current.run();
        if (!original.equals(next)) throw new IllegalArgumentException("Recorded Lance planning identity changed");
    }
}
