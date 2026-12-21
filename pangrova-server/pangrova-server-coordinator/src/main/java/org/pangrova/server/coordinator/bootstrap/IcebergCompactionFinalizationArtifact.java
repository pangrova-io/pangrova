package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.coordinator.query.statement.WorkerCompactionPlanningLease;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.maintenance.CompactionStageReadBudget;
import org.pangrova.protocol.catalog.IcebergCompactionFinalizationFormat;
import org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat;
import org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Private exact format composition; used only by the original settled host, not a deployment qualification. */
@Internal
public final class IcebergCompactionFinalizationArtifact
        implements IcebergCompactionAdmission.FinalPublicationVerifier {
    private final ConnectorServiceAccess inventory;
    private final Map<String, String> resolvedCatalog;
    private final IcebergCompactionFinalizationFormat.MetadataResources resources;

    public IcebergCompactionFinalizationArtifact(ConnectorServiceAccess inventory,
            Map<String, String> resolvedCatalog, IcebergCompactionFinalizationFormat.MetadataResources resources) {
        this.inventory = Objects.requireNonNull(inventory);
        this.resolvedCatalog = Map.copyOf(resolvedCatalog);
        this.resources = Objects.requireNonNull(resources);
    }

    /** Private policy hook for one previously qualified catalog, using the same original parent through publication. */
    public WorkerCompactionRunHost.RecordedPlanner recordedPlanner(SourceCatalogDeclaration declaration,
            IcebergCompactionAdmission.Provider authority) {
        return recordedPlanner(declaration, authority, false);
    }

    /** Supply the explicit already qualified original V3 metadata route without changing publication. */
    public WorkerCompactionRunHost.RecordedPlanner recordedPlanner(SourceCatalogDeclaration declaration,
            IcebergCompactionAdmission.Provider authority, boolean deleteAware) {
        Objects.requireNonNull(declaration);
        Objects.requireNonNull(authority);
        return (request, requireOwned) -> {
            requireOwned.run();
            if (!request.matchesDeployment(declaration) || (!declaration.allowedTenants().isEmpty()
                    && !declaration.allowedTenants().contains(request.tenant()))) {
                throw new IllegalArgumentException("Iceberg planning requires the original qualified deployment");
            }
            resources.requireWithin(request.budget());
            var recorded = authority.admitIcebergCompactionReference(request.key(), request.principal(), request.run())
                    .orElseThrow(() -> new IllegalStateException("Original retained Iceberg parent is unavailable"));
            var source = authority.openIcebergCompactionPlanning(recorded, request);
            if (!recorded.equals(source.original()) || !declaration.equals(source.declaration())
                    || !request.equals(source.request())) {
                throw new IllegalStateException("Iceberg planning source differs from the original admission");
            }
            source.requireActive().run();
            var parent = recorded.admission().parent();
            var receipt = source.members().require(parent.metadataUri());
            if (!parent.metadataUri().equals(receipt.uri())
                    || !parent.plan().scope().namespaceId().equals(receipt.namespaceId())) {
                throw new IllegalStateException("Retained metadata read requirement differs from its original parent");
            }
            var stageReads = new CompactionStageReadBudget(receipt.bytes());
            var host = ConnectorServiceLease.captureHostContext();
            var bound = new IcebergCompactionAdmission.PlanningSource(recorded, declaration, request,
                    host.callback(source.requireActive()), uri -> host.call(() -> source.members().require(uri)));
            WorkerCompactionPlanningLease.PublicationInvoker publishOriginal = (plan, settlements, checkpoint) -> {
                var input = new IcebergCompactionAdmission.PublicationInput(recorded, request, plan);
                try {
                    return publish(authority, input, settlements, checkpoint).publication();
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            };
            WorkerCompactionPlanningLease.NoRewriteInvoker completeOriginal = (plan, empty, checkpoint) -> {
                checkpoint.run();
                authority.completeIcebergCompactionNoRewrite(
                        new IcebergCompactionAdmission.PublicationInput(recorded, request, plan), empty);
            };
            var service = inventory.acquireService(declaration.provider(), IcebergCompactionPlanningFormat.class)
                    .orElseThrow(() -> new IllegalStateException("Original Iceberg planner is not installed"));
            var planning = new IcebergCompactionPlanningFormat.PlanningInput(bound,
                    resources.windowBytes(), resources.readStreams(), deleteAware);
            return WorkerCompactionPlanningLease.open(service, request, planning, resolvedCatalog,
                    Optional.of(publishOriginal), Optional.of(completeOriginal), Optional.of(stageReads), requireOwned);
        };
    }

    /** Actual original fully verified source, through the artifact-owned official SDK and exact bound authority. */
    public IcebergCompactionAdmission.FinalCandidate prepare(IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements) throws IOException {
        return invoke(source, settlements, (format, bound, pages) ->
                format.prepare(bound, pages, resolvedCatalog, resources));
    }

    /** Existing original publication result; metrics are actual verified SDK groups, not the transport descriptor. */
    public record Result(IcebergCatalogPublication.Request candidate, IcebergCompactionTerminalEvidence terminal,
            CompactionMaintenance.Publication publication) {}

    /** Host-owned publication action for the original complete nonempty, already joined maintenance settlement. */
    public Result publish(IcebergCompactionAdmission.FinalAuthority authority,
            IcebergCompactionAdmission.PublicationInput input,
            CompactionMaintenance.SettlementSource settlements, Runnable requireOwned) throws IOException {
        requireOwned.run();
        var source = authority.openIcebergCompactionFinalMetadata(input, settlements);
        var prepared = prepare(source, settlements);
        long[] counts = {0, 0};
        settlements.visit(page -> {
            requireOwned.run();
            for (int i = 0; i < page.page().groups().size(); i++) {
                var group = page.page().groups().get(i);
                var receipt = page.receipts().get(i);
                var settled = source.settled().groups().require(page.page().cursor().ordinal(), receipt);
                counts[0] = Math.addExact(counts[0], group.inputFiles());
                counts[1] = Math.addExact(counts[1], settled.data().size());
            }
        });
        requireOwned.run();
        var terminal = authority.publishIcebergCompaction(input, settlements, prepared.request());
        if (!terminal.equals(prepared.terminal())) {
            throw new IllegalStateException("Iceberg original publication terminal differs from SDK candidate");
        }
        return new Result(prepared.request(), terminal,
                new CompactionMaintenance.Publication(counts[0], counts[1], false));
    }

    /** Trusted verifier installed in the actual catalog owner; caller cannot supply a different proof callback. */
    @Override
    public IcebergCompactionAdmission.FinalCandidate verify(IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements, IcebergCatalogPublication.Request request)
            throws IOException {
        Objects.requireNonNull(request);
        return invoke(source, settlements, (format, bound, pages) ->
                format.verify(bound, pages, request, resolvedCatalog, resources));
    }

    @FunctionalInterface
    private interface Operation {
        IcebergCompactionAdmission.FinalCandidate run(IcebergCompactionFinalizationFormat format,
                IcebergCompactionAdmission.FinalMetadataSource source, CompactionMaintenance.SettlementSource pages)
                throws IOException;
    }

    private IcebergCompactionAdmission.FinalCandidate invoke(IcebergCompactionAdmission.FinalMetadataSource source,
            CompactionMaintenance.SettlementSource settlements, Operation operation) throws IOException {
        // All originals are acquired and checked on the host before plugin entry.
        source.settled().requireActive().run();
        resources.requireWithin(source.settled().input().plan().budget());
        var host = ConnectorServiceLease.captureHostContext();
        var exact = source.settled();
        var bound = new IcebergCompactionAdmission.FinalMetadataSource(
                new IcebergCompactionAdmission.SettledSource(exact.input(), exact.declaration(),
                        exact.settlementSha256(), host.callback(exact.requireActive()),
                        (page, receipt) -> host.call(() -> exact.groups().require(page, receipt))),
                source.parent(), source.admitted(), new OriginalMetadata(source.metadata(), host));
        // The selected service artifact owns its SDK provider and every nested resource until this call returns.
        try (var lease = inventory.acquireService(exact.declaration().provider(),
                IcebergCompactionFinalizationFormat.class).orElseThrow(() ->
                        new IllegalStateException("Original Iceberg finalization artifact is not installed"))) {
            var pages = (CompactionMaintenance.SettlementSource) visitor ->
                    host.run(() -> settlements.visit(page -> lease.call(format -> {
                        visitor.accept(page);
                        return null;
                    })));
            return lease.call(format -> io(() -> operation.run(format, bound, pages)));
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    private static final class OriginalMetadata implements CatalogWriteObjectReservation.Authority {
        private final CatalogWriteObjectReservation.Authority original;
        private final ConnectorServiceLease.HostContext host;
        private final CatalogWriteObjectReservation.Plan plan;

        OriginalMetadata(CatalogWriteObjectReservation.Authority original, ConnectorServiceLease.HostContext host) {
            this.original = original;
            this.host = host;
            this.plan = original.plan();
        }

        @Override public CatalogWriteObjectReservation.Plan plan() { return plan; }
        @Override public List<CatalogWriteObjectReservation.Recorded> recoverPage(UUID after, int maximum)
                throws IOException {
            return call(() -> original.recoverPage(after, maximum));
        }
        @Override public CatalogWriteObjectReservation reserve(String uri, long bytes, String sha256)
                throws IOException {
            return call(() -> original.reserve(uri, bytes, sha256));
        }
        @Override public void start(CatalogWriteObjectReservation slot) throws IOException {
            call(() -> {
                original.start(slot);
                return null;
            });
        }
        @Override public void acknowledge(CatalogWriteObjectReservation slot, ExactObjectRevision revision)
                throws IOException {
            call(() -> {
                original.acknowledge(slot, revision);
                return null;
            });
        }
        @Override public ExactObjectRevision acknowledged(CatalogWriteObjectReservation slot) throws IOException {
            return call(() -> original.acknowledged(slot));
        }
        @Override public CatalogObjectMembership.Receipt confirm(CatalogWriteObjectReservation slot,
                ExactObjectRevision revision, String digest) throws IOException {
            return call(() -> original.confirm(slot, revision, digest));
        }

        private <T> T call(Checked<T> action) throws IOException {
            try {
                return host.call(() -> io(action));
            } catch (UncheckedIOException failure) {
                throw failure.getCause();
            }
        }
    }

    @FunctionalInterface
    private interface Checked<T> {
        T run() throws IOException;
    }

    private static <T> T io(Checked<T> action) {
        try {
            return action.run();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
