package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.coordinator.query.statement.CompactionSettlementReplay;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.CompactionWindow;
import org.pangrova.metastore.client.CompactionObjectLedger;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.FinalMetadataSource;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.FinalPublicationVerifier;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.PlanningSource;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.PublicationInput;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.Recorded;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.RecordedReference;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.Reference;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.SettledSource;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.StageObjects;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission.StageSource;
import org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Settled;
import org.pangrova.security.api.secret.SecretResolver;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

/** One deployment, original execution and current table term. No provider submission is replayed here. */
final class MetaIcebergCompactionAuthority implements IcebergCompactionAdmission.Provider,
        IcebergCompactionAdmission.WorkerAccess {
    private final CoordinatorMetaRuntime runtime;
    private final CatalogDescriptor descriptor;
    private final SecretResolver secrets;
    private final MetaCompactionPages pages;
    private final FinalPublicationVerifier verifier;
    private final Optional<MetaCompactionObjectSession.Recovery> recovery;

    MetaIcebergCompactionAuthority(CoordinatorMetaRuntime runtime, CatalogDescriptor descriptor, SecretResolver secrets,
            MetaCompactionPages pages, FinalPublicationVerifier verifier) {
        this(runtime, descriptor, secrets, pages, verifier, Optional.empty());
    }

    MetaIcebergCompactionAuthority(CoordinatorMetaRuntime runtime, CatalogDescriptor descriptor, SecretResolver secrets,
            MetaCompactionPages pages, FinalPublicationVerifier verifier, Optional<MetaCompactionObjectSession.Recovery> recovery) {
        this.runtime = runtime;
        this.descriptor = descriptor;
        this.secrets = secrets;
        this.pages = pages;
        this.verifier = verifier;
        this.recovery = recovery;
    }

    private void requirePlanner() {
        if (verifier == null || recovery.isPresent()) throw new SecurityException("Missing original planner authority");
    }

    private MetaIcebergSlots slots(MetaIcebergParent parent) {
        return MetaIcebergSlots.original(runtime, parent, recovery);
    }

    @Override
    public Optional<IcebergCompactionAdmission> prepareIcebergCompaction(
            SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        requirePlanner();
        return MetaIcebergParent.select(runtime, descriptor, secrets, key, principal, run)
                .map(MetaIcebergParent::admission);
    }

    @Override
    public Optional<Reference> prepareIcebergCompactionReference(
            SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return prepareIcebergCompaction(key, principal, run).map(IcebergCompactionAdmission::reference);
    }

    @Override
    public Optional<Recorded> admitIcebergCompaction(SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        requirePlanner();
        return MetaIcebergParent.select(runtime, descriptor, secrets, key, principal, run)
                .map(parent -> new Recorded(parent.admission(), slots(parent).admit()));
    }

    @Override
    public Optional<RecordedReference> admitIcebergCompactionReference(
            SourceTableKey key, String principal, ConnectorMaintenanceRun run) {
        return admitIcebergCompaction(key, principal, run)
                .map(value -> new RecordedReference(value.admission().reference(), value.admittedAt()));
    }

    private MetaIcebergParent current(CompactionPlanningRequest request) {
        if (verifier == null || !request.matchesDeployment(descriptor.sourceDeclaration())) {
            throw new SecurityException("Foreign Iceberg compaction publication");
        }
        return MetaIcebergParent.select(runtime, descriptor, secrets, request.key(), request.principal(), request.run())
                .orElseThrow(() -> new IllegalStateException("Original signed Iceberg parent unavailable"));
    }

    private RecordedReference recorded(MetaIcebergParent parent) {
        return new RecordedReference(parent.admission().reference(), slots(parent).admittedAt());
    }

    private MetaIcebergParent requireOriginal(RecordedReference original, CompactionPlanningRequest request) {
        var parent = current(request);
        if (!recorded(parent).equals(original)) throw new IllegalStateException("Recorded Iceberg parent changed");
        return parent;
    }

    private static Receipt require(Map<String, Receipt> members, String uri) {
        var receipt = members.get(uri);
        if (receipt == null) throw new IllegalStateException("Object absent from original Iceberg membership");
        return receipt;
    }

    @Override
    public PlanningSource openIcebergCompactionPlanning(RecordedReference original, CompactionPlanningRequest request) {
        requirePlanner();
        var parent = requireOriginal(original, request);
        var members = parent.admission().parent().members();
        return new PlanningSource(original, parent.declaration(), request, slots(parent)::requireCurrent,
                uri -> require(members, uri));
    }

    private CompactionStageRequest issued(ConnectorMaintenanceRun run, long page, long group, UUID attempt) {
        var target = new CompactionWindow(run.tableId(), run.runId(), run.epoch(), page, group);
        var stages = new MetaCompactionStages(runtime, pages.windows(), pages.objects(), pages.admission(), pages);
        var original = stages.original(target, attempt)
                .orElseThrow(() -> new IllegalStateException("Missing original Iceberg dispatch"));
        return CompactionStageRequest.admitted(original.request());
    }

    @Override
    public StageSource openIssuedStage(CompactionStageRequest request) {
        if (recovery.isPresent()) throw new SecurityException("Recovery cannot issue physical outputs");
        var attempt = request.attempt();
        var run = attempt.plan().run();
        var bound = issued(run, request.pageOrdinal(), attempt.group().ordinal(), attempt.attemptId());
        request.requireDeployment(descriptor.sourceDeclaration());
        if (!request.locator().equals(bound.locator()) || !request.attemptSha256().equals(bound.attemptSha256())) {
            throw new SecurityException("Original Iceberg dispatch changed");
        }
        var parent = MetaIcebergParent.select(runtime, descriptor, secrets, bound.key(), bound.principal(), run)
                .orElseThrow(() -> new IllegalStateException("Original signed Iceberg parent unavailable"));
        var retained = parent.admission().parent();
        var metadata = require(retained.members(), retained.metadataUri());
        var original = slots(parent);
        Runnable active = original::requireCurrent;
        return new StageSource(recorded(parent), parent.declaration(), bound, metadata, active,
                group -> new StageObjects(members(retained.members(), group), original.forStage(bound).session(active)));
    }

    private static Map<String, Receipt> members(Map<String, Receipt> retained,
            List<CatalogObjectMembership.Required> group) {
        var selected = new TreeMap<String, Receipt>(Utf8Order::compareUnsigned);
        for (var required : group) {
            var receipt = require(retained, required.uri());
            if (required.expectedBytes() >= 0 && required.expectedBytes() != receipt.bytes()
                    || selected.putIfAbsent(required.uri(), receipt) != null) {
                throw new IllegalStateException("Original SDK group changed");
            }
        }
        return Map.copyOf(selected);
    }

    @Override
    public StageSource openIcebergCompactionStage(CompactionStageRequest request) {
        return openIssuedStage(request);
    }

    IcebergCompactionCatalogs.Reopened reopen(CompactionPlanningRequest request) {
        var fence = recovery.orElseThrow();
        fence.checkpoint().run();
        var parent = current(request);
        var recorded = recorded(parent);
        var plan = pages.originalPlan(request.run(), fence);
        var input = new PublicationInput(recorded, request, plan);
        var source = CompactionSettlementReplay.reopen(plan, pages::loadWindow, fence.checkpoint());
        return new IcebergCompactionCatalogs.Reopened(input, this, source);
    }

    @Override
    public void completeIcebergCompactionNoRewrite(PublicationInput input, CompactionPlanPage empty) {
        requirePlanner();
        var parent = requireOriginal(input.original(), input.request());
        var first = pages.load(CompactionPlanPage.Cursor.start(input.plan())).orElseThrow();
        if (!empty.groups().isEmpty() || empty.next().isPresent() || !first.issued().page().equals(empty)
                || !first.settled().orElseThrow().isEmpty()) {
            throw new IllegalStateException("Incomplete original empty plan");
        }
        slots(parent).publish(Optional.empty());
    }

    private Settled result(MetaIcebergSlots slots, ConnectorMaintenanceRun run, long page,
            CompactionStage.Receipt receipt) {
        var id = receipt.identity();
        var request = issued(run, page, id.ordinal(), id.attemptId());
        var coordinate = new CompactionWindow(run.tableId(), run.runId(), run.epoch(), page, id.ordinal());
        if (!request.attempt().identity().equals(id)
                || !pages.reader().receipt(coordinate, id.attemptId()).filter(receipt::equals).isPresent()) {
            throw new IllegalStateException("Receipt differs from the original drained stage");
        }
        var outputs = slots.forStage(request).verified();
        String uri = IcebergCompactionAdmission.stageResultUri(slots.plan().scope().tableRoot(), id.attemptId());
        var result = outputs.stream().filter(o -> o.uri().equals(uri)).findFirst().orElseThrow();
        return new Settled(receipt, result, outputs.stream().filter(o -> !o.uri().equals(uri)).toList());
    }

    private SettledSource settled(MetaIcebergParent parent, PublicationInput input,
            CompactionMaintenance.SettlementSource supplied) {
        var durable = slots(parent);
        var exact = CompactionSettlementReplay.reopen(input.plan(), pages::loadWindow, durable::requireCurrent);
        var cursor = exact.newCursor();
        long[] index = {0};
        supplied.visit(item -> {
            if (cursor.next(index[0]++).filter(item::equals).isEmpty()) {
                throw new IllegalStateException("Changed original compaction settlement");
            }
        });
        if (cursor.next(index[0]).isPresent()) throw new IllegalStateException("Truncated compaction settlement");
        return new SettledSource(input, parent.declaration(), cursor.settlementSha256(), durable::requireCurrent,
                (page, receipt) -> result(durable, input.request().run(), page, receipt));
    }

    @Override
    public SettledSource openIcebergCompactionSettlements(PublicationInput input,
            CompactionMaintenance.SettlementSource settlements) {
        return settled(requireOriginal(input.original(), input.request()), input, settlements);
    }

    @Override
    public FinalMetadataSource openIcebergCompactionFinalMetadata(PublicationInput input,
            CompactionMaintenance.SettlementSource settlements) {
        var parent = requireOriginal(input.original(), input.request());
        var settled = settled(parent, input, settlements);
        var original = parent.admission().parent();
        var scope = original.plan().scope();
        var members = new TreeMap<String, Receipt>(Utf8Order::compareUnsigned);
        members.putAll(original.members());
        settlements.visit(page -> {
            var ordinal = page.page().cursor().ordinal();
            for (var receipt : page.receipts()) {
                for (var data : settled.groups().require(ordinal, receipt).data()) {
                    if (members.putIfAbsent(data.uri(), data.toMembershipReceipt(scope)) != null
                            || members.size() > IcebergCatalogPublication.MAX_MEMBERS) {
                        throw new IllegalStateException("Duplicate or oversized compaction membership");
                    }
                }
            }
        });
        return new FinalMetadataSource(settled, original, members, slots(parent));
    }

    @Override
    public IcebergCompactionTerminalEvidence publishIcebergCompaction(PublicationInput input,
            CompactionMaintenance.SettlementSource settlements, IcebergCatalogPublication.Request candidate)
            throws IOException {
        var source = openIcebergCompactionFinalMetadata(input, settlements);
        var verified = verifier.verify(source, settlements, candidate);
        var terminal = verified.terminal();
        var evidence = verified.evidence();
        var expected = IcebergCompactionTerminalEvidence.fromCandidate(
                input.original().admission().materialize(source.parent()), evidence, terminal.versionAfter());
        if (!verified.request().equals(candidate) || !source.parent().metadataUri().equals(candidate.baseMetadataUri())
                || !source.settled().settlementSha256().equals(verified.settlementSha256())
                || !expected.equals(terminal)) {
            throw new IllegalStateException("SDK candidate differs from the original publication");
        }
        var metadata = (MetaIcebergSlots) source.metadata();
        var scope = metadata.plan().scope();
        var retained = new TreeMap<String, Receipt>(Utf8Order::compareUnsigned);
        retained.putAll(source.admitted());
        for (var file : metadata.verified()) {
            if (retained.putIfAbsent(file.uri(), file.toMembershipReceipt(scope)) != null) {
                throw new IllegalStateException("Duplicate metadata slot");
            }
        }
        var selected = evidence.selected();
        var trusted = selected.stream().map(member -> require(retained, member.uri()));
        var closure = CatalogObjectMembership.verify(scope, selected.iterator(), trusted.iterator());
        if (!closure.digest(scope).equals(terminal.membershipDigest())
                || selected.stream().noneMatch(member -> member.uri().equals(candidate.metadataUri()))) {
            throw new IllegalStateException("Selected Iceberg metadata closure changed");
        }
        IcebergCompactionObservation.beforePublication(input.request().run().tableId(),
                input.request().run().runId(), input.request().run().epoch());
        metadata.publish(Optional.of(new CompactionObjectLedger.IcebergCandidate(candidate.metadataUri(),
                terminal.parentFingerprint(), terminal.snapshotId(), terminal.sequence(), terminal.membershipDigest(),
                terminal.versionAfter(), verified.settlementSha256(), verified.manifestListUri(),
                selected.stream().map(CatalogObjectMembership.Required::uri).toList())));
        return terminal;
    }
}
