package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.CompactionObjectLedger;
import org.pangrova.metastore.client.CompactionPageClient.Key;
import org.pangrova.metastore.client.CompactionWindow;
import org.pangrova.metastore.client.LanceDeclarationClient.Maintenance;
import org.pangrova.metastore.client.LanceDeclarationClient.Observed;
import org.pangrova.metastore.client.LanceDeclarationClient.Name;
import org.pangrova.metastore.client.LanceDeclarationClient.Source;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.CompactionStageRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.PlanningAdmission;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.StageSource;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceDeclarationFormat;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** A bounded, exact source for an already admitted ordinary Worker run. Reopen never renews its admission. */
record MetaLanceMaintenanceSource(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection projection,
                                  CatalogDescriptor descriptor, ConnectorServiceAccess inventory,
                                  MetaCompactionStages stages) {
    record Selection(PlanningAdmission admission, StageSource members, Name name, Observed head,
            MetaCompactionStages stages) {
        MetaLanceSlots slots(CompactionPlan plan) {
            var request = admission.request();
            var run = request.run();
            if (!run.equals(plan.run()) || !request.table().equals(plan.table())
                    || !request.budget().equals(plan.budget())) {
                throw new SecurityException("Lance plan differs from its original admission");
            }
            var key = new Key(run.tableId(), run.runId(), run.epoch(), 0);
            var header = CompactionObjectLedger.lance(key, name, head, plan.identity().admissionSha256());
            var parent = new MetaCompactionObjectSession(stages.runtime(), header, Optional.empty());
            return new MetaLanceSlots(parent, plan, stages, Optional.empty());
        }
    }

    /** The Worker locator cannot select a source. Reopen only its authenticated, recorded task. */
    LanceCompactionAuthority.Stage openStage(CompactionStageRequest request) {
        request.requireDeployment(descriptor.sourceDeclaration());
        var attempt = request.attempt();
        var plan = attempt.plan();
        var run = plan.run();
        var window = new CompactionWindow(run.tableId(), run.runId(), run.epoch(), request.pageOrdinal(),
                attempt.group().ordinal());
        var original = stages.original(window, attempt.attemptId()).orElseThrow().request();
        if (!request.matchesCanonicalBytes(original.toByteArray())) {
            throw new SecurityException("Lance dispatch differs from its original Worker issuance");
        }
        var selected = select(new CompactionPlanningRequest(run, request.key(), plan.table(), plan.budget(),
                request.catalogBinding(), original.getSecurity(), request.deadlineEpochMs()));
        var slots = selected.slots(plan);
        slots.parent().requireCurrent();
        return new LanceCompactionAuthority.Stage(selected.members(), slots.stage(request));
    }

    LanceCompactionAuthority.AssignedPlanningSource assigned(PlanningAdmission original,
            LanceRecordedPlanningCommand locator, LanceOrdinaryRewriteGroup.Profile profile, String workerId,
            WorkerExecutionIdentity worker) {
        var source = select(original.request());
        locator.requireOriginal(original.request(), source.members(), profile);
        return stages.assigned(original.request(), locator, source.members(), workerId, worker);
    }

    void completeNoRewrite(LanceCompactionAuthority.NoRewrite original) {
        var confirmed = stages.pages().load(original.empty().cursor()).orElseThrow();
        if (!confirmed.issued().page().equals(original.empty()) || !confirmed.settled().orElseThrow().isEmpty()) {
            throw new IllegalStateException("Original empty page has no exact durable settlement");
        }
        original.prepared().requireOriginal(original.request(), select(original.request()).members());
    }

    Selection select(CompactionPlanningRequest request) {
        var key = request.key().table();
        var run = request.run();
        var tenant = request.tenant();
        if (!request.matchesDeployment(descriptor.sourceDeclaration())
                || !"LANCE".equals(request.table().format()) || !request.table().hasFormatUuid()
                || !descriptor.equals(projection.requireLancePublication(request.deployment(), tenant))) {
            throw new SecurityException("Lance maintenance deployment changed");
        }
        var access = new CoordinatorMetaCatalogAuthority(runtime).compactionAccess(tenant, request.principal(),
                descriptor.name(), key.schema(), key.table());
        var catalog = access.catalog(descriptor.name()).filter(c -> c.matches(descriptor)).orElseThrow();
        projection.requireCurrent(tenant, List.of(catalog));
        var workflow = access.workflow();
        var original = Instant.ofEpochMilli(request.deadlineEpochMs());
        var deadline = original.isBefore(access.deadline()) ? original : access.deadline();
        workflow.limit(deadline);
        var execution = run.runId().toString();
        var anchor = runtime.currentReadOwner(execution, deadline, workflow);
        MetaQueryOwner.from(runtime).requireOwner(anchor, execution, deadline);
        var name = new Name(tenant, request.principal(), access.revision(), descriptor.name(),
                descriptor.incarnationId(), descriptor.revision(), key.schema(), key.table());
        var selection = new Maintenance(name, run.tableId(), request.table().formatTableUuid(),
                request.table().location(), run.runId(), run.epoch(), anchor.fencingToken(),
                request.catalogSha256(), request.tableSha256(), request.securitySha256());
        var source = runtime.sourcePublicationAuthority().lanceDeclarations()
                .maintenance(runtime.sourceActor(deadline), selection, deadline, workflow);
        var result = reopen(request, name, source);
        projection.requireCurrent(tenant, List.of(catalog));
        access.requireLive();
        return result;
    }

    private Selection reopen(CompactionPlanningRequest request, Name name, Source source) {
        var head = source.head();
        if (!head.storageScope().equals(OrdinaryPublicationStorage.declarationScope(descriptor, head.uri()))) {
            throw new SecurityException("Lance maintenance requires the original storage scope");
        }
        var declaration = MetaLanceInsert.declaration(request.key(), head);
        try (var lease = inventory.acquireService(descriptor.provider(), LanceDeclarationFormat.class).orElseThrow()) {
            var state = lease.call(format -> format.project(descriptor.name(), declaration, head.version(), head.rows()));
            if (!head.payloadSha256().equals(Sha256Digests.sha256Hex(state.payload()))) {
                throw new SecurityException("Lance maintenance payload differs from the accepted head");
            }
            var snapshot = MetaLanceInsert.snapshot(descriptor, state, head).orElseThrow();
            var admission = new PlanningAdmission(request, new SourceSnapshot(state, snapshot), false);
            var scope = new CatalogObjectMembership.Scope(head.storageScope(), head.uri());
            var required = source.data().stream().map(member ->
                    new CatalogObjectMembership.Required(member.uri(), member.revision().sizeBytes()));
            var membership = CatalogObjectMembership.verifyExact(scope, required.iterator(), source.data().iterator());
            var closure = new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot),
                    head.parent().orElseThrow().manifest(), membership.objectCount(scope), membership.digest(scope));
            return new Selection(admission, StageSource.complete(snapshot, request, closure, source.data()),
                    name, head, stages);
        }
    }
}
