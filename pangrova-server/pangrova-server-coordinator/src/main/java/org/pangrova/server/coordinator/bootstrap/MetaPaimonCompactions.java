package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.statement.CompactionSettlementReplay;
import org.pangrova.coordinator.query.statement.WorkerCompactionPlanningLease;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.CompactionObjectLedger;
import org.pangrova.metastore.client.CompactionPageClient;
import org.pangrova.metastore.client.PaimonCatalogClient.SchemaPurpose;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.Admission;
import org.pangrova.protocol.catalog.PaimonCompactionStageRequest;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.table.api.enums.MaintenanceOperation;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Resolves the original Paimon catalog for an already qualified maintenance deployment. */
record MetaPaimonCompactions(MetaPaimonTables tables, PluginConnectorHandleFactory plugins,
        CoordinatorCompactionDeployment deployment, MetaCompactionPages pages) {
    private record Selected(MetaPaimonCompactionAuthority authority, Map<String, String> resolved) {}

    static Optional<CatalogDescriptor> exactDeployment(Optional<CatalogDescriptor> descriptor,
            SourceCatalogDeployment expected) {
        return descriptor.filter(MetaCatalogDeploymentProjection::managedPaimon)
                .filter(current -> expected.equals(current.sourceDeclaration().deployment()));
    }

    private Selected select(SourceCatalogDeployment catalog, SourceTableKey key, String principal,
            ConnectorMaintenanceRun run, Optional<MetaCompactionObjectSession.Recovery> recovery) {
        var access = tables.authority().compactionAccess(key.tenant(), principal, catalog.catalog(),
                key.table().schema(), key.table().table());
        var projection = tables.projection();
        var observed = access.catalog(catalog.catalog()).orElseThrow();
        projection.requireCurrent(key.tenant(), List.of(observed));
        CatalogDescriptor descriptor = exactDeployment(projection.getCatalogDescriptor(catalog.catalog())
                .filter(observed::matches), catalog).orElseThrow();
        var name = new QualifiedTableName(catalog.catalog(), key.table().schema(), key.table().table());
        var selected = new MetaPaimonTables.Selection(access, principal, name, descriptor, projection,
                projection.requirePaimonNamespace(descriptor));
        var row = selected.read(SchemaPurpose.DESCRIBE, access.deadline());
        if (!run.tableId().equals(row.uuid())) throw new SecurityException("Paimon maintenance table changed");
        var resolved = tables.resolved(selected);
        PaimonSchema schema;
        try (var service = plugins.acquireService(descriptor.provider(), PaimonCatalogFormat.class).orElseThrow()) {
            schema = service.call(format -> PaimonSchema.restore(format, resolved, row));
        }
        var head = row.published().orElseThrow();
        var original = access.runtime().paimonCatalog().retained(row, access.deadline(), access.workflow());
        var parent = new MetaPaimonParent(original.bind(head.bind(schema.root())), original.members());
        var admission = new Admission(key, principal, run, parent.accepted(), schema.seed(),
                descriptor.sourceDeclaration());
        var id = new CompactionPageClient.Key(run.tableId(), run.runId(), run.epoch(), 0);
        var header = CompactionObjectLedger.paimon(id, row, admission.fingerprint(), schema.root().scope().namespaceId());
        var session = new MetaCompactionObjectSession(access.runtime(), header, recovery);
        selected.requireCurrent();
        return new Selected(new MetaPaimonCompactionAuthority(admission, parent, session, deployment, pages), resolved);
    }

    PaimonCompactionAuthority.WorkerAccess stageAccess(SourceCatalogDeployment catalog) {
        return task -> {
            var request = PaimonCompactionStageRequest.admitted(task);
            var selected = select(catalog, request.key(), request.principal(), request.attempt().plan().run(),
                    Optional.empty());
            return selected.authority().openIssuedStage(task);
        };
    }

    WorkerCompactionRunHost.Policy policy(WorkerCompactionRunHost.Policy original) {
        return new WorkerCompactionRunHost.Policy() {
            @Override public Optional<WorkerCompactionRunHost.Limits> qualify(WorkerCompactionRunHost.Target target) {
                if ("PAIMON".equals(target.physical().format()) && target.operation() != MaintenanceOperation.COMPACT) {
                    return Optional.empty();
                }
                return original.qualify(target);
            }

            @Override public Optional<WorkerCompactionRunHost.RecordedPlanner> recordedPlanner(
                    WorkerCompactionRunHost.Target target) {
                if (!"PAIMON".equals(target.physical().format())) return original.recordedPlanner(target);
                if (qualify(target).isEmpty()) return Optional.empty();
                return Optional.of((request, checkpoint) -> {
                    checkpoint.run();
                    if (!request.run().tableId().equals(target.table().tableId())
                            || !request.table().equals(target.physical())
                            || !request.run().versionBefore().equals(target.version())
                            || !target.qualifiesCatalog((bound, tenant) -> request.catalog().equals(bound)
                                    && request.tenant().equals(tenant))) {
                        throw new SecurityException("Paimon planning target changed");
                    }
                    var selected = select(request.deployment(), request.key(), request.principal(), request.run(),
                            Optional.empty());
                    var service = plugins.acquireService("paimon", PaimonCatalogFormat.class).orElseThrow();
                    return WorkerCompactionPlanningLease.open(service, request, selected.authority(),
                            selected.resolved(), checkpoint);
                });
            }

            @Override public Optional<WorkerCompactionRunHost.SuccessorPublisher> successorPublisher(
                    WorkerCompactionRunHost.Target target) {
                if (!"PAIMON".equals(target.physical().format())) return original.successorPublisher(target);
                if (qualify(target).isEmpty()) return Optional.empty();
                return deployment.preparedRecovery().map(policy -> (request, claim, lease, checkpoint) -> {
                    checkpoint.run();
                    if (!target.qualifiesCatalog((catalog, tenant) -> request.catalog().equals(catalog)
                            && request.tenant().equals(tenant)) || !policy.qualifies(request.catalog(), request.tenant())
                            || !request.table().equals(target.physical())
                            || !request.run().tableId().equals(target.table().tableId())
                            || !request.run().versionBefore().equals(target.version())
                            || !request.run().runId().toString().equals(claim.executionId())
                            || !lease.leaseKey().equals("table-maintenance:" + request.run().tableId())
                            || lease.epoch() <= request.run().epoch() || lease.holderId().equals(request.run().holder())) {
                        throw new SecurityException("Paimon recovery differs from the admitted successor");
                    }
                    var recovery = new MetaCompactionObjectSession.Recovery(claim, lease, checkpoint);
                    var selected = select(request.deployment(), request.key(), request.principal(), request.run(),
                            Optional.of(recovery));
                    var session = selected.authority().session();
                    session.requireCurrent();
                    var phase = session.ledger().phase();
                    if (phase != CompactionObjectLedger.Phase.SEALED
                            && (phase != CompactionObjectLedger.Phase.ADMITTED
                            || !policy.qualifiesMetadataPreparation(request.catalog(), request.tenant()))) {
                        throw new IllegalStateException("No sealed proposal or qualified unstarted Paimon preparation");
                    }
                    var plan = pages.originalPlan(request.run(), recovery);
                    var settled = CompactionSettlementReplay.reopen(plan, pages::loadWindow, checkpoint);
                    var guard = ConnectorServiceLease.hostCallback(checkpoint);
                    var host = ConnectorServiceLease.captureHostContext();
                    try (var service = plugins.acquireService("paimon", PaimonCatalogFormat.class).orElseThrow()) {
                        return service.call(format -> format.recoverCompaction(request, selected.authority(),
                                selected.resolved(), plan, visitor -> host.run(() -> settled.visit(page ->
                                        service.call(ignored -> {
                                            visitor.accept(page);
                                            return null;
                                        }))), guard));
                    }
                });
            }
        };
    }
}
