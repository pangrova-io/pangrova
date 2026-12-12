package org.pangrova.coordinator.materialization;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.coordinator.query.execution.security.SecurityPolicyApplier;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.api.publication.NativeMaterializationCommits;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.AccessControl;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** The original output snapshot, reopened through its logical object's actual reader and policy. */
record PublishedMaterializationBaseRead(SourceRef source, ConnectorReadSelection read, SourceSnapshotRef token) {
    static PublishedMaterializationBaseRead observe(Generation generation, QuerySession actor, CatalogRegistry catalogs,
            NativeMaterializationCommits commits, Function<QuerySession, SqlCompiler> compilers, AccessControl access) {
        var parts = generation.object().name().parts();
        if (parts.size() != 3 || actor.internalMaterializationExecution() || actor.userIdentity() == null
                || actor.queryAuthority().filter(value -> value.queryId().equals(actor.queryId())).isEmpty()
                || !actor.tenantId().equals(generation.object().tenant().value()) || !actor.sourceSnapshots().isEmpty()
                || !actor.sourceIncrementalRanges().isEmpty() || actor.snapshotReadFence().isPresent()
                || actor.stageImportWrite().isPresent() || actor.sqlSessionAdmission().isPresent()) {
            throw MaterializationException.fenceRejected("A retained logical base needs its original admitted reader");
        }
        var logical = QualifiedTableName.resolve(parts);
        var table = generation.physicalTable();
        var physical = new QualifiedTableName(table.catalog(), table.schema(), table.table());
        var origin = MaterializationAdmissionEvidence.reopenPublishedBase(commits, catalogs, actor, generation);
        var session = actor.withSourceSnapshots(Map.of(PlanningSnapshotSelectors.tableKey(
                physical.catalog(), physical.schema(), physical.table()), origin.publishedSnapshot()));
        var compiler = compilers.apply(session);
        var security = new SecurityPolicyApplier(compiler, new AccessControlEnforcer(access),
                new ColumnMaskApplier(access), new RowFilterApplier(access));
        var sql = "SELECT * FROM " + parts.stream().map(part -> "\"" + part.replace("\"", "\"\"") + "\"")
                .collect(Collectors.joining("."));
        var planned = compiler.compileStatementToPlannedQuery(compiler.parseToAst(sql));
        var observed = security.applyPoliciesObserved(planned, session);
        var plan = observed.plan();
        if (!plan.physicalToLogicalDynamicTables().equals(Map.of(physical, logical)) || !plan.isResultCacheSafe()
                || plan.splitSources().size() != 1
                || !observed.policies().keySet().equals(Set.of(physical.toString()))) {
            throw MaterializationException.fenceRejected("Protected logical read did not resolve its original base");
        }
        // The appliers obtain policy from the logical table and record the scan where they applied it.
        var policy = observed.policies().get(physical.toString());
        if (policy.rowFilter().isPresent() || policy.columnMasks().values().stream().anyMatch(Optional::isPresent)
                || !policy.columnMasks().keySet().equals(Set.copyOf(plan.queryOutputColumns()))) {
            throw MaterializationException.capabilityUnavailable(
                    "Retained base needs its original untransformed columns");
        }
        var split = plan.splitSources().get(0);
        var read = split.readBinding().orElseThrow();
        var deployment = RetainedCatalogDeployment.open(catalogs, table.catalog(), actor.tenantId())
                .requireExpected(origin.identity().catalogSha256());
        var identity = read.schemaIdentity().orElseThrow().tableIdentity();
        var actualTable = new QualifiedTableName(split.catalogName(), split.schemaName(), split.tableName());
        var actualIdentity = MaterializationAdmissionEvidence.physical(deployment.fingerprint(), identity);
        if (!physical.equals(actualTable)
                || read.snapshotId().orElseThrow() != origin.publishedSnapshot()
                || !actualIdentity.equals(origin.identity())) {
            throw MaterializationException.evidenceMismatch("Read does not reopen the published generation");
        }
        var provider = deployment.serving().getMaterializationSourceProvider().orElseThrow();
        var source = new SourceRef(provider.connectorId(), table.catalog(), table.schema(), table.table());
        MaterializationSourceReadAdmission.requireOriginalReadContract(source, provider);
        // Hash each unbounded component separately; the reader's raw source policy is never a base policy.
        var digest = Sha256Digests.sha256Hex("materialization-logical-base-v1|" + generation.id().value() + "|"
                + generation.producingAttempt().value() + "|" + Sha256Digests.sha256Hex(actor.tenantId())
                + Sha256Digests.sha256Hex(actor.userIdentity().principal())
                + Sha256Digests.sha256Hex(logical.canonicalKey())
                + Sha256Digests.sha256Hex(physical.canonicalKey()) + Sha256Digests.sha256Hex(plan.effectivePlanDigest())
                + plan.queryOutputColumns().stream().map(Sha256Digests::sha256Hex).collect(Collectors.joining()));
        var selected = provider.describeExactSelected(source, actor.tenantId(), read, digest);
        deployment.verifyCurrent();
        return new PublishedMaterializationBaseRead(source, read, selected);
    }
}
