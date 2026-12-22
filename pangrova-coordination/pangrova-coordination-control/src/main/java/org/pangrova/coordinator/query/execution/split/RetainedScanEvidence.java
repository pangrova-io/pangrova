package org.pangrova.coordinator.query.execution.split;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.SnapshotRange;
import org.pangrova.execution.api.stage.MaterializationReadScope;
import org.pangrova.execution.api.stage.MaterializationReadScope.Member;
import org.pangrova.planner.analysis.PlannedQuery;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.query.api.session.QuerySession.RetainedReadSelection;
import org.pangrova.query.api.session.QuerySession.SnapshotReadFence;

/** One source identity rule for ordinary compilation and each stage's partial split enumeration. */
public final class RetainedScanEvidence {
    private RetainedScanEvidence() {}

    /** Recheck the complete optimized, policy-applied plan and then its exact validated bytes. */
    public static void requirePlan(SnapshotReadFence fence, PlannedQuery plan, SqlCompiler compiler) {
        requireComplete(fence, plan.splitSources());
        if (!fence.planSha256().equals(Sha256Digests.sha256Hex(plan.serializeValidated(compiler)))) {
            throw new IllegalStateException("Immutable snapshot read plan or selected source changed");
        }
    }

    /**
     * Captures the exact read bindings of the already protected ordinary SELECT.
     * The resolver must observe current catalog authority for the authenticated tenant.
     * This evidence describes a query; it neither pins sources nor grants execution.
     */
    public static SnapshotReadFence captureQueryInput(PlannedQuery protectedQuery, SqlCompiler compiler,
            Function<SplitSourceDescriptor, String> currentCatalogFingerprint) {
        if (protectedQuery.dmlWriteTarget().isPresent()) {
            throw new IllegalArgumentException("Recovery capture requires an ordinary read");
        }
        var sources = captureSources(protectedQuery.splitSources(), currentCatalogFingerprint);
        return SnapshotReadFence.forSources(sources,
                Sha256Digests.sha256Hex(protectedQuery.serializeValidated(compiler)));
    }

    static Map<String, RetainedReadSelection> captureSources(List<SplitSourceDescriptor> scans,
            Function<SplitSourceDescriptor, String> currentCatalogFingerprint) {
        var sources = new java.util.HashMap<String, RetainedReadSelection>();
        for (var scan : scans) {
            var binding = scan.readBinding().orElseThrow(() ->
                    new IllegalStateException("Original query has no exact read binding"));
            var physical = binding.declaration().metadata().table();
            if (binding.state() != ReadSnapshotState.SNAPSHOT
                    || binding.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                    || binding.schemaIdentity().isEmpty() || binding.physicalOwner().isEmpty()
                    || binding.handle().incrementalRange().isPresent()
                    || scan.relationAuthority().relation().metadataKind().isPresent()
                    || !scan.schemaName().equals(physical.schema()) || !scan.tableName().equals(physical.table())) {
                throw new IllegalStateException("Original query source is not an exact complete snapshot");
            }
            var source = new RetainedReadSelection(binding.snapshotId().orElseThrow(), binding.sourceIdentity(),
                    currentCatalogFingerprint.apply(scan));
            if (sources.putIfAbsent(name(scan), source) != null) {
                throw new IllegalStateException("Duplicate scan in original query source set");
            }
        }
        return Map.copyOf(sources);
    }

    /** Captures only the actual protected INSERT read input, against its retained typed members. */
    public static MaterializationReadScope captureInsertInput(List<Member> retained,
            PlannedQuery protectedInsert, SqlCompiler compiler) {
        PlannedQuery input = protectedInsert.insertReadInput();
        var scope = new MaterializationReadScope(
                Sha256Digests.sha256Hex(input.serializeValidated(compiler)), retained);
        requireInsertInput(scope, protectedInsert, compiler);
        return scope;
    }

    /** Rechecks the same protected INSERT input at dispatch; a DML plan is not an ordinary SELECT plan. */
    public static void requireInsertInput(MaterializationReadScope scope, PlannedQuery protectedInsert,
            SqlCompiler compiler) {
        var input = protectedInsert.insertReadInput();
        var scans = input.splitSources();
        if (scans.size() != scope.sourceCount()) throw new IllegalStateException("Incomplete retained scan set");
        var names = new HashSet<String>();
        for (var scan : scans) {
            if (!names.add(name(scan))) throw new IllegalStateException("Duplicate scan in immutable read plan");
            require(scope, scan);
        }
        if (!scope.planSha256().equals(Sha256Digests.sha256Hex(input.serializeValidated(compiler)))) {
            throw new IllegalStateException("Immutable materialization read plan or selected source changed");
        }
    }

    /** Internal typed scope: snapshot and append-range members have disjoint selectors. */
    static Member require(MaterializationReadScope scope, SplitSourceDescriptor scan) {
        var selected = scope.requireSource(name(scan));
        var binding = scan.readBinding().orElseThrow(
                () -> new IllegalStateException(
                        "Immutable materialization read lost its compiled connector selection"));
        var physical = binding.declaration().metadata().table();
        var target = selected.selected();
        var range = selected instanceof MaterializationReadScope.AppendMember append
                ? java.util.Optional.of(new SnapshotRange(append.beforeSnapshot(), target.snapshot()))
                : java.util.Optional.<SnapshotRange>empty();
        if (!scan.schemaName().equals(physical.schema()) || !scan.tableName().equals(physical.table())
                || !binding.handle().incrementalRange().equals(range)
                || binding.state() != ReadSnapshotState.SNAPSHOT
                || binding.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || binding.schemaIdentity().isEmpty()
                || binding.snapshotId().orElse(-1) != target.snapshot()
                || !target.sourceIdentity().equals(binding.sourceIdentity())) {
            throw new IllegalStateException("Immutable materialization read lost exact source binding");
        }
        return selected;
    }

    /** The complete physical plan must have exactly one immutable scan per enrolled source. */
    public static void requireComplete(SnapshotReadFence fence, List<SplitSourceDescriptor> scans) {
        if (scans.size() != fence.sourceCount()) throw new IllegalStateException("Incomplete retained scan set");
        var names = new HashSet<String>();
        for (var scan : scans) {
            if (!names.add(name(scan))) throw new IllegalStateException("Duplicate scan in immutable read plan");
            require(fence, scan);
        }
    }

    /** An individual stage may enumerate a subset but cannot add or replace a source. */
    static RetainedReadSelection require(SnapshotReadFence fence, SplitSourceDescriptor scan) {
        var selected = fence.requireSource(name(scan));
        var binding = scan.readBinding().orElseThrow(
                () -> new IllegalStateException("Immutable snapshot read lost its compiled connector selection"));
        var physicalName = binding.declaration().metadata().table();
        if (!scan.schemaName().equals(physicalName.schema()) || !scan.tableName().equals(physicalName.table())
                || binding.handle().incrementalRange().isPresent()
                || binding.snapshotId().isEmpty() || binding.snapshotId().orElseThrow() != selected.snapshot()
                || !selected.sourceIdentity().equals(binding.sourceIdentity())) {
            throw new IllegalStateException("Immutable snapshot read lost exact source binding");
        }
        return selected;
    }

    private static String name(SplitSourceDescriptor scan) {
        return PlanningSnapshotSelectors.tableKey(scan.catalogName(), scan.schemaName(), scan.tableName());
    }
}
