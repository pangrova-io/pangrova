package org.pangrova.coordinator.query.execution.split;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.pangrova.common.crypto.Sha256Digests;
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

    /** Captures only the actual protected INSERT read input, against previously retained source identities. */
    public static SnapshotReadFence captureInsertInput(Map<String, RetainedReadSelection> retained,
            PlannedQuery protectedInsert, SqlCompiler compiler) {
        PlannedQuery input = protectedInsert.insertReadInput();
        var fence = SnapshotReadFence.forSources(retained, Sha256Digests.sha256Hex(input.serializeValidated(compiler)));
        requireComplete(fence, input.splitSources());
        return fence;
    }

    /** Rechecks the same protected INSERT input at dispatch; a DML plan is not an ordinary SELECT plan. */
    public static void requireInsertInput(SnapshotReadFence fence, PlannedQuery protectedInsert, SqlCompiler compiler) {
        requirePlan(fence, protectedInsert.insertReadInput(), compiler);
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
