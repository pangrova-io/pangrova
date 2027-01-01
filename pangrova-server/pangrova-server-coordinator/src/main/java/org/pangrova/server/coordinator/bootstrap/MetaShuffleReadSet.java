package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.coordinator.query.execution.split.StageSplitSource.ExchangeStage;
import org.pangrova.metastore.client.ReadTaskApproval;
import org.pangrova.protocol.catalog.RemoteShuffleAdmission;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.lifecycle.QueryStateMachine;

import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Query-local, immutable cut of the authorized leaves. A stage cannot borrow a sibling's input. */
final class MetaShuffleReadSet implements QueryStateMachine.ExchangeReadPlan {
    private final Map<Integer, List<Integer>> dependencies;
    private final Map<Integer, MetaShuffleReadEvidence> producers;
    private final MetaShuffleReadEvidence first;

    private MetaShuffleReadSet(Map<Integer, List<Integer>> dependencies,
            Map<Integer, MetaShuffleReadEvidence> producers) {
        this.dependencies = dependencies;
        this.producers = Map.copyOf(producers);
        if (producers.isEmpty() || producers.size() > 16) throw changed();
        first = producers.values().iterator().next();
        var ids = new HashSet<java.util.UUID>();
        var roots = new HashSet<String>();
        var names = new HashSet<String>();
        var memberships = new HashSet<String>();
        for (var source : producers.values()) {
            var selected = source.selection();
            if (!source.session().equals(first.session())
                    || !selected.tenant().equals(selection().tenant())
                    || !selected.principal().equals(selection().principal())
                    || selected.authorizationRevision() != selection().authorizationRevision()
                    || source.input().nativeEvidence().isEmpty()
                    || !ids.add(source.input().uuid()) || !roots.add(source.input().table().location())
                    || !names.add(source.splits().get(0).getSourceId())
                    || !memberships.add(source.input().membershipSha256().orElseThrow())) {
                throw changed();
            }
        }
    }

    static MetaShuffleReadSet producer(ExchangeStage stage, MetaShuffleReadEvidence source) {
        return new MetaShuffleReadSet(stage.dependencies(), Map.of(stage.producer(), source));
    }

    /** The successor receives the recompiled, retained input set. It may never issue another leaf. */
    static QueryStateMachine.SelectedReadPlan recovered(List<ExchangeStage> stages,
            List<MetaShuffleReadEvidence> sources) {
        if (sources.size() == 1 && stages.isEmpty()) return sources.get(0);
        if (sources.isEmpty() || stages.size() != sources.size()) throw changed();
        var graph = stages.get(0).dependencies();
        var roster = new HashMap<Integer, MetaShuffleReadEvidence>();
        for (int i = 0; i < sources.size(); i++) {
            var stage = stages.get(i);
            if (!graph.equals(stage.dependencies()) || roster.putIfAbsent(stage.producer(), sources.get(i)) != null) {
                throw changed();
            }
        }
        if (graph.values().stream().filter(List::isEmpty).count() != roster.size()) throw changed();
        return new MetaShuffleReadSet(graph, roster);
    }

    @Override public SelectedTableRead selection() {
        return first.selection();
    }

    @Override public MetaShuffleReadSet include(QueryStateMachine.ExchangeReadPlan producer) {
        if (!(producer instanceof MetaShuffleReadSet next) || dependencies.isEmpty()
                || !dependencies.equals(next.dependencies) || next.producers.size() != 1) throw changed();
        var combined = new HashMap<>(producers);
        next.producers.forEach((stage, source) -> {
            if (combined.putIfAbsent(stage, source) != null) throw changed();
        });
        return new MetaShuffleReadSet(dependencies, combined);
    }

    static Optional<SqlSessionState.Selection> session(QueryStateMachine.SelectedReadPlan plan) {
        return plan instanceof MetaShuffleReadSet group ? group.first.session() : MetaShuffleReadEvidence.require(plan).session();
    }

    static Inputs require(QueryStateMachine.SelectedReadPlan plan, TaskRequest task) {
        if (!(plan instanceof MetaShuffleReadSet group)) {
            return new Inputs(List.of(MetaShuffleReadEvidence.require(plan)));
        }
        var stage = task.getAttempt().getStageId();
        var parents = group.dependencies.get(stage);
        if (parents == null || !Set.copyOf(parents).equals(RemoteShuffleAdmission.upstreamStages(task))) {
            throw changed();
        }
        var pending = new ArrayDeque<Integer>();
        var visited = new HashSet<Integer>();
        var originals = new java.util.ArrayList<MetaShuffleReadEvidence>();
        pending.add(stage);
        while (!pending.isEmpty()) {
            var id = pending.remove();
            if (!visited.add(id)) continue;
            var upstream = group.dependencies.get(id);
            if (upstream == null) throw changed();
            if (upstream.isEmpty()) {
                var original = group.producers.get(id);
                if (original == null) throw changed();
                originals.add(original);
            } else {
                pending.addAll(upstream);
            }
        }
        if (task.getExecutionOptions().getDirectResultOutput()
                && originals.size() != group.dependencies.values().stream().filter(List::isEmpty).count()) {
            throw changed();
        }
        return new Inputs(originals);
    }

    record Inputs(List<MetaShuffleReadEvidence> sources) {
        Inputs {
            if (sources.isEmpty() || sources.size() > 16) throw changed();
            sources = sources.stream().sorted(Comparator.comparing(source -> source.input().uuid().toString())).toList();
        }

        Optional<SqlSessionState.Selection> session() {
            return sources.get(0).session();
        }

        String planSha256() {
            if (sources.size() != 1) throw changed();
            return sources.get(0).planSha256();
        }

        ByteString approval(TaskRequest task, ByteString worker, int port) {
            if (sources.size() == 1) return sources.get(0).approval(task, worker, port);
            return ReadTaskApproval.nativeShuffleConsumer(task, sources.stream()
                    .map(source -> new ReadTaskApproval.ShuffleInput(
                            source.target(), source.input(), source.splits().get(0))).toList(), worker, port);
        }
    }

    private static SecurityException changed() {
        return new SecurityException("Missing or changed remote Shuffle input graph");
    }
}
