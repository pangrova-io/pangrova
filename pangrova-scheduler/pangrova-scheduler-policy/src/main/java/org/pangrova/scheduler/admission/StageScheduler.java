package org.pangrova.scheduler.admission;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;

import org.pangrova.scheduler.api.enums.StageGraphDefect;
import org.pangrova.scheduler.api.exception.StageGraphException;

/**
 * Topological scheduler for stage DAGs. Produces dependency-first ordering with declared
 * output stages last, and is deterministic for a given declaration list so that the same
 * stage graph always yields the same dispatch order.
 */
public class StageScheduler {

    /**
     * Descriptor for a single stage in the DAG.
     *
     * @param stageId non-blank identifier, unique within the DAG
     * @param dependencyStageIds ids of stages that must finish first, each declared once
     * @param isOutput whether the stage produces plan output; it must then have no dependents
     */
    public record StageInfo(String stageId, List<String> dependencyStageIds, boolean isOutput) {
        public StageInfo {
            dependencyStageIds = List.copyOf(dependencyStageIds);
        }
    }

    /** Returns stages in topological order (dependency-first, declared outputs last). */
    public List<String> scheduleStages(List<StageInfo> stages) {
        Graph graph = Graph.of(stages);
        List<String> ordered = graph.topologicalOrder();
        Set<String> outputs = graph.outputIds();
        List<String> result = new ArrayList<>(ordered.size());
        // Only the declared-output-is-sink invariant makes this partition order-preserving:
        // a sink has no dependents, so deferring it cannot separate it from its consumers.
        ordered.stream().filter(id -> !outputs.contains(id)).forEach(result::add);
        ordered.stream().filter(outputs::contains).forEach(result::add);
        return List.copyOf(result);
    }

    /** Rejects a malformed stage DAG without producing an order. */
    public void validateDag(List<StageInfo> stages) {
        Graph.of(stages);
    }

    /** Validated stage graph with declaration-order adjacency. */
    private static final class Graph {
        private final List<String> ids;
        private final Map<String, Integer> positions;
        private final List<List<Integer>> dependents;
        private final int[] inDegree;
        private Set<String> outputs = Set.of();

        static Graph of(List<StageInfo> stages) {
            List<String> ids = new ArrayList<>(stages.size());
            Map<String, Integer> positions = new HashMap<>();
            for (StageInfo stage : stages) {
                if (stage == null) {
                    throw new StageGraphException(StageGraphDefect.MISSING_STAGE_ID,
                            "Stage DAG contains a null stage descriptor");
                }
                String id = stage.stageId();
                if (id == null || id.isBlank()) {
                    throw new StageGraphException(StageGraphDefect.MISSING_STAGE_ID,
                            "Stage DAG contains a stage without an identifier");
                }
                if (positions.put(id, ids.size()) != null) {
                    throw new StageGraphException(StageGraphDefect.DUPLICATE_STAGE_ID,
                            "Stage DAG declares stage " + id + " more than once");
                }
                ids.add(id);
            }
            for (StageInfo stage : stages) {
                for (String dependency : stage.dependencyStageIds()) {
                    if (dependency == null || dependency.isBlank()) {
                        throw new StageGraphException(StageGraphDefect.UNDECLARED_DEPENDENCY,
                                "Stage " + stage.stageId() + " declares a dependency without an identifier");
                    }
                    if (!positions.containsKey(dependency)) {
                        throw new StageGraphException(StageGraphDefect.UNDECLARED_DEPENDENCY,
                                "Stage " + stage.stageId() + " depends on undeclared stage " + dependency);
                    }
                }
            }
            Graph graph = new Graph(ids, positions);
            graph.connect(stages);
            graph.declareOutputs(stages);
            return graph;
        }

        private Graph(List<String> ids, Map<String, Integer> positions) {
            this.ids = ids;
            this.positions = positions;
            this.dependents = new ArrayList<>(ids.size());
            for (int i = 0; i < ids.size(); i++) {
                dependents.add(new ArrayList<>());
            }
            this.inDegree = new int[ids.size()];
        }

        private void connect(List<StageInfo> stages) {
            for (StageInfo stage : stages) {
                int to = positions.get(stage.stageId());
                Set<Integer> distinct = new HashSet<>();
                for (String dependency : stage.dependencyStageIds()) {
                    int from = positions.get(dependency);
                    if (from == to) {
                        throw new StageGraphException(StageGraphDefect.SELF_DEPENDENCY,
                                "Stage " + stage.stageId() + " depends on itself");
                    }
                    if (!distinct.add(from)) {
                        throw new StageGraphException(StageGraphDefect.DUPLICATE_DEPENDENCY,
                                "Stage " + stage.stageId() + " declares dependency " + dependency + " twice");
                    }
                    dependents.get(from).add(to);
                    inDegree[to]++;
                }
            }
        }

        private void declareOutputs(List<StageInfo> stages) {
            List<String> declared = new ArrayList<>();
            for (StageInfo stage : stages) {
                if (!stage.isOutput()) {
                    continue;
                }
                int index = positions.get(stage.stageId());
                if (!dependents.get(index).isEmpty()) {
                    throw new StageGraphException(StageGraphDefect.OUTPUT_NOT_SINK,
                            "Declared output stage " + stage.stageId() + " feeds stage " + ids.get(
                                    dependents.get(index).get(0)));
                }
                declared.add(stage.stageId());
            }
            outputs = Set.copyOf(declared);
        }

        private List<String> topologicalOrder() {
            int[] remaining = inDegree.clone();
            PriorityQueue<Integer> ready = new PriorityQueue<>(Comparator.naturalOrder());
            for (int index = 0; index < remaining.length; index++) {
                if (remaining[index] == 0) {
                    ready.add(index);
                }
            }
            List<String> ordered = new ArrayList<>(ids.size());
            while (!ready.isEmpty()) {
                int current = ready.poll();
                ordered.add(ids.get(current));
                for (int dependent : dependents.get(current)) {
                    if (--remaining[dependent] == 0) {
                        ready.add(dependent);
                    }
                }
            }
            if (ordered.size() != ids.size()) {
                List<String> participants = new ArrayList<>();
                for (int index = 0; index < remaining.length; index++) {
                    if (remaining[index] > 0) {
                        participants.add(ids.get(index));
                    }
                }
                throw new StageGraphException(StageGraphDefect.CYCLE,
                        "Stage DAG contains a cycle involving " + String.join(", ", participants));
            }
            return ordered;
        }

        private Set<String> outputIds() {
            return outputs;
        }
    }
}
