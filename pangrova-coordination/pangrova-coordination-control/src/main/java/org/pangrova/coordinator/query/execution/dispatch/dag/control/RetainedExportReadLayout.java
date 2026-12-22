package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import com.google.protobuf.ByteString;
import org.pangrova.generation.api.graph.GenerationStageGraph.StagePlan;
import org.pangrova.planner.substrait.CompiledScanSchemas;
import org.pangrova.protocol.v2.DataSplit;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Joins actual frozen ReadRel sites to the stage allocator rather than inferring inputs from outputs. */
final class RetainedExportReadLayout {
    private final Map<String, ByteString> schemas;
    private final boolean complete;

    private RetainedExportReadLayout(Map<String, ByteString> schemas, boolean complete) {
        this.schemas = Map.copyOf(schemas);
        this.complete = complete;
    }

    /** Freeze exact base schemas once per stage, including all named read occurrences. */
    static RetainedExportReadLayout freeze(StagePlan stage, byte[] bytes) {
        var schemas = new HashMap<String, ByteString>();
        boolean complete = true;
        for (var occurrence : CompiledScanSchemas.occurrences(bytes)) {
            var read = occurrence.read();
            var schema = read.getBaseSchema().toByteString();
            var previous = schemas.putIfAbsent(occurrence.sourceId(), schema);
            complete &= read.hasBaseSchema() && (previous == null || previous.equals(schema));
        }
        return new RetainedExportReadLayout(schemas,
                complete && schemas.keySet().equals(Set.copyOf(stage.sourceKeys())));
    }

    void requireLocalSplits(List<DataSplit> splits) {
        if (!complete) {
            throw new IllegalArgumentException("Retained export reads differ from its frozen stage allocation");
        }
        // Exchange-only stages legitimately have no local reads. Repeated same-source
        // reads retain their existing shared allocation; this is not an occurrence allocator.
        for (var split : splits) {
            if (!schemas.containsKey(split.getSourceId())) {
                throw new IllegalArgumentException("Retained export split has no original local stage read");
            }
        }
    }
}
