package org.pangrova.protocol.retrieval;

import com.google.protobuf.Message;
import io.substrait.proto.Plan;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/** MATCH/BM25_SCORE are logical retrieval markers, not executable Native UDFs. */
@Internal
public final class FullTextRetrievalMarkers {

    private static final String SCORE = "bm25_score";

    private FullTextRetrievalMarkers() {}

    /** Returns whether a function name belongs to the typed full-text protocol. */
    public static boolean isMarker(String name) {
        String normalized = name.toLowerCase(Locale.ROOT);
        return normalized.equals("match") || normalized.equals(SCORE);
    }

    // Native resolves every declaration, even unused ones. A structural score has no
    // callable implementation. Check the original anchor map before discarding it so
    // an unresolved reference cannot disappear from the full-text validation pass.
    static void retireMaterializedScores(Plan.Builder plan, Map<Integer, String> functions) {
        for (var relation : plan.getRelationsList()) {
            requireResolved(relation, functions);
        }
        for (int i = plan.getExtensionsCount() - 1; i >= 0; i--) {
            var declaration = plan.getExtensions(i);
            if (declaration.hasExtensionFunction()
                    && SCORE.equals(functions.get(declaration.getExtensionFunction().getFunctionAnchor()))) {
                plan.removeExtensions(i);
            }
        }
    }

    /** A bound execution plan cannot retain logical invocations or a structural score declaration. */
    public static void requireResolved(byte[] planBytes) {
        try {
            Plan plan = SubstraitPlanCodec.parse(planBytes);
            var functions = SubstraitFunctionNames.index(plan);
            for (var relation : plan.getRelationsList()) {
                requireResolved(relation, functions);
            }
            if (functions.containsValue(SCORE)) {
                throw new IllegalArgumentException("Unresolved full-text retrieval marker declaration: " + SCORE);
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Invalid bound full-text retrieval plan", failure);
        }
    }

    private static void requireResolved(Message message, Map<Integer, String> functions) {
        var reference = message.getDescriptorForType().findFieldByName("function_reference");
        if (reference != null && message.getField(reference) instanceof Integer anchor) {
            String name = functions.get(anchor);
            if (name != null && isMarker(name)) {
                throw new IllegalArgumentException("Unresolved full-text retrieval marker: " + name);
            }
        }
        for (Object field : message.getAllFields().values()) {
            if (field instanceof Message child) {
                requireResolved(child, functions);
            } else if (field instanceof List<?> children) {
                for (Object value : children) {
                    if (value instanceof Message child) {
                        requireResolved(child, functions);
                    }
                }
            }
        }
    }
}
