package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;

import io.substrait.proto.ExtensionSingleRel;
import io.substrait.proto.Plan;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.RetrievalSourceDetail;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TensorValue;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

/**
 * Extract the actual emitted vector, metric and visible K, not planner attributes or SQL
 * substrings.
 */
final class NativeAnnTaskPlan {
    private NativeAnnTaskPlan() {}

    static ByteString query(TaskRequest task, OperatorBinding op) {
        var list = new ArrayList<RetrievalSourceDetail>();
        try {
            var plan = Plan.parseFrom(task.getSubstraitPlan());
            if (plan.getRelationsCount() != 1) throw denied();
            collect(plan, list, 0);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Invalid original ANN Substrait", e);
        }
        if (list.size() != 1) throw denied();
        var d = list.get(0);
        var contract = d.getOutputContract();
        var policy = op.getExecutionPolicy();
        if (!d.getPlanNodeId().equals(op.getPlanNodeId())
                || d.getSourceId().isBlank()
                || !d.getInvocation().getCapability().equals(op.getCapability())
                || d.getInvocation().getArgumentsCount() != 1
                || !d.getInvocation().getArguments(0).getName().equals("score")
                || !d.getInvocation().getArguments(0).hasExpression()
                || d.getOutputLimit() < 1
                || d.getOutputLimit() > 4096
                || d.getCandidateLimit() < d.getOutputLimit()
                || d.getOutputLimit() != policy.getApproximation().getRecallK()
                || d.getCandidateLimit() != policy.getApproximation().getCandidateLimit()
                || policy.getFallbackPolicy()
                        != org.pangrova.protocol.v2.FallbackPolicy.FALLBACK_POLICY_FORBID
                || contract.getSchemaVersion() != 2
                || d.getInvocation().getOptionsCount() != 3) throw denied();
        var opts = new HashMap<String, org.pangrova.protocol.v2.TypedValue>();
        for (var o : d.getInvocation().getOptionsList()) {
            if (opts.put(o.getName(), o.getValue()) != null) throw denied();
        }
        String param =
                op.getCapability().equals(BuiltInCapabilityCatalog.hnswRetrievalPlanRef())
                        ? "ef_search"
                        : op.getCapability()
                                        .equals(BuiltInCapabilityCatalog.ivfPqRetrievalPlanRef())
                                ? "nprobes"
                                : "search_list_size";
        if (!opts.containsKey("query_vector")
                || !opts.containsKey("metric")
                || !opts.containsKey(param)
                || opts.get(param).getInt64Value() <= 0) throw denied();
        var t = opts.get("query_vector").getTensorValue();
        var packed = t.getPackedLittleEndianValues();
        if (t.getElementType() != TensorValue.ElementType.ELEMENT_TYPE_FLOAT32
                || t.getShapeCount() != 1
                || t.getShape(0) <= 0
                || t.getShape(0) > 2048
                || packed.size() != 4 * t.getShape(0)) throw denied();
        var floats = packed.asReadOnlyByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
        while (floats.hasRemaining()) if (!Float.isFinite(floats.getFloat())) throw denied();
        int metric =
                switch (opts.get("metric").getStringValue()) {
                    case "L2" -> 1;
                    case "COSINE" -> 2;
                    default -> throw denied();
                };
        var md = Sha256Digests.sha256();
        md.update("PANGROVA-ANN-ORIGINAL-QUERY-V1\0".getBytes(StandardCharsets.US_ASCII));
        md.update((byte) metric);
        md.update(
                ByteBuffer.allocate(4)
                        .putShort((short) d.getOutputLimit())
                        .putShort((short) t.getShape(0))
                        .array());
        md.update(packed.asReadOnlyByteBuffer());
        return ByteString.copyFrom(md.digest());
    }

    private static void collect(Message m, List<RetrievalSourceDetail> out, int depth)
            throws InvalidProtocolBufferException {
        if (depth > 96 || out.size() > 1) throw denied();
        if (m instanceof ExtensionSingleRel x) {
            if (!x.getDetail().is(RelationDetailEnvelope.class)) throw denied();
            var e = x.getDetail().unpack(RelationDetailEnvelope.class);
            if (!e.hasRetrievalSource()) throw denied();
            out.add(e.getRetrievalSource());
        }
        for (var f : m.getAllFields().entrySet()) {
            if (f.getKey().getJavaType()
                    != com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE) continue;
            if (f.getKey().isRepeated()) {
                for (Object x : (List<?>) f.getValue()) collect((Message) x, out, depth + 1);
            } else collect((Message) f.getValue(), out, depth + 1);
        }
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Not the original bounded physical ANN operation");
    }
}
