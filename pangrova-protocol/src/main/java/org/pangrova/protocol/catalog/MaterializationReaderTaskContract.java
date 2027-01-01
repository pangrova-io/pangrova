package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.Expression;
import io.substrait.proto.Rel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** A published generation read is not an ordinary COUNT or a private refresh write. */
@Internal
public final class MaterializationReaderTaskContract {
    public static final ByteString MARKER = ByteString.copyFrom(new byte[] {(byte) 0xff, 'M', 'R', 'D'});
    private static final int PREFIX_BYTES = 4 + 32 + 32 + Long.BYTES;
    private static final Set<String> COMPARISONS = Set.of("equal", "not_equal", "lt", "lte", "gt", "gte");
    private static final Set<String> BOOLEANS = Set.of("and", "or");

    private MaterializationReaderTaskContract() {}

    public static boolean isCandidate(TaskRequest task) {
        // A dependency/interval writer reads a private generation under the signed write authority.
        // Ordinary writes into non-private sinks must still be denied access to these files.
        if (task.getTaskKind() == org.pangrova.protocol.v2.TaskKind.TASK_KIND_WRITE
                && MaterializationTaskContract.isPrivateOutput(task)) return false;
        return task.getSplitsList().stream().anyMatch(split ->
                split.getSourceId().toLowerCase(java.util.Locale.ROOT).contains(".__pangrova_materializations."));
    }

    /** Exact split and plan shape, independently checked by the accepting Worker. */
    public static ByteString prefix(TaskRequest task) {
        var split = ManagedReadPlan.requireEnvelope(task);
        if (!split.getSourceId().matches("[A-Za-z_][A-Za-z_0-9]*\\.__pangrova_materializations\\.__pangrova_mat_[a-f0-9]{32}")) {
            throw denied();
        }
        requirePlan(task.getSubstraitPlan(), split.getSourceId());
        return ByteString.copyFrom(ByteBuffer.allocate(PREFIX_BYTES)
                .put(MARKER.toByteArray()).put(task.getSubstraitPlanChecksum().getDigest().toByteArray())
                .put(IcebergReadTaskContract.revision(split))
                .putLong(split.getFileDetail().getIceberg().getSnapshotId()).array());
    }

    /** Commit the original pin and all immutable Native evidence in a dedicated task domain. */
    public static ByteString approval(TaskRequest task, byte[] intent, long pinRevision, String nativeHead,
            String metadataSha256, String rosterSha256, String membershipSha256) {
        if (intent.length == 0 || intent.length > 16 * 1024 || pinRevision <= 0) throw denied();
        var proof = ByteBuffer.allocate(PREFIX_BYTES + 2 + intent.length + Long.BYTES + 32 * 4);
        proof.put(prefix(task).toByteArray()).putShort((short) intent.length).put(intent).putLong(pinRevision);
        for (String value : new String[] {nativeHead, metadataSha256, rosterSha256, membershipSha256}) {
            Sha256Digests.requireSha256(value, "materialization reader task evidence");
            proof.put(HexFormat.of().parseHex(value));
        }
        var approval = ByteString.copyFrom(proof.array());
        require(task, approval);
        return approval;
    }

    /** Canonical full output field roster, independently decoded by the Worker from exact SDK bytes. */
    public static String rosterDigest(Map<Integer, String> fields) {
        if (fields.isEmpty() || fields.size() > 1024 || Set.copyOf(fields.values()).size() != fields.size()) throw denied();
        var digest = Sha256Digests.sha256();
        digest.update("PANGROVA-META-MATERIALIZATION-OUTPUT-ROSTER-V1\0".getBytes(StandardCharsets.US_ASCII));
        fields.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            byte[] name = entry.getValue().getBytes(StandardCharsets.UTF_8);
            if (entry.getKey() <= 0 || name.length == 0 || name.length > 256) throw denied();
            digest.update(ByteBuffer.allocate(Integer.BYTES + Short.BYTES).putInt(entry.getKey())
                    .putShort((short) name.length).array());
            digest.update(name);
        });
        return HexFormat.of().formatHex(digest.digest());
    }

    /** A Meta-selected original pin is necessary in addition to the physical shape. */
    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        if (!approval.startsWith(prefix(task)) || approval.size() <= PREFIX_BYTES + 2 + 8 + 32 * 4) throw denied();
        var body = approval.substring(PREFIX_BYTES).asReadOnlyByteBuffer();
        int length = Short.toUnsignedInt(body.getShort());
        if (length <= 0 || length > 16 * 1024 || length + Long.BYTES + 32 * 4 > body.remaining()) throw denied();
        var original = body.slice();
        original.limit(length);
        var attempt = task.getAttempt();
        var owner = attempt.getExecutionOwner();
        if (!frame(original).equals(attempt.getQueryOrJobId()) || !frame(original).equals(owner.getOwnerId())
                || !frame(original).equals(owner.getOwnerIncarnation())
                || original.remaining() < Long.BYTES || original.getLong() != owner.getFencingToken()) {
            throw denied();
        }
        if (original.remaining() < 32 + Long.BYTES + 32) throw denied();
        original.position(original.position() + 32 + Long.BYTES + 32);
        String tenant = frame(original);
        String principal = frame(original);
        if (!tenant.equals(task.getSecurity().getTenantId()) || !principal.equals(task.getSecurity().getPrincipal())
                || original.remaining() < Long.BYTES * 2 || original.getLong() <= 0) throw denied();
        long publication = original.getLong();
        if (publication < 0 || !frame(original).equals(tenant)
                || !frame(original).equals(task.getSplits(0).getCatalog().getCatalogName())
                || frame(original).equalsIgnoreCase("__pangrova_materializations")
                || frame(original).startsWith("__pangrova_mat_") || original.hasRemaining()) throw denied();
        body.position(body.position() + length);
        if (body.getLong() <= publication) throw denied();
        // The Worker receives a detached signed envelope after these exact
        // selection fields. Meta must verify that entire suffix and identity.
        for (int i = 0; i < 4; i++) {
            byte[] digest = new byte[32];
            body.get(digest);
            if (java.util.Arrays.equals(digest, new byte[32])) throw denied();
        }
        return CanonicalTaskAdmissionSeals.create(task);
    }

    /** Decode only after the exact task and detached MRD envelope have been validated. */
    public record OriginalSelection(ByteString intent, long publicationRevision, long pinRevision,
            String nativeHeadSha256, String metadataSha256, String rosterSha256, String membershipSha256) {}

    public static OriginalSelection selected(TaskRequest task, ByteString approval) {
        require(task, approval);
        var body = approval.substring(PREFIX_BYTES).asReadOnlyByteBuffer();
        int size = Short.toUnsignedInt(body.getShort());
        byte[] intent = new byte[size];
        body.get(intent);
        var original = ByteBuffer.wrap(intent);
        frame(original); frame(original); frame(original);
        original.position(original.position() + Long.BYTES + 32 + Long.BYTES + 32);
        frame(original); frame(original);
        original.getLong();
        long publication = original.getLong();
        long pin = body.getLong();
        return new OriginalSelection(ByteString.copyFrom(intent), publication, pin,
                digest(body), digest(body), digest(body), digest(body));
    }

    private static String digest(ByteBuffer bytes) {
        byte[] raw = new byte[32];
        bytes.get(raw);
        return HexFormat.of().formatHex(raw);
    }

    /** The task must address the exact ordered SDK table fields, not a caller-chosen base schema. */
    public static void requireOutputFields(TaskRequest task, java.util.List<String> original) {
        prefix(task);
        try {
            var plan = io.substrait.proto.Plan.parseFrom(task.getSubstraitPlan());
            var rel = plan.getRelations(0).getRoot().getInput();
            if (rel.hasProject()) rel = rel.getProject().getInput();
            if (rel.hasFilter()) rel = rel.getFilter().getInput();
            if (!rel.hasRead() || !rel.getRead().getBaseSchema().getNamesList().equals(original)) throw denied();
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw denied();
        }
    }

    private static String frame(ByteBuffer bytes) {
        if (bytes.remaining() < 2) throw denied();
        int length = Short.toUnsignedInt(bytes.getShort());
        if (length == 0 || length > bytes.remaining()) throw denied();
        byte[] text = new byte[length];
        bytes.get(text);
        var value = ByteString.copyFrom(text);
        if (!value.isValidUtf8()) throw denied();
        return value.toStringUtf8();
    }

    private static void requirePlan(ByteString bytes, String source) {
        var plan = ManagedReadPlan.parse(bytes);
        if (plan.getRelationsCount() != 1 || !plan.getRelations(0).hasRoot()
                || plan.hasAdvancedExtensions() || !plan.getUnknownFields().asMap().isEmpty()) throw denied();
        var urns = new HashMap<Integer, String>();
        for (var urn : plan.getExtensionUrnsList()) {
            if (urns.put(urn.getExtensionUrnAnchor(), urn.getUrn()) != null) throw denied();
        }
        var functions = new HashMap<Integer, String>();
        for (var extension : plan.getExtensionsList()) {
            if (!extension.hasExtensionFunction()) throw denied();
            var function = extension.getExtensionFunction();
            String urn = urns.get(function.getExtensionUrnReference());
            String name = function.getName().split(":", 2)[0];
            if (!(("extension:io.substrait:functions_comparison".equals(urn) && COMPARISONS.contains(name))
                    || ("extension:io.substrait:functions_boolean".equals(urn) && BOOLEANS.contains(name)))
                    || functions.put(function.getFunctionAnchor(), name) != null) {
                throw denied();
            }
        }
        var root = plan.getRelations(0).getRoot();
        Rel relation = root.getInput();
        io.substrait.proto.ProjectRel project = null;
        io.substrait.proto.FilterRel filter = null;
        if (relation.hasProject()) {
            project = relation.getProject();
            relation = project.getInput();
        }
        if (relation.hasFilter()) {
            filter = relation.getFilter();
            relation = filter.getInput();
        }
        if (!relation.hasRead()) throw denied();
        var read = relation.getRead();
        ManagedReadPlan.requireNamedTable(read, source);
        int fields = read.getBaseSchema().getNamesCount();
        if (fields <= 0 || root.getNamesCount() <= 0 || read.getCommon().hasEmit()) throw denied();
        if (filter != null) {
            if (filter.hasAdvancedExtension() || filter.getCommon().hasEmit()) throw denied();
            requirePredicate(filter.getCondition(), functions, fields, 0);
        }
        if (project != null) {
            if (project.hasAdvancedExtension() || project.getExpressionsCount() == 0) throw denied();
            for (var expression : project.getExpressionsList()) requireField(expression, fields);
            // Substrait ProjectRel produces input fields plus expressions; an
            // explicit emit may select only these bounded positions.
            var common = project.getCommon();
            int produced = fields + project.getExpressionsCount();
            if (common.hasEmit()) {
                if (common.getEmit().getOutputMappingCount() != root.getNamesCount()
                        || common.getEmit().getOutputMappingList().stream().anyMatch(
                                index -> index < 0 || index >= produced)) throw denied();
            } else if (root.getNamesCount() != fields + project.getExpressionsCount()) {
                throw denied();
            }
        } else if (root.getNamesCount() != fields) {
            throw denied();
        }
    }

    private static void requirePredicate(Expression expression, Map<Integer, String> functions, int fields, int depth) {
        if (depth >= 8 || !expression.hasScalarFunction()) throw denied();
        var call = expression.getScalarFunction();
        var name = functions.get(call.getFunctionReference());
        if (name == null || call.getArgumentsCount() != 2
                || call.getArgumentsList().stream().anyMatch(argument -> !argument.hasValue())) throw denied();
        var left = call.getArguments(0).getValue();
        var right = call.getArguments(1).getValue();
        if (BOOLEANS.contains(name)) {
            requirePredicate(left, functions, fields, depth + 1);
            requirePredicate(right, functions, fields, depth + 1);
        } else if (left.hasSelection() && right.hasLiteral()) {
            requireField(left, fields);
            requireLiteral(right);
        } else if (right.hasSelection() && left.hasLiteral()) {
            requireField(right, fields);
            requireLiteral(left);
        } else {
            throw denied();
        }
    }

    private static void requireLiteral(Expression expression) {
        switch (expression.getLiteral().getLiteralTypeCase()) {
            case BOOLEAN, I8, I16, I32, I64, FP32, FP64, STRING, DECIMAL -> { }
            default -> throw denied();
        }
    }

    private static void requireField(Expression expression, int fields) {
        if (!expression.hasSelection() || !expression.getSelection().hasRootReference()
                || !expression.getSelection().hasDirectReference()
                || !expression.getSelection().getDirectReference().hasStructField()) throw denied();
        var field = expression.getSelection().getDirectReference().getStructField();
        if (field.hasChild() || field.getField() < 0 || field.getField() >= fields) throw denied();
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one original pinned materialization output read");
    }
}
