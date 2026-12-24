package org.pangrova.protocol.catalog;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Canonical private generated input proof shape; no Worker role or provider access is granted here. */
@Internal
public final class GeneratedInputWitnessReadContract {
    public static final int MAX_ROWS = 4096;
    public static final long MAX_READ_BYTES = 64L * 1024 * 1024;
    private static final int MAX_SOURCE_ID_BYTES = 2048;
    private static final Type.Nullability REQUIRED = Type.Nullability.NULLABILITY_REQUIRED;
    private static final NamedStruct OUTPUT = NamedStruct.newBuilder()
            .addNames("source_object_id").addNames("ordinal").addNames("physical_position")
            .addNames("input_sha256").addNames("input_present").addNames("output_present")
            .setStruct(Type.Struct.newBuilder().setNullability(REQUIRED)
                    .addTypes(Type.newBuilder().setString(Type.String.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setBinary(Type.Binary.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(REQUIRED)))
                    .addTypes(Type.newBuilder().setBool(Type.Boolean.newBuilder().setNullability(REQUIRED))))
            .build();

    private GeneratedInputWitnessReadContract() {}

    public static NamedStruct outputSchema() {
        return OUTPUT.toBuilder().build();
    }

    /** Construct the fixed complete leaf from the original materialized publication. */
    public static GeneratedInputWitnessReadDetail detail(String node, ArtifactBinding original) {
        var prepared = prepare(original);
        var detail = GeneratedInputWitnessReadDetail.newBuilder().setPlanNodeId(node).setArtifact(original)
                .setRowCount(prepared.rows()).setObjectReadBytes(prepared.bytes()).setOutputSchema(OUTPUT).build();
        requireDetail(detail);
        return detail;
    }

    /** Validate the exact immutable input and output contract, without granting storage authority. */
    public static Prepared requireDetail(GeneratedInputWitnessReadDetail detail) {
        if (!detail.getUnknownFields().asMap().isEmpty() || detail.getPlanNodeId().isBlank()
                || detail.getPlanNodeId().length() > 128 || !detail.hasArtifact()
                || !OUTPUT.equals(detail.getOutputSchema())) {
            throw invalid("Generated input proof requires its fixed canonical result schema");
        }
        var prepared = prepare(detail.getArtifact());
        var dimensions = detail.getArtifact().getPropertiesList().stream()
                .filter(property -> property.getName().equals("vector_dimension")).toList();
        if (dimensions.size() != 1 || !dimensions.get(0).getValue().hasInt64Value()
                || dimensions.get(0).getValue().getInt64Value() <= 0
                || dimensions.get(0).getValue().getInt64Value() > VectorLogicalType.MAX_DIMENSION) {
            throw invalid("Generated input proof has no exact original vector dimension");
        }
        if (prepared.rows() != detail.getRowCount() || prepared.bytes() != detail.getObjectReadBytes()) {
            throw invalid("Generated input proof differs from its original artifact extent");
        }
        return prepared;
    }

    /** Freeze the single private direct leaf in its canonical plan encoding. */
    public static Plan plan(GeneratedInputWitnessReadDetail detail) {
        requireDetail(detail);
        var envelope = RelationDetailEnvelope.newBuilder().setSchemaVersion(1)
                .setGeneratedInputWitnessRead(detail).build();
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build()).addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().addAllNames(OUTPUT.getNamesList()).setInput(Rel.newBuilder()
                        .setExtensionLeaf(ExtensionLeafRel.newBuilder().setDetail(Any.pack(envelope)))))).build();
    }

    /** Identify the direct private leaf and reject a contradictory canonical plan. */
    public static Optional<GeneratedInputWitnessReadDetail> directLeaf(TaskRequest task) {
        if (task.getSubstraitPlan().isEmpty()) return Optional.empty();
        try {
            var candidate = Plan.parseFrom(task.getSubstraitPlan());
            if (candidate.getRelationsCount() != 1 || !candidate.getRelations(0).hasRoot()
                    || !candidate.getRelations(0).getRoot().getInput().hasExtensionLeaf()) {
                return Optional.empty();
            }
            var any = candidate.getRelations(0).getRoot().getInput().getExtensionLeaf().getDetail();
            if (!any.is(RelationDetailEnvelope.class)) return Optional.empty();
            var envelope = any.unpack(RelationDetailEnvelope.class);
            if (!envelope.hasGeneratedInputWitnessRead()) return Optional.empty();
            var detail = envelope.getGeneratedInputWitnessRead();
            if (!plan(detail).equals(candidate)) {
                throw invalid("Generated input proof requires one canonical direct result leaf");
            }
            return Optional.of(detail);
        } catch (InvalidProtocolBufferException malformed) {
            // Ordinary opaque task plans have their own canonical validation.
            return Optional.empty();
        }
    }

    /** Verify the actual original task supplied by its separately enrolled Worker role. */
    public static GeneratedInputWitnessReadDetail requireOriginal(TaskRequest task,
            String tenant, String principal, WorkerExecutionIdentity worker, ArtifactBinding original) {
        CanonicalTaskRequests.validateForAdmission(task);
        var detail = directLeaf(task).orElseThrow(() -> invalid("Missing original generated input proof leaf"));
        if (!sameOwner(task, tenant, principal, worker) || !directReadOnly(task)
                || !noOtherInputs(task) || !exactGrant(task, detail) || !detail.getArtifact().equals(original)) {
            throw invalid("Generated input proof task differs from its original owner, direct read or budget");
        }
        return detail;
    }

    private static boolean sameOwner(TaskRequest task, String tenant, String principal,
            WorkerExecutionIdentity worker) {
        var attempt = task.getAttempt();
        return tenant != null && !tenant.isBlank() && tenant.equals(task.getSecurity().getTenantId())
                && principal != null && !principal.isBlank() && principal.equals(task.getSecurity().getPrincipal())
                && worker.toProto().equals(attempt.getWorkerExecutionIdentity())
                && attempt.getFencingToken() > 0 && attempt.getStageId() == 0 && attempt.getPartitionId() == 0;
    }

    private static boolean directReadOnly(TaskRequest task) {
        var options = task.getExecutionOptions();
        return task.getTaskKind() == TaskKind.TASK_KIND_READ && options.getDirectResultOutput()
                && task.getUnknownFields().asMap().isEmpty() && options.getUnknownFields().asMap().isEmpty()
                && !options.hasWrite() && !options.hasShuffle() && options.getSessionPropertiesMap().isEmpty()
                && !task.hasCdcIngest() && !task.hasFunctionRequirements() && !task.hasCopySourceStagingCommandSha256()
                && !task.hasCompactionStage() && !task.hasLanceOssTensorSnapshot();
    }

    private static boolean noOtherInputs(TaskRequest task) {
        return task.getBuildKeyOrdinalsCount() == 0 && task.getSchemaDescriptorsCount() == 0
                && task.getSplitsCount() == 0 && task.getOperatorBindingsCount() == 0
                && task.getExchangeInputsCount() == 0 && task.getInitialRuntimeFiltersCount() == 0
                && task.getResultColumnTypesCount() == 0;
    }

    private static boolean exactGrant(TaskRequest task, GeneratedInputWitnessReadDetail detail) {
        var grant = task.getResourceGrant();
        return grant.getObjectStoreReadBytes() == detail.getObjectReadBytes()
                && grant.getFillKeys() == detail.getRowCount() && grant.getObjectStoreWriteBytes() == 0
                && grant.getProviderConcurrency() == 0 && grant.getProviderAttempts() == 0
                && grant.getProviderItems() == 0 && grant.getProviderRequestBytes() == 0
                && grant.getProviderResponseBytes() == 0 && grant.getMediaBytes() == 0
                && grant.getShuffleSendBytes() == 0 && grant.getShuffleReceiveBytes() == 0;
    }

    /** The original resolver's complete signed binding, not authorization to read it. */
    public record Prepared(ArtifactBinding original, long rows, long bytes, Map<String, Pair> pairs) {
        public Prepared {
            pairs = Map.copyOf(pairs);
        }
    }

    /** Validate complete bounded original object pairs before constructing a read request. */
    public static Prepared prepare(ArtifactBinding original) {
        Objects.requireNonNull(original);
        requireOriginal(original);
        if (original.getSplitObjectsCount() == 0 || original.getSplitObjectsCount() > 2 * MAX_ROWS) {
            throw invalid("Native input proof requires bounded original artifact pairs");
        }
        var pairs = originalPairs(original);
        long rows = 0;
        long bytes = 0;
        for (var pair : pairs.values()) {
            rows += pair.values().getRowCount();
            for (var object : List.of(pair.values(), pair.locators())) {
                if (object.getSizeBytes() > MAX_READ_BYTES - bytes) {
                    throw invalid("Native input proof exceeds its exact object read budget");
                }
                bytes += object.getSizeBytes();
            }
        }
        return new Prepared(original, rows, bytes, pairs);
    }

    private static void requireOriginal(ArtifactBinding original) {
        if (!original.getUnknownFields().asMap().isEmpty()
                || !"GENERATED_COLUMN_VALUES".equals(original.getArtifactType())
                || !original.getFormat().equals(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                || original.getFormat().getMajorVersion() != 3
                || !original.getRowLocator().equals(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                || !exactDigest(original.getReadEpoch()) || !boundedId(original.getArtifactId())
                || !exactDigest(original.getGeneration()) || !boundedId(original.getSourceId())
                || !boundedId(original.getSourceSnapshot()) || !checksum(original.getManifestChecksum())
                || !Sha256Digests.equalSha256(original.getReadEpoch(),
                        HexFormat.of().formatHex(original.getManifestChecksum().getDigest().toByteArray()))) {
            throw invalid("Native input roster requires exact v3 original published generation");
        }
        PublishedGenerationBindingChecksum.verify(original);
        if (original.hasOriginalIndexStorage()) {
            throw invalid("Native input proof cannot borrow original index storage authority");
        }
    }

    private static Map<String, Pair> originalPairs(ArtifactBinding original) {
        var values = new HashMap<String, ArtifactObject>();
        var locators = new HashMap<String, ArtifactObject>();
        var ids = new HashSet<String>();
        long rows = 0;
        for (var object : original.getSplitObjectsList()) {
            requireOriginalObject(object, ids);
            requireStorageIdentity(original, object);
            if (object.getObjectRole().equals("GENERATED_VALUES") && object.getOrdinal() == 0) {
                rows += object.getRowCount();
                if (rows > MAX_ROWS || values.putIfAbsent(object.getSourceObjectId(), object) != null) {
                    throw invalid("Native input roster has duplicate or oversized original vector objects");
                }
            } else if (object.getObjectRole().equals("ROW_LOCATORS") && object.getOrdinal() == 1) {
                if (locators.putIfAbsent(object.getSourceObjectId(), object) != null) {
                    throw invalid("Native input roster has duplicate original locator objects");
                }
            } else {
                throw invalid("Native input roster has an unknown object role");
            }
        }
        if (values.isEmpty() || !values.keySet().equals(locators.keySet())) {
            throw invalid("Native input roster lacks an original object pair");
        }
        var result = new HashMap<String, Pair>();
        values.forEach((source, value) -> {
            var position = locators.get(source);
            if (position.getRowCount() != value.getRowCount()) {
                throw invalid("Native input roster original object rows disagree");
            }
            if (original.hasOriginalGeneratedValuesStorage()) {
                org.pangrova.protocol.storage.GeneratedValueOutputStorageContract.requirePublishedPair(
                        original.getOriginalGeneratedValuesStorage(), List.of(value, position));
            }
            result.put(source, new Pair(value, position));
        });
        return result;
    }

    private static void requireOriginalObject(ArtifactObject object, java.util.Set<String> ids) {
        if (!object.getUnknownFields().asMap().isEmpty()
                || !boundedId(object.getSourceObjectId()) || !boundedId(object.getObjectId())
                || !ids.add(object.getObjectId()) || object.getRowCount() <= 0
                || object.getRowCount() > MAX_ROWS || object.getSizeBytes() <= 0
                || !checksum(object.getChecksum())
                || object.getScope() != ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT) {
            throw invalid("Native input roster has malformed original object identity or extent");
        }
    }

    private static void requireStorageIdentity(ArtifactBinding original, ArtifactObject object) {
        if (original.hasOriginalGeneratedValuesStorage()) {
            org.pangrova.protocol.storage.GeneratedValueOutputStorageContract.requirePublishedObject(
                    original.getOriginalGeneratedValuesStorage(), object);
            return;
        }
        String location = object.getOpaqueUri();
        if (location.startsWith("s3://") || location.startsWith("oss://")) {
            // The existing signed index scope is not authority for generated values.
            // Remote generated proof remains closed until its own exact output/read grant exists.
            throw invalid("Native remote input proof requires its original qualified provider version");
        }
        // This only validates the shape of the original local object reference.
        // The actual Worker materialization must still authorize the local root.
        var path = location.startsWith("file:") ? java.nio.file.Path.of(java.net.URI.create(location))
                : java.nio.file.Path.of(location);
        if (!path.isAbsolute() || !path.normalize().equals(path)) {
            throw invalid("Native input proof requires a qualified remote or original absolute local object");
        }
    }

    private static boolean checksum(Checksum value) {
        return value.getAlgorithm() == Checksum.Algorithm.ALGORITHM_SHA256 && value.getDigest().size() == 32;
    }

    private static boolean boundedId(String id) {
        return id != null && !id.isBlank() && StandardCharsets.UTF_8.newEncoder().canEncode(id)
                && id.getBytes(StandardCharsets.UTF_8).length <= MAX_SOURCE_ID_BYTES;
    }

    private static boolean exactDigest(String value) {
        return Sha256Digests.isSha256Hex(value);
    }

    public record Pair(ArtifactObject values, ArtifactObject locators) {}

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }
}
