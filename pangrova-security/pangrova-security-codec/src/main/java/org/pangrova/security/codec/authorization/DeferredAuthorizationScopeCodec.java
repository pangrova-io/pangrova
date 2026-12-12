package org.pangrova.security.codec.authorization;

import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.pangrova.security.api.enums.Privilege;

/** Canonical metadata encoding of exact deferred permissions, without credentials or identity groups. */
public final class DeferredAuthorizationScopeCodec {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final int MAX_BYTES = 1024 * 1024;
    private static final int MAX_SYNC_SOURCE_ORDINALS = 4_096;
    private static final Set<String> SCOPE_FIELDS = Set.of("permissions", "definition");
    private static final Set<String> REALTIME_CREATE_SCOPE_FIELDS = Set.of(
            "permissions", "definition", "originalRealtimeCreate");
    private static final Set<String> PERMISSION_FIELDS = Set.of(
            "catalog", "schema", "table", "columns", "privilege", "readMode", "rowFilter", "columnMasks");
    private static final Set<String> DEFINITION_FIELDS = Set.of(
            "catalog", "schema", "table", "schemaSha256", "generatedColumnsSha256", "hasGeneratedColumns", "models");
    private static final Set<String> SYNCHRONOUS_DEFINITION_FIELDS = Set.of("catalog", "schema", "table",
            "schemaSha256", "generatedColumnsSha256", "hasGeneratedColumns", "models", "synchronousWrite");
    private static final Set<String> SYNC_FIELDS = Set.of(
            "executionId", "planSha256", "targets", "qualification", "completion");
    private static final Set<String> SYNC_TARGET_FIELDS = Set.of("column", "ordinal", "vectorDimension",
            "logicalModelName", "invocationId", "sourceOrdinals");
    private static final Set<String> SYNC_QUALIFICATION_FIELDS = Set.of("coordinatorArtifactSha256",
            "acceptanceEvidenceSha256", "nativeInventorySha256", "format");
    private static final Set<String> SYNC_COMPLETION_FIELDS = Set.of("taskId", "planEpoch", "attemptId",
            "fencingToken", "taskRequestSha256", "nativeReportSha256", "outputManifestSha256");
    private static final Set<String> MODEL_FIELDS = Set.of(
            "logicalName", "incarnation", "configurationVersion", "deploymentVersion", "signature");

    private DeferredAuthorizationScopeCodec() {}

    /** Returns a digest of the canonical exact permissions and observed policy content. */
    public static String sha256(DeferredAuthorizationScope scope) {
        return Sha256Digests.sha256Hex(encode(scope));
    }

    /** Builds one receipt from the same scope observation, without a second connector lookup. */
    public static org.pangrova.connector.api.commit.WriteAuthorizationReceipt encodeWriteReceipt(
            DeferredAuthorizationScope scope) {
        var declaration = scope.definitionSnapshot().orElseThrow(() -> new IllegalArgumentException(
                "A write receipt requires its actual connector definition snapshot")).declaration();
        return new org.pangrova.connector.api.commit.WriteAuthorizationReceipt(encode(scope), declaration);
    }

    /** Restores the declaration from the sole persisted scope, rejecting historical unscoped write records. */
    public static org.pangrova.connector.api.commit.WriteAuthorizationReceipt decodeWriteReceipt(byte[] bytes) {
        var scope = decode(bytes);
        var receipt = encodeWriteReceipt(scope);
        if (!java.util.Arrays.equals(receipt.authorizationScope(), bytes)) {
            throw new IllegalArgumentException("Write receipt must use canonical exact authority encoding");
        }
        return receipt;
    }

    /** Retains original CREATE identity without changing the resolved authorization or definition. */
    public static org.pangrova.connector.api.commit.WriteAuthorizationReceipt withOriginalRealtimeCreate(
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt,
            org.pangrova.security.api.authorization.OriginalRealtimeCreateWrite original) {
        var scope = decode(receipt.authorizationScope());
        if (!encodeWriteReceipt(scope).equals(receipt)
                || scope.originalRealtimeCreate().filter(value -> !value.equals(original)).isPresent()) {
            throw new IllegalArgumentException("Original realtime CREATE differs from the retained write receipt");
        }
        return encodeWriteReceipt(new DeferredAuthorizationScope(
                scope.permissions(), scope.definitionSnapshot(), Optional.of(original)));
    }

    /** Reopens only the separately typed provenance from the canonical existing write receipt. */
    public static Optional<org.pangrova.security.api.authorization.OriginalRealtimeCreateWrite> originalRealtimeCreate(
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt) {
        var scope = decode(receipt.authorizationScope());
        if (!encodeWriteReceipt(scope).equals(receipt)) {
            throw new IllegalArgumentException("Original realtime CREATE requires a canonical write receipt");
        }
        return scope.originalRealtimeCreate();
    }

    /** Reads the typed synchronous write from the exact encoded original receipt, without any metadata lookup. */
    public static Optional<SynchronousGeneratedWrite> synchronousWrite(
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt) {
        var scope = decode(receipt.authorizationScope());
        var definition = scope.definitionSnapshot().orElseThrow();
        if (!definition.declaration().equals(receipt.declaration())
                || !encodeWriteReceipt(scope).equals(receipt)) {
            throw new IllegalArgumentException("Write receipt differs from its canonical original declaration");
        }
        return definition.synchronousWrite();
    }

    /** Adds only the actual joined Native completion to the existing admitted write scope. */
    public static org.pangrova.connector.api.commit.WriteAuthorizationReceipt completeSynchronousWrite(
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt,
            SynchronousGeneratedWrite.Completion completion) {
        var original = synchronousWrite(receipt).orElseThrow(() ->
                new IllegalArgumentException("Original write has no synchronous generated plan"));
        var scope = decode(receipt.authorizationScope());
        var definition = scope.definitionSnapshot().orElseThrow();
        return encodeWriteReceipt(new DeferredAuthorizationScope(scope.permissions(), Optional.of(
                new DeferredAuthorizationScope.DefinitionSnapshot(definition.declaration(), definition.models(),
                        Optional.of(original.complete(completion))))));
    }

    /** The one native manifest is immutable and bound into the same existing redo fingerprint. */
    public static boolean requireCompletedSynchronousWriteIfPresent(
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt, String executionId,
            List<byte[]> fragments) {
        if (!receipt.declaration().hasGeneratedColumns()) return false;
        var observed = synchronousWrite(receipt);
        if (observed.isEmpty()) return false;
        var write = observed.orElseThrow();
        var completion = write.completion().orElseThrow(() ->
                new IllegalArgumentException("Synchronous write has no actual joined Native completion"));
        if (!write.plan().executionId().equals(executionId) || fragments.size() != 1
                || !completion.outputManifestSha256().equals(Sha256Digests.sha256Hex(fragments.get(0)))) {
            throw new IllegalArgumentException("Synchronous write manifest differs from its actual completed task");
        }
        return true;
    }

    /** Serializes observed content deterministically for metadata persistence and hashing. */
    public static byte[] encode(DeferredAuthorizationScope scope) {
        var root = MAPPER.createObjectNode();
        var permissionNodes = root.putArray("permissions");
        for (var permission : scope.permissions()) {
            var node = permissionNodes.addObject();
            node.put("catalog", permission.table().catalog());
            node.put("schema", permission.table().schema());
            node.put("table", permission.table().table());
            var columns = node.putArray("columns");
            new TreeSet<>(permission.columns()).forEach(columns::add);
            node.put("privilege", permission.privilege().name());
            node.put("readMode", permission.readMode().name());
            permission.observedPolicy().rowFilter().ifPresentOrElse(
                    value -> node.put("rowFilter", value), () -> node.putNull("rowFilter"));
            var masks = node.putObject("columnMasks");
            new TreeMap<>(permission.observedPolicy().columnMasks()).forEach((column, expression) ->
                    expression.ifPresentOrElse(value -> masks.put(column, value), () -> masks.putNull(column)));
        }
        scope.definitionSnapshot().ifPresentOrElse(snapshot -> writeDefinition(root.putObject("definition"), snapshot),
                () -> root.putNull("definition"));
        scope.originalRealtimeCreate().ifPresent(value ->
                OriginalRealtimeCreateWriteCodec.write(root.putObject("originalRealtimeCreate"), value));
        try {
            byte[] bytes = MAPPER.writeValueAsBytes(root);
            if (bytes.length > MAX_BYTES) {
                throw new IllegalArgumentException("Deferred scope exceeds the metadata size limit");
            }
            return bytes;
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot encode deferred authorization scope", failure);
        }
    }

    /** Rejects missing, corrupt or unbounded scopes; unscoped historical jobs cannot replay. */
    public static DeferredAuthorizationScope decode(byte[] bytes) {
        requireBoundedBytes(bytes);
        try {
            JsonNode root = MAPPER.readTree(bytes);
            boolean realtimeCreate = root.has("originalRealtimeCreate");
            requireFields(root, realtimeCreate ? REALTIME_CREATE_SCOPE_FIELDS : SCOPE_FIELDS);
            var permissionNodes = root.required("permissions");
            if (!permissionNodes.isArray() || permissionNodes.isEmpty() || permissionNodes.size() > 256) {
                throw new IllegalArgumentException("Deferred authorization requires bounded table permissions");
            }
            var permissions = new ArrayList<DeferredAuthorizationScope.TablePermission>();
            for (var node : permissionNodes) {
                permissions.add(readPermission(node));
            }
            var definition = root.required("definition");
            return new DeferredAuthorizationScope(permissions,
                    definition.isNull() ? Optional.empty() : Optional.of(readDefinition(definition)),
                    realtimeCreate ? Optional.of(OriginalRealtimeCreateWriteCodec.read(
                            root.required("originalRealtimeCreate"))) : Optional.empty());
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot decode deferred authorization scope", failure);
        }
    }

    private static void writeDefinition(com.fasterxml.jackson.databind.node.ObjectNode node,
                                        DeferredAuthorizationScope.DefinitionSnapshot snapshot) {
        var declaration = snapshot.declaration();
        node.put("catalog", declaration.table().catalog());
        node.put("schema", declaration.table().schema());
        node.put("table", declaration.table().table());
        node.put("schemaSha256", declaration.schemaSha256());
        node.put("generatedColumnsSha256", declaration.generatedColumnsSha256());
        node.put("hasGeneratedColumns", declaration.hasGeneratedColumns());
        var models = node.putArray("models");
        snapshot.models().stream().sorted(java.util.Comparator.comparing(
                DeferredAuthorizationScope.ModelSnapshot::logicalName)).forEach(model -> {
                    var value = models.addObject();
                    value.put("logicalName", model.logicalName());
                    value.put("incarnation", model.incarnation());
                    value.put("configurationVersion", model.configurationVersion());
                    value.put("deploymentVersion", model.deploymentVersion());
                    value.put("signature", model.signature());
                });
        snapshot.synchronousWrite().ifPresent(write -> writeSynchronous(node.putObject("synchronousWrite"), write));
    }

    private static void writeSynchronous(com.fasterxml.jackson.databind.node.ObjectNode node,
            SynchronousGeneratedWrite write) {
        node.put("executionId", write.plan().executionId());
        node.put("planSha256", write.plan().planSha256());
        var targets = node.putArray("targets");
        for (var target : write.plan().targets()) {
            var value = targets.addObject();
            value.put("column", target.column());
            value.put("ordinal", target.ordinal());
            value.put("vectorDimension", target.vectorDimension());
            value.put("logicalModelName", target.logicalModelName());
            value.put("invocationId", target.invocationId());
            var sources = value.putArray("sourceOrdinals");
            target.sourceOrdinals().forEach(sources::add);
        }
        var qualified = write.qualification();
        var qualification = node.putObject("qualification");
        qualification.put("coordinatorArtifactSha256", qualified.coordinatorArtifactSha256());
        qualification.put("acceptanceEvidenceSha256", qualified.acceptanceEvidenceSha256());
        qualification.put("nativeInventorySha256", qualified.nativeInventorySha256());
        qualification.put("format", qualified.format().name());
        if (write.completion().isEmpty()) {
            node.putNull("completion");
            return;
        }
        var completion = write.completion().orElseThrow();
        var value = node.putObject("completion");
        value.put("taskId", completion.taskId());
        value.put("planEpoch", completion.planEpoch());
        value.put("attemptId", completion.attemptId());
        value.put("fencingToken", completion.fencingToken());
        value.put("taskRequestSha256", completion.taskRequestSha256());
        value.put("nativeReportSha256", completion.nativeReportSha256());
        value.put("outputManifestSha256", completion.outputManifestSha256());
    }

    private static SynchronousGeneratedWrite readSynchronous(JsonNode node) {
        requireFields(node, SYNC_FIELDS);
        var targets = node.required("targets");
        if (!targets.isArray() || targets.isEmpty() || targets.size() > 256) {
            throw new IllegalArgumentException("Synchronous generated write requires bounded exact targets");
        }
        var observed = new ArrayList<SynchronousGeneratedWrite.Target>();
        for (var target : targets) {
            requireFields(target, SYNC_TARGET_FIELDS);
            var source = target.required("sourceOrdinals");
            if (!source.isArray() || source.isEmpty() || source.size() > MAX_SYNC_SOURCE_ORDINALS) {
                throw new IllegalArgumentException("Synchronous generated write requires bounded source ordinals");
            }
            var ordinals = new ArrayList<Integer>();
            source.forEach(value -> ordinals.add(exactInt(value)));
            observed.add(new SynchronousGeneratedWrite.Target(text(target.required("column")),
                    exactInt(target.required("ordinal")), exactInt(target.required("vectorDimension")),
                    text(target.required("logicalModelName")), text(target.required("invocationId")), ordinals));
        }
        var plan = new SynchronousGeneratedWrite.Plan(text(node.required("executionId")),
                text(node.required("planSha256")), observed);
        var completion = node.required("completion");
        return new SynchronousGeneratedWrite(plan, readSynchronousQualification(node.required("qualification")),
                completion.isNull() ? Optional.empty()
                : Optional.of(readSynchronousCompletion(completion)));
    }

    private static SynchronousGeneratedWrite.Qualification readSynchronousQualification(JsonNode node) {
        requireFields(node, SYNC_QUALIFICATION_FIELDS);
        return new SynchronousGeneratedWrite.Qualification(text(node.required("coordinatorArtifactSha256")),
                text(node.required("acceptanceEvidenceSha256")), text(node.required("nativeInventorySha256")),
                org.pangrova.connector.api.enums.ConnectorFormat.fromFormatName(text(node.required("format"))));
    }

    private static SynchronousGeneratedWrite.Completion readSynchronousCompletion(JsonNode node) {
        requireFields(node, SYNC_COMPLETION_FIELDS);
        return new SynchronousGeneratedWrite.Completion(text(node.required("taskId")),
                exactLong(node.required("planEpoch")), exactInt(node.required("attemptId")),
                exactLong(node.required("fencingToken")), text(node.required("taskRequestSha256")),
                text(node.required("nativeReportSha256")), text(node.required("outputManifestSha256")));
    }

    private static int exactInt(JsonNode node) {
        if (!node.isIntegralNumber() || !node.canConvertToInt()) {
            throw new IllegalArgumentException("Synchronous generated write requires an exact integer");
        }
        return node.intValue();
    }

    private static long exactLong(JsonNode node) {
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new IllegalArgumentException("Synchronous generated write requires an exact long");
        }
        return node.longValue();
    }

    private static DeferredAuthorizationScope.DefinitionSnapshot readDefinition(JsonNode node) {
        requireFields(node, node.has("synchronousWrite") ? SYNCHRONOUS_DEFINITION_FIELDS : DEFINITION_FIELDS);
        var modelNodes = node.required("models");
        var hasGeneratedColumns = node.required("hasGeneratedColumns");
        if (!modelNodes.isArray() || modelNodes.size() > 256 || !hasGeneratedColumns.isBoolean()) {
            throw new IllegalArgumentException("Definition requires bounded models and an explicit declaration flag");
        }
        var models = new ArrayList<DeferredAuthorizationScope.ModelSnapshot>();
        for (var model : modelNodes) {
            requireFields(model, MODEL_FIELDS);
            var version = model.required("configurationVersion");
            if (!version.isIntegralNumber() || !version.canConvertToInt()) {
                throw new IllegalArgumentException("Model configuration version must be an exact int");
            }
            models.add(new DeferredAuthorizationScope.ModelSnapshot(text(model.required("logicalName")),
                    text(model.required("incarnation")), version.intValue(),
                    text(model.required("deploymentVersion")), text(model.required("signature"))));
        }
        return new DeferredAuthorizationScope.DefinitionSnapshot(new WriteDeclarationSnapshot(
                new QualifiedTableName(
                text(node.required("catalog")), text(node.required("schema")), text(node.required("table"))),
                text(node.required("schemaSha256")), text(node.required("generatedColumnsSha256")),
                hasGeneratedColumns.booleanValue()), models, node.has("synchronousWrite")
                ? Optional.of(readSynchronous(node.required("synchronousWrite"))) : Optional.empty());
    }

    private static void requireBoundedBytes(byte[] bytes) {
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("Deferred authorization scope is missing or oversized");
        }
    }

    private static DeferredAuthorizationScope.TablePermission readPermission(JsonNode node) {
        requirePermissionFields(node);
        Set<String> columns = new TreeSet<>();
        var columnNode = node.required("columns");
        if (!columnNode.isArray() || columnNode.size() > DeferredAuthorizationScope.MAX_COLUMNS) {
            throw new IllegalArgumentException("Deferred read columns must be bounded");
        }
        columnNode.forEach(column -> columns.add(text(column)));
        Map<String, Optional<String>> masks = new TreeMap<>();
        var maskNode = node.required("columnMasks");
        if (!maskNode.isObject()) {
            throw new IllegalArgumentException("Deferred policy masks must be an object");
        }
        maskNode.fields().forEachRemaining(entry -> masks.put(entry.getKey(), optionalText(entry.getValue())));
        return new DeferredAuthorizationScope.TablePermission(
                new QualifiedTableName(text(node.required("catalog")), text(node.required("schema")),
                        text(node.required("table"))), columns,
                Privilege.valueOf(text(node.required("privilege"))),
                AuthorizedReadMode.valueOf(text(node.required("readMode"))),
                new DeferredAuthorizationScope.PolicySnapshot(optionalText(node.required("rowFilter")), masks));
    }

    private static void requirePermissionFields(JsonNode node) {
        requireFields(node, PERMISSION_FIELDS);
    }

    private static void requireFields(JsonNode node, Set<String> expected) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("Deferred scope fields require an object");
        }
        Set<String> fields = new TreeSet<>();
        node.fieldNames().forEachRemaining(fields::add);
        if (!fields.equals(expected)) {
            throw new IllegalArgumentException("Deferred scope permission fields differ from the canonical contract");
        }
    }

    private static Optional<String> optionalText(JsonNode node) {
        return node.isNull() ? Optional.empty() : Optional.of(text(node));
    }

    private static String text(JsonNode node) {
        if (!node.isTextual()) {
            throw new IllegalArgumentException("Deferred scope field must be text");
        }
        return node.textValue();
    }
}
