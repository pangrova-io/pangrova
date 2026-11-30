package org.pangrova.coordinator.feature;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadStrategy;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.types.enums.PangrovaType;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.HashSet;
import java.util.Set;

/** Strict phase-one logical definition; no client-authored wire plans or physical object references. */
final class TrainingDatasetDefinitionValidator {
    private static final long MAX_RETENTION_EPOCH_MS = 253402300799999L;
    private static final int MAX_BYTES = 1024 * 1024;
    private static final ObjectMapper STRICT = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Set<String> LEGACY_FIELDS = Set.of("source_snapshots", "source_query", "feature_versions",
            "label", "schema", "split", "lineage", "retention_until_epoch_ms");
    private static final Set<String> DATASET_FIELDS = Set.of("source_snapshots", "source_query", "schema",
            "lineage", "retention_until_epoch_ms", "read_strategy");

    record Definition(QualifiedTableName source, String snapshot, String query, String label,
                      String schemaJson, String lineageJson, Instant retentionUntil, String canonicalJson,
                      String sha256, ReadStrategy strategy) {}

    record OutputSchema(String base64, String sha256) {}

    Definition validateNew(String raw) {
        return validate(raw, true);
    }

    Definition validate(String raw) {
        return validate(raw, false);
    }

    private Definition validate(String raw, boolean requireExplicitStrategy) {
        if (raw == null || raw.isBlank() || raw.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES) {
            throw invalid("Training Dataset definition must be non-empty and at most 1 MiB");
        }
        try {
            JsonNode root = STRICT.readTree(raw);
            if (root == null || !root.isObject()) {
                throw invalid("Training Dataset definition must be a JSON object");
            }
            var fields = new HashSet<String>();
            root.fieldNames().forEachRemaining(fields::add);
            var legacyFields = new HashSet<>(fields);
            legacyFields.remove("read_strategy");
            boolean legacy = LEGACY_FIELDS.equals(legacyFields);
            if (!DATASET_FIELDS.equals(fields) && !legacy) {
                throw invalid("Dataset definition must contain only and all supported fields");
            }
            var strategy = strategy(root, requireExplicitStrategy);
            var selected = requireSource(root);
            String query = text(root, "source_query");
            String label = legacy ? text(root, "label") : null;
            if (legacy) requireSplit(root);
            requireSchema(root.path("schema"), label);
            requireLineage(root.path("lineage"), selected.name());
            Instant deadline = retentionDeadline(root.path("retention_until_epoch_ms"));
            JsonNode canonical = canonicalize(root);
            String canonicalJson = CanonicalJsonMapper.writeValueAsString(canonical);
            return new Definition(selected.name(), selected.snapshot(), query, label,
                    canonical.path("schema").toString(),
                    canonical.path("lineage").toString(), deadline,
                    canonicalJson, Sha256Digests.sha256Hex(canonicalJson), strategy);
        } catch (JsonProcessingException invalidJson) {
            throw invalid("Training Dataset definition is not strict JSON");
        }
    }

    private static ReadStrategy strategy(
            JsonNode root, boolean requireExplicitStrategy) {
        if (!root.has("read_strategy")) {
            if (requireExplicitStrategy) {
                throw invalid("Dataset requires explicit read_strategy SNAPSHOT or MATERIALIZED");
            }
            return ReadStrategy.MATERIALIZED;
        }
        try {
            return ReadStrategy.valueOf(
                    text(root, "read_strategy"));
        } catch (IllegalArgumentException unknown) {
            throw invalid("Unsupported Dataset read_strategy");
        }
    }

    private record SourceSelector(QualifiedTableName name, String snapshot) {}

    private static SourceSelector requireSource(JsonNode root) {
        var sources = root.path("source_snapshots");
        if (!sources.isObject() || sources.size() != 1) {
            throw invalid("Phase-one Training Dataset requires one exact source snapshot");
        }
        String sourceName = sources.fieldNames().next();
        String[] parts = sourceName.split("\\.", -1);
        if (parts.length != 3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank)) {
            throw invalid("Training Dataset source must be catalog.schema.table");
        }
        return new SourceSelector(new QualifiedTableName(parts[0], parts[1], parts[2]), text(sources, sourceName));
    }

    private static void requireSplit(JsonNode root) {
        var features = root.path("feature_versions");
        if (!features.isObject() || !features.isEmpty()) {
            throw invalid("Phase-one Training Dataset does not accept feature version overlays");
        }
        var split = root.path("split");
        if (!split.isObject() || split.size() != 1 || !text(split, "kind").equals("ALL")) {
            throw invalid("Phase-one Training Dataset supports only the explicit ALL split");
        }
    }

    private static void requireSchema(JsonNode schema, String label) {
        if (!schema.isObject() || schema.isEmpty() || (label != null && !schema.has(label))) {
            throw invalid("Dataset schema must be nonempty and include any declared label column");
        }
        schema.fields().forEachRemaining(field -> {
            if (field.getKey().isBlank() || !field.getValue().isTextual()) {
                throw invalid("Training Dataset column declarations must have supported scalar types");
            }
            scalarType(field.getValue().textValue());
        });
    }

    private static void requireLineage(JsonNode lineage, QualifiedTableName source) {
        if (!lineage.isArray() || lineage.isEmpty()) {
            throw invalid("Training Dataset requires descriptive lineage; the server pins actual source identity");
        }
        var entries = new HashSet<String>();
        for (var entry : lineage) {
            if (!entry.isTextual() || entry.textValue().isBlank() || !entries.add(entry.textValue())) {
                throw invalid("Training Dataset descriptive lineage must contain unique nonblank strings");
            }
        }
        if (!entries.contains(source.toString())) {
            throw invalid("Training Dataset lineage must include its exact declared source");
        }
    }

    private static Instant retentionDeadline(JsonNode deadline) {
        if (!deadline.isIntegralNumber() || !deadline.canConvertToLong() || deadline.longValue() <= 0
                || deadline.longValue() > MAX_RETENTION_EPOCH_MS) {
            throw invalid("Training Dataset retention_until_epoch_ms must be a positive integer");
        }
        return Instant.ofEpochMilli(deadline.longValue());
    }

    OutputSchema verifyCompiled(Definition definition, AuthorizedRelation relation) {
        if (relation.sources().size() != 1
                || !relation.sources().get(0).qualifiedName().equals(definition.source().toString())
                || relation.outputNames().isEmpty()
                || new HashSet<>(relation.outputNames()).size() != relation.outputNames().size()) {
            throw invalid("Training Dataset requires one authenticated source and unique output names");
        }
        try {
            FeatureExportStageGraph.requireAdmitted(relation.stageGraph(), definition.source().toString());
            if (definition.strategy() == ReadStrategy.SNAPSHOT
                    && (!relation.splitIndependent() || relation.stageGraph().stages().size() != 1
                        || !relation.stageGraph().transfers().isEmpty())) {
                throw invalid("Snapshot Dataset requires a proven deterministic single-source projection/filter");
            }
            JsonNode declared = CanonicalJsonMapper.readTree(definition.schemaJson());
            if (declared.size() != relation.outputNames().size()) {
                throw invalid("Training Dataset declared schema differs from compiled source");
            }
            for (int i = 0; i < relation.outputNames().size(); i++) {
                String name = relation.outputNames().get(i);
                if (name.isBlank() || !declared.has(name)
                        || scalarType(text(declared, name)) != scalarType(relation.outputTypeNames().get(i))) {
                    throw invalid("Training Dataset declared column differs from compiled output: " + name);
                }
            }
            var outputSchema = DurableTabularExportPlanner.trainingOutputSchema(relation);
            byte[] bytes = outputSchema.toByteArray();
            return new OutputSchema(Base64.getEncoder().encodeToString(bytes), Sha256Digests.sha256Hex(bytes));
        } catch (java.io.IOException | IllegalArgumentException invalidPlan) {
            throw invalid("Training Dataset source plan/schema is not an admitted Native export");
        }
    }

    private static String text(JsonNode object, String field) {
        var value = object.path(field);
        if (!value.isTextual() || value.textValue().isBlank()) {
            throw invalid("Training Dataset field must be nonblank text: " + field);
        }
        return value.textValue();
    }

    private static PangrovaType scalarType(String typeName) {
        try {
            PangrovaType type = PangrovaType.fromSqlTypeName(typeName);
            return switch (type) {
                case BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, DOUBLE, VARCHAR,
                        DATE, TIME, TIMESTAMP, VARBINARY -> type;
                default -> throw invalid("Unsupported phase-one Training Dataset scalar: " + typeName);
            };
        } catch (RuntimeException failure) {
            throw invalid("Unsupported phase-one Training Dataset scalar: " + typeName);
        }
    }

    private static JsonNode canonicalize(JsonNode node) {
        if (node.isObject()) {
            var result = CanonicalJsonMapper.createObjectNode();
            var names = new java.util.ArrayList<String>();
            node.fieldNames().forEachRemaining(names::add);
            names.stream().sorted().forEach(name -> result.set(name, canonicalize(node.get(name))));
            return result;
        }
        if (node.isArray()) {
            var result = CanonicalJsonMapper.createArrayNode();
            node.forEach(value -> result.add(canonicalize(value)));
            return result;
        }
        return node;
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
