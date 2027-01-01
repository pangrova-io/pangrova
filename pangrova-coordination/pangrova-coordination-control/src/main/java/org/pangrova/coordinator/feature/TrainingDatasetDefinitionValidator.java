package org.pangrova.coordinator.feature;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.DatasetDefinitionJson;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration;
import org.pangrova.ai.control.feature.DatasetSourceConsistencyEvidence;
import org.pangrova.ai.control.feature.DatasetExternalMediaSourceAssociation;
import org.pangrova.ai.control.feature.DatasetRealtimeHistorySelector;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.types.enums.PangrovaType;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Strict phase-one logical definition; no client-authored wire plans or physical object references. */
final class TrainingDatasetDefinitionValidator {
    private static final String MANAGED_BLOB_ROW = "ROW(data VARBINARY, uri VARCHAR)";
    private static final String DECLARED_PARTITION_FIELD = "original_retained_partition_sha256";
    private static final long MAX_RETENTION_EPOCH_MS = 253402300799999L;
    private static final int MAX_BYTES = 1024 * 1024;
    private static final ObjectMapper STRICT = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final String EXTERNAL_MEDIA = "external_media";
    private static final String MEDIA_QUALITY = "external_media_quality";
    private static final String MEDIA_DERIVATION = "external_media_derivation";
    private static final Set<String> DATASET_FIELDS = Set.of("source_snapshots", "source_query", "schema",
            "lineage", "retention_until_epoch_ms", "read_strategy");

    private final boolean generatedExportConfigured;

    TrainingDatasetDefinitionValidator() {
        this(false);
    }

    TrainingDatasetDefinitionValidator(boolean generatedExportConfigured) {
        this.generatedExportConfigured = generatedExportConfigured;
    }

    record SourceSelector(QualifiedTableName name, String snapshot) {
        long snapshotId() {
            return Long.parseLong(snapshot);
        }

        String plannerKey() {
            return PlanningSnapshotSelectors.tableKey(name.catalog(), name.schema(), name.table());
        }
    }

    record Definition(List<SourceSelector> sources, String query,
                      String schemaJson, String lineageJson, Instant retentionUntil, String canonicalJson,
                      String sha256, TrainingDatasetReadStrategy strategy) {
        Definition {
            sources = List.copyOf(sources);
        }

        SourceSelector primary() {
            return sources.get(0);
        }

        Map<String, String> sourceSnapshots() {
            var selectors = new java.util.LinkedHashMap<String, String>();
            sources.forEach(source -> selectors.put(source.name().toString(), source.snapshot()));
            return Map.copyOf(selectors);
        }
    }

    record OutputSchema(String base64, String sha256) {}

    record RealtimeHistoryDefinition(Definition definition, DatasetRealtimeHistorySelector selector) {}

    RealtimeHistoryDefinition enrollRealtimeHistory(String raw, DatasetRealtimeHistorySelector selector) {
        var parsed = validate(raw);
        if (parsed.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || externalMedia(parsed).isPresent() || pagedExternalMedia(parsed).isPresent()
                || !parsed.sourceSnapshots().equals(Map.of(selector.sourceId(),
                        Long.toString(selector.base().version())))) {
            throw invalid("Retained history requires its one original immutable source");
        }
        try {
            var tree = (com.fasterxml.jackson.databind.node.ObjectNode) STRICT.readTree(parsed.canonicalJson());
            tree.set(DatasetRealtimeHistorySelector.DEFINITION_FIELD, selector.encode());
            String canonical = CanonicalJsonMapper.writeValueAsString(DatasetDefinitionJson.canonicalize(tree));
            return new RealtimeHistoryDefinition(new Definition(parsed.sources(), parsed.query(), parsed.schemaJson(),
                    parsed.lineageJson(), parsed.retentionUntil(), canonical, Sha256Digests.sha256Hex(canonical),
                    parsed.strategy()), selector);
        } catch (JsonProcessingException failure) {
            throw invalid("Cannot enroll the original retained history definition");
        }
    }

    RealtimeHistoryDefinition restoreRealtimeHistory(
            org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion logical) {
        var selector = DatasetRealtimeHistorySelector.fromDefinition(logical).orElseThrow(
                () -> invalid("Missing original retained history selector"));
        try {
            var tree = (com.fasterxml.jackson.databind.node.ObjectNode) STRICT.readTree(logical.definitionJson());
            tree.remove(DatasetRealtimeHistorySelector.DEFINITION_FIELD);
            var restored = enrollRealtimeHistory(CanonicalJsonMapper.writeValueAsString(tree), selector);
            if (!Sha256Digests.equalSha256(restored.definition().sha256(), logical.definitionSha256())) {
                throw invalid("Retained history definition differs from its immutable publication");
            }
            return restored;
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid original retained history definition");
        }
    }

    /** A server-authored binding in the existing immutable definition; never accepted in public input. */
    Definition enrollDeclaredPartition(Definition base, String declarationSha256) {
        if (base.sources().size() != 1 || base.strategy() != TrainingDatasetReadStrategy.SNAPSHOT
                || externalMedia(base).isPresent() || pagedExternalMedia(base).isPresent()
                || !Sha256Digests.isSha256Hex(declarationSha256)) {
            throw invalid("Declared partitions require one original immutable source");
        }
        try {
            var tree = (com.fasterxml.jackson.databind.node.ObjectNode) STRICT.readTree(base.canonicalJson());
            tree.put(DECLARED_PARTITION_FIELD, declarationSha256);
            String canonical = CanonicalJsonMapper.writeValueAsString(DatasetDefinitionJson.canonicalize(tree));
            return new Definition(base.sources(), base.query(), base.schemaJson(), base.lineageJson(),
                    base.retentionUntil(), canonical, Sha256Digests.sha256Hex(canonical), base.strategy());
        } catch (JsonProcessingException failure) {
            throw invalid("Cannot enroll the original partition declaration");
        }
    }

    record DeclaredPartitionDefinition(Definition definition, String declarationSha256) {}

    DeclaredPartitionDefinition restoreDeclaredPartition(
            org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion logical) {
        try {
            var tree = (com.fasterxml.jackson.databind.node.ObjectNode) STRICT.readTree(logical.definitionJson());
            var marker = tree.remove(DECLARED_PARTITION_FIELD);
            if (marker == null || !marker.isTextual()) {
                throw invalid("Missing original partition declaration");
            }
            var base = validate(CanonicalJsonMapper.writeValueAsString(tree));
            var original = enrollDeclaredPartition(base, marker.textValue());
            if (!Sha256Digests.equalSha256(original.sha256(), logical.definitionSha256())
                    || !original.sourceSnapshots().equals(logical.sourceSnapshots())) {
                throw invalid("Original partition declaration differs from its immutable Dataset");
            }
            return new DeclaredPartitionDefinition(original, marker.textValue());
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid original partition declaration");
        }
    }

    static boolean isDeclaredPartition(
            org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion logical) {
        try {
            return STRICT.readTree(logical.definitionJson()).has(DECLARED_PARTITION_FIELD);
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid immutable Dataset definition");
        }
    }

    Definition validate(String raw) {
        return validate(raw, false);
    }

    /** Internal materialized-candidate syntax, not public creation or connector capability authority. */
    Definition validateMaterializedQualification(String raw) {
        var definition = validate(raw, true);
        if (definition.strategy() != TrainingDatasetReadStrategy.MATERIALIZED
                || definition.sources().size() < 2) {
            throw invalid("Materialized qualification requires multiple retained inputs");
        }
        return definition;
    }

    Definition enrollTypedMaterializedQualification(String raw, String inventory) {
        var base = validatePublic(raw, false, true);
        if (base.strategy() != TrainingDatasetReadStrategy.MATERIALIZED || base.sources().size() != 1
                || externalMedia(base).isPresent() || pagedExternalMedia(base).isPresent()
                || !hasVectorDeclaration(base.schemaJson()) || !Sha256Digests.isSha256Hex(inventory)
                || !inventory.equals(inventory.toLowerCase(java.util.Locale.ROOT))) {
            throw invalid("Private typed qualification requires one original VECTOR materialization");
        }
        try {
            var tree = (com.fasterxml.jackson.databind.node.ObjectNode) STRICT.readTree(base.canonicalJson());
            tree.put(DatasetTypedMaterializedQualification.FIELD, inventory);
            String canonical = CanonicalJsonMapper.writeValueAsString(DatasetDefinitionJson.canonicalize(tree));
            return new Definition(base.sources(), base.query(), base.schemaJson(), base.lineageJson(),
                    base.retentionUntil(), canonical, Sha256Digests.sha256Hex(canonical), base.strategy());
        } catch (JsonProcessingException failure) {
            throw invalid("Cannot enroll the original private typed qualification");
        }
    }

    Definition restoreTypedMaterializedQualification(
            org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion logical) {
        var inventory = DatasetTypedMaterializedQualification.inventory(logical)
                .orElseThrow(() -> invalid("Private typed qualification lacks its immutable marker"));
        try {
            var tree = (com.fasterxml.jackson.databind.node.ObjectNode) STRICT.readTree(logical.definitionJson());
            tree.remove(DatasetTypedMaterializedQualification.FIELD);
            var restored = enrollTypedMaterializedQualification(
                    CanonicalJsonMapper.writeValueAsString(tree), inventory);
            if (!Sha256Digests.equalSha256(restored.sha256(), logical.definitionSha256())
                    || !restored.sourceSnapshots().equals(logical.sourceSnapshots())) {
                throw invalid("Private typed qualification differs from its immutable definition");
            }
            return restored;
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid original private typed Dataset definition");
        }
    }

    Definition enrollIndependentTypedS3Target(Definition base, String binding) {
        return enrollIndependentTypedTarget(base, binding, false);
    }

    Definition enrollIndependentTypedTarget(Definition base, String binding, boolean oss) {
        return enrollIndependentTypedTarget(base, binding, oss, false);
    }

    Definition enrollIndependentTypedTarget(Definition base, String binding, boolean oss, boolean ossSource) {
        if (base.strategy() != TrainingDatasetReadStrategy.MATERIALIZED || base.sources().size() != 1
                || !hasVectorDeclaration(base.schemaJson()) || !Sha256Digests.isSha256Hex(binding)
                || DatasetTypedMaterializedQualification.inventory(base.canonicalJson()).isPresent()
                || DatasetTypedMaterializedQualification.independentTarget(base.canonicalJson()).isPresent()) {
            throw invalid("Independent typed target requires its original singleton VECTOR declaration");
        }
        try {
            var tree = (com.fasterxml.jackson.databind.node.ObjectNode) STRICT.readTree(base.canonicalJson());
            tree.put(ossSource ? DatasetTypedMaterializedQualification.INDEPENDENT_OSS_SOURCE
                    : oss ? DatasetTypedMaterializedQualification.INDEPENDENT_OSS_TARGET
                    : DatasetTypedMaterializedQualification.INDEPENDENT_S3_TARGET, binding);
            String canonical = CanonicalJsonMapper.writeValueAsString(DatasetDefinitionJson.canonicalize(tree));
            return new Definition(base.sources(), base.query(), base.schemaJson(), base.lineageJson(),
                    base.retentionUntil(), canonical, Sha256Digests.sha256Hex(canonical), base.strategy());
        } catch (JsonProcessingException failure) {
            throw invalid("Cannot enroll the original independent typed target");
        }
    }

    Definition restoreIndependentTypedS3Target(
            org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion logical) {
        return restoreIndependentTypedTarget(logical);
    }

    Definition restoreIndependentTypedTarget(
            org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion logical) {
        var target = DatasetTypedMaterializedQualification.independentTarget(logical).orElseThrow();
        try {
            var tree = (com.fasterxml.jackson.databind.node.ObjectNode) STRICT.readTree(logical.definitionJson());
            tree.remove(target.ossSource() ? DatasetTypedMaterializedQualification.INDEPENDENT_OSS_SOURCE
                    : target.oss() ? DatasetTypedMaterializedQualification.INDEPENDENT_OSS_TARGET
                    : DatasetTypedMaterializedQualification.INDEPENDENT_S3_TARGET);
            var base = validatePublic(CanonicalJsonMapper.writeValueAsString(tree), false, true, target.ossSource());
            var restored = enrollIndependentTypedTarget(base, target.binding(), target.oss(), target.ossSource());
            if (!restored.sha256().equals(logical.definitionSha256())
                    || !restored.sourceSnapshots().equals(logical.sourceSnapshots())) {
                throw invalid("Independent typed target differs from its original immutable Dataset");
            }
            return restored;
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid independent typed target definition");
        }
    }

    private static boolean hasVectorDeclaration(String schemaJson) {
        var schema = CanonicalJsonMapper.readValueUnchecked(schemaJson, JsonNode.class);
        for (var field : schema) {
            if (field.isTextual() && TrainingDatasetVectorProjection.declared(field.textValue())) return true;
        }
        return false;
    }

    /** The ordinary public materialized syntax remains absent until the deployment release owner qualifies it. */
    Definition validatePublic(String raw, boolean materializedQualified) {
        return validatePublic(raw, materializedQualified, false);
    }

    /** A separate trusted deployment role is required even when ordinary materialized is qualified. */
    Definition validatePublic(String raw, boolean materializedQualified, boolean typedQualified) {
        return validatePublic(raw, materializedQualified, typedQualified, false);
    }

    Definition validatePublic(String raw, boolean materializedQualified, boolean typedQualified,
            boolean physicalTypedQualified) {
        return validatePublic(raw, materializedQualified, typedQualified, physicalTypedQualified, false);
    }

    Definition validatePublic(String raw, boolean materializedQualified, boolean typedQualified,
            boolean physicalTypedQualified, boolean typedShuffleQualified) {
        return validate(raw, materializedQualified, typedQualified
                && (generatedExportConfigured || physicalTypedQualified),
                materializedQualified && typedShuffleQualified);
    }

    /** New CREATE admission only; the historical definition reader retains its original canonical extent. */
    void requireNewDerivedOutput(Definition definition) {
        externalMediaDerivation(definition).filter(recipe -> !recipe.pagedOutput()).ifPresent(recipe ->
                recipe.requireCompleteDeclaration(externalMedia(definition).orElseThrow()));
    }

    /** New public multi-source admission requires an explicit producer reference. */
    void requireProducerSourceConsistency(Definition definition) {
        if (definition.sources().size() > 1) {
            try {
                if (!STRICT.readTree(definition.canonicalJson()).has(DatasetSourceConsistencyEvidence.FIELD)) {
                    throw invalid("New public multi-source Dataset requires producer source consistency evidence");
                }
            } catch (JsonProcessingException malformed) {
                throw invalid("Invalid immutable Dataset definition");
            }
        }
    }

    private Definition validate(String raw, boolean materializedQualification) {
        return validate(raw, materializedQualification, false);
    }

    private Definition validate(String raw, boolean materializedQualification, boolean typedQualified) {
        return validate(raw, materializedQualification, typedQualified, false);
    }

    private Definition validate(String raw, boolean materializedQualification, boolean typedQualified,
            boolean typedShuffleQualified) {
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
            if (!fields.contains("read_strategy")) {
                throw invalid("Dataset requires explicit read_strategy SNAPSHOT or MATERIALIZED");
            }
            boolean externalMedia = fields.remove(EXTERNAL_MEDIA);
            boolean mediaQuality = fields.remove(MEDIA_QUALITY);
            boolean mediaDerivation = fields.remove(MEDIA_DERIVATION);
            if ((mediaQuality || mediaDerivation) && !externalMedia) {
                throw invalid("Media quality and derivation require an original retained external-media declaration");
            }
            boolean tensors = fields.remove(TrainingDatasetTensorLayout.FIELD);
            boolean variableTensors = fields.remove(TrainingDatasetVariableTensorLayout.FIELD);
            boolean sourceConsistency = fields.remove(DatasetSourceConsistencyEvidence.FIELD);
            fields.remove(DatasetExternalMediaSourceAssociation.FIELD);
            if (!DATASET_FIELDS.equals(fields)) {
                throw invalid("Dataset definition must contain only and all supported fields");
            }
            var strategy = strategy(root);
            var selected = requireSources(root);
            if (sourceConsistency) {
                try {
                    DatasetSourceConsistencyEvidence.requireMatch(root.path(DatasetSourceConsistencyEvidence.FIELD),
                            root.path("source_snapshots"));
                } catch (IllegalArgumentException mismatch) {
                    throw invalid(mismatch.getMessage());
                }
            }
            if (externalMedia && strategy != TrainingDatasetReadStrategy.SNAPSHOT) {
                throw invalid("External media requires the original singleton SNAPSHOT or ordinary multi-source "
                        + "SNAPSHOT cohort");
            }
            try {
                DatasetExternalMediaSourceAssociation.require(root);
            } catch (IllegalArgumentException | java.io.UncheckedIOException malformedAssociation) {
                throw invalid(malformedAssociation.getMessage());
            }
            if (externalMedia && DatasetMediaPageDeclaration.isPaged(root.get(EXTERNAL_MEDIA))) {
                var header = DatasetMediaPageDeclaration.readHeader(root.get(EXTERNAL_MEDIA));
                var mutable = (com.fasterxml.jackson.databind.node.ObjectNode) root;
                mutable.set(EXTERNAL_MEDIA, STRICT.readTree(CanonicalJsonMapper.writeValueAsString(header)));
                if (mediaDerivation) {
                    var recipe = DatasetExternalMediaDerivation.readPaged(root.get(MEDIA_DERIVATION), header);
                    mutable.set(MEDIA_DERIVATION, STRICT.readTree(CanonicalJsonMapper.writeValueAsString(recipe)));
                }
                if (mediaQuality) {
                    try {
                        var quality = DatasetPagedMediaQualityDeclaration.readHeader(root.get(MEDIA_QUALITY), header);
                        mutable.set(MEDIA_QUALITY, STRICT.readTree(CanonicalJsonMapper.writeValueAsString(quality)));
                    } catch (IllegalArgumentException malformed) {
                        throw invalid(malformed.getMessage());
                    }
                }
            } else if (externalMedia) {
                var declaration = readExternalMedia(root.get(EXTERNAL_MEDIA));
                var mutable = (com.fasterxml.jackson.databind.node.ObjectNode) root;
                mutable.set(EXTERNAL_MEDIA, STRICT.readTree(CanonicalJsonMapper.writeValueAsString(declaration)));
                if (mediaQuality) {
                    var policy = DatasetExternalMediaQualityPolicy.read(root.get(MEDIA_QUALITY), declaration);
                    var frozenPolicy = (com.fasterxml.jackson.databind.node.ObjectNode)
                            STRICT.readTree(CanonicalJsonMapper.writeValueAsString(policy));
                    if (policy.cohorts().isEmpty()) {
                        // Preserve the exact previously published policy representation.
                        frozenPolicy.remove("cohorts");
                    }
                    var similarity = org.pangrova.ai.control.feature.DatasetSimilarityReviewEvidence
                            .read(root.path(MEDIA_QUALITY).get("similarityEvidence"));
                    if (similarity != null) {
                        frozenPolicy.set("similarityEvidence",
                                STRICT.readTree(CanonicalJsonMapper.writeValueAsString(similarity)));
                    }
                    var validatorReport = DatasetExternalMediaQualityPolicy.readValidatorReport(
                            root.path(MEDIA_QUALITY).get("validatorEvidence"));
                    if (validatorReport.isPresent()) {
                        frozenPolicy.set("validatorEvidence",
                                STRICT.readTree(CanonicalJsonMapper.writeValueAsString(validatorReport.orElseThrow())));
                    }
                    mutable.set(MEDIA_QUALITY, frozenPolicy);
                }
                if (mediaDerivation) {
                    var recipe = DatasetExternalMediaDerivation.read(root.get(MEDIA_DERIVATION), declaration);
                    mutable.set(MEDIA_DERIVATION, STRICT.readTree(CanonicalJsonMapper.writeValueAsString(recipe)));
                }
            }
            if (selected.size() > 1 && strategy != TrainingDatasetReadStrategy.SNAPSHOT
                    && !materializedQualification) {
                throw invalid("Multi-source materialized Dataset is not qualified");
            }
            String query = text(root, "source_query");
            requireSchema(root.path("schema"), strategy == TrainingDatasetReadStrategy.SNAPSHOT
                    && selected.size() == 1, strategy == TrainingDatasetReadStrategy.MATERIALIZED
                    && ((typedQualified && selected.size() == 1) || (typedShuffleQualified && selected.size() == 2)));
            if (tensors || variableTensors) {
                if (strategy != TrainingDatasetReadStrategy.SNAPSHOT) {
                    throw invalid("Tensor columns require the original SNAPSHOT Dataset contract");
                }
                try {
                    TrainingDatasetTensorLayout.read(root);
                    TrainingDatasetVariableTensorLayout.read(root);
                } catch (IllegalArgumentException malformedTensor) {
                    throw invalid(malformedTensor.getMessage());
                }
            }
            requireLineage(root.path("lineage"), selected);
            Instant deadline = retentionDeadline(root.path("retention_until_epoch_ms"));
            JsonNode canonical = DatasetDefinitionJson.canonicalize(root);
            String canonicalJson = CanonicalJsonMapper.writeValueAsString(canonical);
            return new Definition(selected, query,
                    canonical.path("schema").toString(),
                    canonical.path("lineage").toString(), deadline,
                    canonicalJson, Sha256Digests.sha256Hex(canonicalJson), strategy);
        } catch (JsonProcessingException invalidJson) {
            throw invalid("Training Dataset definition is not strict JSON");
        }
    }

    static boolean multiExternalMedia(Definition definition) {
        try {
            return DatasetExternalMediaSourceAssociation.multi(STRICT.readTree(definition.canonicalJson()));
        } catch (JsonProcessingException | IllegalArgumentException | java.io.UncheckedIOException malformed) {
            throw invalid(malformed.getMessage());
        }
    }

    static Map<String, String> externalMediaAssociation(Definition definition) {
        try {
            return DatasetExternalMediaSourceAssociation.require(STRICT.readTree(definition.canonicalJson()));
        } catch (JsonProcessingException | IllegalArgumentException | java.io.UncheckedIOException malformed) {
            throw invalid(malformed.getMessage());
        }
    }

    static java.util.Optional<org.pangrova.ai.control.feature.DatasetExternalMediaManifest.Declaration>
            externalMedia(Definition definition) {
        try {
            return java.util.Optional.ofNullable(STRICT.readTree(definition.canonicalJson()).get(EXTERNAL_MEDIA))
                    .filter(node -> !DatasetMediaPageDeclaration.isPaged(node))
                    .map(TrainingDatasetDefinitionValidator::readExternalMedia);
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid immutable external-media definition");
        }
    }

    static java.util.Optional<DatasetMediaPageDeclaration.Header> pagedExternalMedia(Definition definition) {
        try {
            return java.util.Optional.ofNullable(STRICT.readTree(definition.canonicalJson()).get(EXTERNAL_MEDIA))
                    .filter(DatasetMediaPageDeclaration::isPaged).map(DatasetMediaPageDeclaration::readHeader);
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid immutable paged external-media definition");
        }
    }

    static java.util.Optional<DatasetExternalMediaDerivation> externalMediaDerivation(Definition definition) {
        try {
            var node = STRICT.readTree(definition.canonicalJson()).get(MEDIA_DERIVATION);
            if (node == null) return java.util.Optional.empty();
            var paged = pagedExternalMedia(definition);
            return java.util.Optional.of(paged.isPresent()
                    ? DatasetExternalMediaDerivation.readPaged(node, paged.orElseThrow())
                    : DatasetExternalMediaDerivation.read(node, externalMedia(definition)
                            .orElseThrow(() -> invalid("Media derivation lacks its original declaration"))));
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid immutable external-media derivation");
        }
    }

    static java.util.Optional<org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Policy>
            externalMediaQuality(Definition definition) {
        try {
            var node = STRICT.readTree(definition.canonicalJson()).get(MEDIA_QUALITY);
            return node == null || DatasetPagedMediaQualityDeclaration.isPaged(node) ? java.util.Optional.empty()
                    : java.util.Optional.of(DatasetExternalMediaQualityPolicy.read(node, externalMedia(definition)
                            .orElseThrow(() -> invalid("Media quality lacks its original declaration"))));
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid immutable external-media quality declaration");
        }
    }

    static java.util.Optional<DatasetPagedMediaQualityDeclaration.Header> pagedMediaQuality(Definition definition) {
        try {
            var node = STRICT.readTree(definition.canonicalJson()).get(MEDIA_QUALITY);
            return !DatasetPagedMediaQualityDeclaration.isPaged(node) ? java.util.Optional.empty()
                    : java.util.Optional.of(DatasetPagedMediaQualityDeclaration.readHeader(node,
                            pagedExternalMedia(definition).orElseThrow()));
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid immutable paged quality declaration");
        }
    }

    static String externalMediaQualityFingerprint(Definition definition) {
        return DatasetDefinitionJson.fragmentSha256(externalMediaQualityDocument(definition));
    }

    static JsonNode externalMediaQualityDocument(Definition definition) {
        try {
            var policy = STRICT.readTree(definition.canonicalJson()).get(MEDIA_QUALITY);
            if (policy == null) {
                throw invalid("Frozen media quality policy is missing");
            }
            return policy;
        } catch (JsonProcessingException failure) {
            throw invalid("Invalid immutable external-media quality declaration");
        }
    }

    private static org.pangrova.ai.control.feature.DatasetExternalMediaManifest.Declaration readExternalMedia(
            JsonNode root) {
        try {
            return org.pangrova.ai.control.feature.DatasetExternalMediaManifest.Declaration.readExact(root.toString());
        } catch (IllegalArgumentException | java.io.UncheckedIOException failure) {
            throw invalid("Invalid bounded external-media declaration");
        }
    }

    private static TrainingDatasetReadStrategy strategy(JsonNode root) {
        try {
            return TrainingDatasetReadStrategy.valueOf(
                    text(root, "read_strategy"));
        } catch (IllegalArgumentException unknown) {
            throw invalid("Unsupported Dataset read_strategy");
        }
    }

    private static List<SourceSelector> requireSources(JsonNode root) {
        var sources = root.path("source_snapshots");
        if (!sources.isObject() || sources.isEmpty() || sources.size() > DatasetSourceHold.MAX_SOURCES) {
            throw invalid("Dataset requires a bounded nonempty exact source version set");
        }
        var selected = new ArrayList<SourceSelector>();
        var plannerKeys = new HashSet<String>();
        sources.fields().forEachRemaining(field -> {
            String sourceName = field.getKey();
            String[] parts = sourceName.split("\\.", -1);
            if (parts.length != 3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank)) {
                throw invalid("Training Dataset source must be catalog.schema.table");
            }
            var selector = new SourceSelector(new QualifiedTableName(parts[0], parts[1], parts[2]),
                    text(sources, sourceName));
            long snapshot;
            try {
                snapshot = selector.snapshotId();
            } catch (NumberFormatException malformed) {
                throw invalid("Dataset snapshot token must be a canonical positive decimal");
            }
            if (snapshot <= 0 || !Long.toString(snapshot).equals(selector.snapshot())) {
                throw invalid("Dataset snapshot token must be a canonical positive decimal");
            }
            if (!plannerKeys.add(selector.plannerKey())) {
                throw invalid("Dataset source selectors collide in the authenticated planner");
            }
            selected.add(selector);
        });
        selected.sort((a, b) -> Utf8Order.compareUnsigned(a.name().toString(), b.name().toString()));
        return List.copyOf(selected);
    }

    private static void requireSchema(JsonNode schema, boolean allowBlobRow, boolean typedQualified) {
        if (!schema.isObject() || schema.isEmpty()) {
            throw invalid("Dataset schema must be nonempty");
        }
        schema.fields().forEachRemaining(field -> {
            if (field.getKey().isBlank() || !field.getValue().isTextual()) {
                throw invalid("Training Dataset column declarations must have supported types");
            }
            String declared = field.getValue().textValue();
            if (TrainingDatasetVectorProjection.declared(declared)) {
                if (!allowBlobRow && !typedQualified) {
                    throw invalid("VECTOR requires its original singleton SNAPSHOT Dataset or qualified typed release");
                }
                try {
                    TrainingDatasetVectorProjection.verifyDeclaration(declared);
                } catch (IllegalArgumentException invalidType) {
                    throw invalid(invalidType.getMessage());
                }
            } else if (TrainingDatasetNestedProjection.declared(declared)) {
                try {
                    TrainingDatasetNestedProjection.verifyDeclaration(declared);
                } catch (IllegalArgumentException invalidType) {
                    throw invalid(invalidType.getMessage());
                }
            } else if (!allowBlobRow || !MANAGED_BLOB_ROW.equals(declared)) {
                scalarType(declared);
            }
        });
    }

    private static void requireLineage(JsonNode lineage, List<SourceSelector> sources) {
        if (!lineage.isArray() || lineage.isEmpty()) {
            throw invalid("Training Dataset requires descriptive lineage; the server pins actual source identity");
        }
        var entries = new HashSet<String>();
        for (var entry : lineage) {
            if (!entry.isTextual() || entry.textValue().isBlank() || !entries.add(entry.textValue())) {
                throw invalid("Training Dataset descriptive lineage must contain unique nonblank strings");
            }
        }
        if (sources.stream().anyMatch(source -> !entries.contains(source.name().toString()))) {
            throw invalid("Training Dataset lineage must include every exact declared source");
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
        return verifyCompiled(definition, relation, FeatureExportBindings.NONE);
    }

    /** Verifies the same protected graph with the model bindings its own owner already resolved. */
    OutputSchema verifyCompiled(Definition definition, AuthorizedRelation relation,
            FeatureExportBindingAdmission admission) {
        return verifyCompiled(definition, relation,
                java.util.Objects.requireNonNull(admission, "admission").resolve(relation));
    }

    OutputSchema verifyCompiled(Definition definition, AuthorizedRelation relation,
            FeatureExportBindings bindings) {
        java.util.Objects.requireNonNull(bindings, "bindings");
        var expected = definition.sourceSnapshots().keySet();
        var observed = relation.sources().stream().map(source -> source.qualifiedName())
                .collect(java.util.stream.Collectors.toSet());
        if (relation.sources().size() != expected.size() || !observed.equals(expected)
                || !relation.sourceSchemaNames().equals(expected) || relation.outputNames().isEmpty()
                || new HashSet<>(relation.outputNames()).size() != relation.outputNames().size()) {
            throw invalid("Dataset requires the exact authenticated source set and unique output names");
        }
        try {
            boolean deferGenerated = generatedExportConfigured
                    && definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED && expected.size() == 1
                    && relation.stageGraph().stages().size() == 1 && relation.stageGraph().transfers().isEmpty();
            FeatureExportStageGraph.requireAdmitted(relation.stageGraph(), expected, deferGenerated,
                    bindings.stages(), bindings.models());
            if (definition.strategy() == TrainingDatasetReadStrategy.SNAPSHOT && expected.size() == 1
                    && (!relation.splitIndependent() || relation.stageGraph().stages().size() != 1
                        || !relation.stageGraph().transfers().isEmpty())) {
                throw invalid("Snapshot Dataset requires a proven deterministic single-source projection/filter");
            }
            var outputSchema = DurableTabularExportPlanner.trainingOutputSchema(relation);
            requireOutputSchema(definition, relation, outputSchema);
            byte[] bytes = outputSchema.toByteArray();
            return new OutputSchema(Base64.getEncoder().encodeToString(bytes), Sha256Digests.sha256Hex(bytes));
        } catch (java.io.IOException | IllegalArgumentException invalidPlan) {
            throw invalid("Training Dataset source plan/schema is not an admitted Native export");
        }
    }

    private static void requireOutputSchema(Definition definition, AuthorizedRelation relation,
            io.substrait.proto.NamedStruct outputSchema) throws java.io.IOException {
        JsonNode declared = CanonicalJsonMapper.readTree(definition.schemaJson());
        var typedShuffle = definition.sources().size() == 2
                && definition.strategy() == TrainingDatasetReadStrategy.MATERIALIZED
                && hasVectorDeclaration(definition.schemaJson())
                ? RetainedTypedShuffleContract.require(relation) : List
                        .<org.pangrova.protocol.v2.ResultColumnLogicalType>of();
        for (var tensor : TrainingDatasetTensorLayout.read(STRICT.readTree(definition.canonicalJson()))) {
            int ordinal = relation.outputNames().indexOf(tensor.column());
            if (ordinal < 0 || !outputSchema.getStruct().getTypes(ordinal).hasBinary()) {
                throw invalid("Tensor Dataset projection must compile to the Native binary type");
            }
        }
        for (var tensor : TrainingDatasetVariableTensorLayout.read(STRICT.readTree(definition.canonicalJson()))) {
            int binary = relation.outputNames().indexOf(tensor.column());
            int shape = relation.outputNames().indexOf(tensor.shapeColumn());
            if (binary < 0 || shape < 0 || !outputSchema.getStruct().getTypes(binary).hasBinary()
                    || !outputSchema.getStruct().getTypes(shape).hasList()
                    || !outputSchema.getStruct().getTypes(shape).getList().getType().hasI32()) {
                throw invalid("Variable tensor Dataset requires Native binary and integer-list projections");
            }
        }
        if (declared.size() != relation.outputNames().size()) {
            throw invalid("Training Dataset declared schema differs from compiled source");
        }
        for (int i = 0; i < relation.outputNames().size(); i++) {
            String name = relation.outputNames().get(i);
            if (name.isBlank() || !declared.has(name)) {
                throw invalid("Training Dataset declared column differs from compiled output: " + name);
            }
            String declaration = text(declared, name);
            if (MANAGED_BLOB_ROW.equals(declaration) && definition.strategy() == TrainingDatasetReadStrategy.SNAPSHOT
                    && definition.sources().size() == 1) {
                requireManagedBlobRow(outputSchema, i);
            } else if (TrainingDatasetVectorProjection.declared(declaration)) {
                if (typedShuffle.isEmpty()) {
                    TrainingDatasetVectorProjection.requireCompiled(declaration, relation, outputSchema, i);
                } else {
                    TrainingDatasetVectorProjection.requireLogicalColumn(declaration, relation, outputSchema,
                            i, typedShuffle);
                }
            } else if (TrainingDatasetNestedProjection.declared(declaration)) {
                if (!TrainingDatasetNestedProjection.matches(declaration, relation.outputTypeNames().get(i),
                        outputSchema, i)) {
                    throw invalid("Training Dataset declared nested column differs from compiled output: " + name);
                }
            } else if (scalarType(declaration) != scalarType(relation.outputTypeNames().get(i))) {
                throw invalid("Training Dataset declared column differs from compiled output: " + name);
            }
        }
    }

    static void requireManagedBlobRow(io.substrait.proto.NamedStruct schema, int ordinal) {
        var type = schema.getStruct().getTypes(ordinal);
        if (!type.hasStruct() || type.getStruct().getTypesCount() != 2
                || !type.getStruct().getTypes(0).hasBinary() || !type.getStruct().getTypes(1).hasString()
                || !"data".equals(org.pangrova.protocol.substrait.SubstraitRelationLayout.nameAtTypePath(
                        schema, ordinal, List.of(0)))
                || !"uri".equals(org.pangrova.protocol.substrait.SubstraitRelationLayout.nameAtTypePath(
                        schema, ordinal, List.of(1)))) {
            throw invalid("Training Dataset Blob requires its exact data/uri ROW layout");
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

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
