package org.pangrova.coordinator.feature;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetMediaPageDeclaration;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;

/** References an already published original input and an immutable proved derived-media output roster. */
record DatasetExternalMediaDerivation(Input original, Input supersedes, String programVersion, String programSha256,
        String parametersSha256, String modelSha256, String outputSchemaSha256,
        @JsonInclude(JsonInclude.Include.NON_NULL) Map<String, String> outputMembers,
        @JsonInclude(JsonInclude.Include.NON_EMPTY) List<Approval> annotationApprovals,
        @JsonInclude(JsonInclude.Include.NON_NULL) NativeGeneratedValue nativeGeneratedValue,
        @JsonInclude(JsonInclude.Include.NON_NULL) DatasetMediaPageDeclaration.Header outputDeclaration) {

    /** Caller nominates the exact existing generated publication; this is not proof by itself. */
    record NativeGeneratedValue(String artifactId, String generation, String sourceId, String sourceSnapshot,
            String manifestSha256, String targetColumn, String modelSignatureSha256) {
        private static final int MAX_ID_BYTES = 2048;

        NativeGeneratedValue {
            if (!bounded(artifactId, MAX_ID_BYTES) || !bounded(sourceId, MAX_ID_BYTES)
                    || !bounded(sourceSnapshot, 1024) || !bounded(targetColumn, 128)
                    || !Sha256Digests.isSha256Hex(generation) || !Sha256Digests.isSha256Hex(manifestSha256)
                    || !Sha256Digests.isSha256Hex(modelSignatureSha256)) {
                throw invalid("Native generated media requires exact bounded publication identity");
            }
        }

        private static boolean bounded(String value, int maximum) {
            return value != null && !value.isBlank() && value.getBytes(
                    java.nio.charset.StandardCharsets.UTF_8).length <= maximum;
        }
    }

    record Approval(UUID annotationId, UUID eventId, String annotationSha256) {
        Approval {
            Objects.requireNonNull(annotationId);
            Objects.requireNonNull(eventId);
            Sha256Digests.requireSha256(annotationSha256, "approved annotation revision");
        }
    }

    DatasetExternalMediaDerivation(Input original, Input supersedes, String programVersion, String programSha256,
            String parametersSha256, String modelSha256, String outputSchemaSha256, Map<String, String> outputMembers) {
        this(original, supersedes, programVersion, programSha256, parametersSha256, modelSha256, outputSchemaSha256,
                outputMembers, List.of(), null, null);
    }

    DatasetExternalMediaDerivation(Input original, Input supersedes, String programVersion, String programSha256,
            String parametersSha256, String modelSha256, String outputSchemaSha256, Map<String, String> outputMembers,
            List<Approval> annotationApprovals) {
        this(original, supersedes, programVersion, programSha256, parametersSha256, modelSha256, outputSchemaSha256,
                outputMembers, annotationApprovals, null, null);
    }
    DatasetExternalMediaDerivation(Input original, Input supersedes, String programVersion, String programSha256,
            String parametersSha256, String modelSha256, String outputSchemaSha256, Map<String, String> outputMembers,
            List<Approval> annotationApprovals, NativeGeneratedValue nativeGeneratedValue) {
        this(original, supersedes, programVersion, programSha256, parametersSha256, modelSha256, outputSchemaSha256,
                outputMembers, annotationApprovals, nativeGeneratedValue, null);
    }

    record Input(String catalog, String schema, String dataset, long version, String manifestSha256,
            String mediaRootSha256) {
        Input {
            var logical = new QualifiedTableName(catalog, schema, dataset);
            catalog = logical.catalog();
            schema = logical.schema();
            dataset = logical.table();
            if (version <= 0) {
                throw invalid("Derived media requires a published Dataset version");
            }
            Sha256Digests.requireSha256(manifestSha256, "original Dataset manifest");
            Sha256Digests.requireSha256(mediaRootSha256, "original Dataset media root");
        }

        Key key(String tenant) {
            return new Key(new TrainingDatasetId(tenant, catalog, schema, dataset), version);
        }
    }

    DatasetExternalMediaDerivation {
        java.util.Objects.requireNonNull(original);
        if (programVersion == null || programVersion.isBlank()
                || programVersion.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 128) {
            throw invalid("Derived media requires an exact program version");
        }
        Sha256Digests.requireSha256(programSha256, "derivation program");
        Sha256Digests.requireSha256(parametersSha256, "derivation parameters");
        if (modelSha256 != null) {
            Sha256Digests.requireSha256(modelSha256, "derivation model");
        }
        if (nativeGeneratedValue != null && !Sha256Digests.isSha256Hex(modelSha256)) {
            throw invalid("Native generated media requires an exact model artifact digest");
        }
        Sha256Digests.requireSha256(outputSchemaSha256, "derivation output schema");
        if ((outputMembers == null) == (outputDeclaration == null)) {
            throw invalid("Derived media requires one exact output declaration format");
        }
        if (outputMembers != null) {
            outputMembers = Map.copyOf(outputMembers);
            if (outputMembers.isEmpty() || outputMembers.size() > DatasetExternalMediaManifest.MAX_DECLARED_MEMBERS) {
                throw invalid("Derived media requires the complete bounded output roster");
            }
        } else if (nativeGeneratedValue != null) {
            throw invalid("Paged derived media requires its independent exact Native producer evidence");
        }
        annotationApprovals = List.copyOf(annotationApprovals).stream()
                .sorted(Comparator.comparing(Approval::annotationId)).toList();
        if (annotationApprovals.size() > DatasetExternalMediaManifest.MAX_REVIEW_MEMBERS
                || annotationApprovals.stream().map(Approval::annotationId).distinct().count()
                        != annotationApprovals.size()
                || annotationApprovals.stream().map(Approval::eventId).distinct().count()
                        != annotationApprovals.size()) {
            throw invalid("Derived media requires bounded distinct original annotation approvals");
        }
        if (outputMembers != null) {
            for (var digest : outputMembers.values()) {
                Sha256Digests.requireSha256(digest, "derived media output member");
            }
        }
    }

    @Override public Map<String, String> outputMembers() {
        return outputMembers == null ? null : Map.copyOf(outputMembers);
    }

    boolean pagedOutput() { return outputDeclaration != null; }

    /** The original declaration root already commits each exact output member ID, digest and extent. */
    static DatasetExternalMediaDerivation readPaged(JsonNode node, DatasetMediaPageDeclaration.Header header) {
        try {
            if (!(node instanceof ObjectNode recipe)
                    || recipe.size() != 8 + (recipe.has("annotationApprovals") ? 1 : 0)
                    || (recipe.has("annotationApprovals") && (!recipe.path("annotationApprovals").isArray()
                            || recipe.path("annotationApprovals").isEmpty()))
                    || recipe.has("outputMembers") || recipe.has("nativeGeneratedValue")
                    || !DatasetMediaPageDeclaration.readHeader(recipe.required("outputDeclaration")).equals(header)) {
                throw new IllegalArgumentException("Derived paged output differs from its original declaration root");
            }
            var normalized = recipe.deepCopy().putNull("outputMembers").putNull("nativeGeneratedValue");
            if (!normalized.has("annotationApprovals")) {
                normalized.putArray("annotationApprovals");
            }
            var bound = CanonicalJsonMapper.readExactValueUnchecked(
                    normalized.toString(), DatasetExternalMediaDerivation.class);
            if (!header.equals(bound.outputDeclaration())) {
                throw new IllegalArgumentException("Derived paged output changes its exact declaration root");
            }
            return bound;
        } catch (IllegalArgumentException failure) {
            throw invalid("Invalid immutable paged derived-media recipe or output declaration commitment");
        }
    }

    void requirePagedOutputSchema(String observedSchema) {
        if (!pagedOutput() || !Sha256Digests.equalSha256(outputSchemaSha256, observedSchema)) {
            throw invalid("Derived paged output schema differs from its sealed recipe");
        }
    }

    static DatasetExternalMediaDerivation read(JsonNode node, DatasetExternalMediaManifest.Declaration declaration) {
        try {
            if (!(node instanceof ObjectNode recipe)
                    || recipe.size() != 8 + (recipe.has("annotationApprovals") ? 1 : 0)
                            + (recipe.has("nativeGeneratedValue") ? 1 : 0)
                    || (recipe.has("annotationApprovals") && (!recipe.path("annotationApprovals").isArray()
                            || recipe.path("annotationApprovals").isEmpty()))
                    || (recipe.has("nativeGeneratedValue") && !recipe.path("nativeGeneratedValue").isObject())
                    || recipe.has("outputDeclaration") || !node.path("outputMembers").isObject()
                    || node.path("outputMembers").size() != declaration.members().size()) {
                throw new IllegalArgumentException("Derived output does not cover its declaration");
            }
            var normalized = recipe.deepCopy().putNull("outputDeclaration");
            if (!normalized.has("annotationApprovals")) {
                normalized.putArray("annotationApprovals");
            }
            if (!normalized.has("nativeGeneratedValue")) {
                normalized.putNull("nativeGeneratedValue");
            }
            var bound = CanonicalJsonMapper.readExactValueUnchecked(
                    normalized.toString(), DatasetExternalMediaDerivation.class);
            var originalDigests = declaration.members().stream().collect(Collectors.toUnmodifiableMap(
                    DatasetExternalMediaManifest.DeclaredMember::memberId,
                    DatasetExternalMediaManifest.DeclaredMember::objectSha256));
            if (!bound.outputMembers().equals(originalDigests)) {
                throw invalid("Derived media digest roster differs from its original output declaration");
            }
            return bound;
        } catch (IllegalArgumentException failure) {
            throw invalid("Invalid immutable derived-media recipe or incomplete output roster");
        }
    }

    Key requireOriginalInput(Key target) {
        var inputKey = original.key(target.id().tenantId());
        if (inputKey.equals(target)) {
            throw invalid("Derived media input must be a different already published Dataset version");
        }
        return inputKey;
    }

    java.util.Optional<Key> requirePredecessor(Key target) {
        if (supersedes == null) {
            return java.util.Optional.empty();
        }
        var prior = supersedes.key(target.id().tenantId());
        if (!prior.id().equals(target.id()) || prior.version() >= target.version()) {
            throw invalid("Media revision predecessor must be an earlier version of the same logical Dataset");
        }
        return java.util.Optional.of(prior);
    }

    /** New derived output declarations must expose exactly the complete output bytes.
     * Original input members and historical derivation definitions may still be slices.
     */
    void requireCompleteDeclaration(DatasetExternalMediaManifest.Declaration declaration) {
        declaration.members().forEach(member ->
                requireCompleteOutput(member.offset(), member.length(), member.object().sizeBytes()));
    }

    private static void requireCompleteOutput(long offset, long length, long objectSize) {
        if (offset != 0 || length <= 0 || length != objectSize) {
            throw invalid("Derived media requires complete non-empty output object bytes");
        }
    }

    void requireOutput(String observedSchema, DatasetExternalMediaManifest proof) {
        proof.members().forEach(member ->
                requireCompleteOutput(member.offset(), member.length(), member.object().sizeBytes()));
        var verified = proof.members().stream().collect(Collectors.toUnmodifiableMap(
                DatasetExternalMediaManifest.Member::memberId, DatasetExternalMediaManifest.Member::objectSha256));
        if (pagedOutput() || !Sha256Digests.equalSha256(outputSchemaSha256, observedSchema)
                || !verified.equals(outputMembers)) {
            throw invalid("Derived media Worker proof or output schema differs from its sealed recipe");
        }
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
