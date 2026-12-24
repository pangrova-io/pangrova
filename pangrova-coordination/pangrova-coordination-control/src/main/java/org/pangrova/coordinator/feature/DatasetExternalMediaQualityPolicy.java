package org.pangrova.coordinator.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.ai.control.feature.DatasetSimilarityReviewEvidence;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate;
import org.pangrova.governance.api.quality.FrozenMediaValidatorReport;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.AllowedUse;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Assignment;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Cohort;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.CohortKind;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Member;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Policy;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Split;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.Optional;
import java.util.stream.Collectors;

/** Maps the original logical policy and actual Worker evidence to the Governance decision. */
final class DatasetExternalMediaQualityPolicy {
    private DatasetExternalMediaQualityPolicy() {}

    static Policy read(JsonNode value, DatasetExternalMediaManifest.Declaration declaration) {
        try {
            requireShape(value, declaration.members().size());
            DatasetSimilarityReviewEvidence.read(value.get("similarityEvidence"));
            var uses = new ArrayList<AllowedUse>();
            value.path("allowedUses").forEach(node -> {
                if (!node.isTextual()) {
                    throw new IllegalArgumentException();
                }
                uses.add(AllowedUse.valueOf(node.textValue()));
            });
            var minimum = new EnumMap<Split, Integer>(Split.class);
            value.path("minimumCounts").properties().forEach(entry -> {
                if (!entry.getValue().isIntegralNumber() || !entry.getValue().canConvertToInt()) {
                    throw new IllegalArgumentException();
                }
                minimum.put(Split.valueOf(entry.getKey()), entry.getValue().intValue());
            });
            var assignments = new ArrayList<Assignment>();
            value.path("assignments").forEach(assignment -> {
                if (!assignment.isObject() || assignment.size() != 3) {
                    throw new IllegalArgumentException();
                }
                assignments.add(new Assignment(text(assignment, "memberId"), text(assignment, "groupId"),
                        Split.valueOf(text(assignment, "split"))));
            });
            var policy = new Policy(text(value, "revision"), uses, minimum, assignments,
                    readCohorts(value.path("cohorts"), declaration.members().size()));
            var roster = declaration.members().stream().map(DatasetExternalMediaManifest.DeclaredMember::memberId)
                    .collect(Collectors.toUnmodifiableSet());
            FrozenMediaQualityGate.requireExactRoster(policy, roster);
            readValidatorReport(value.get("validatorEvidence")).ifPresent(report -> report.requireExactRoster(roster));
            return policy;
        } catch (IllegalArgumentException failure) {
            throw invalid("Invalid frozen-media quality policy: require explicit usage, split counts and exact roster");
        }
    }

    static Optional<FrozenMediaValidatorReport> readValidatorReport(JsonNode value) {
        if (value == null) {
            return Optional.empty();
        }
        try {
            var normalized = value.deepCopy();
            org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration.normalizeOptionalObject(
                    normalized.path("thresholds"), "timeCoverage");
            for (var observation : normalized.path("members")) {
                org.pangrova.ai.control.feature.DatasetPagedMediaQualityDeclaration.normalizeOptionalObject(
                        observation, "eventTime");
            }
            return Optional.of(CanonicalJsonMapper.readExactValueUnchecked(
                    normalized.toString(), FrozenMediaValidatorReport.class));
        } catch (IllegalArgumentException malformed) {
            throw invalid("Invalid producer-attested media validation report: require bounded fields and exact digest");
        }
    }

    static void requireValidatorProducer(TrainingDatasetDefinitionValidator.Definition definition,
            String tenant, String principal) {
        TrainingDatasetDefinitionValidator.pagedMediaQuality(definition).ifPresent(header -> {
            if (header.validatorPlan() != null) {
                try {
                    header.validatorPlan().requireProducer(tenant, principal);
                } catch (IllegalArgumentException malformed) {
                    throw invalid(malformed.getMessage());
                }
            }
        });
        validatorReport(definition).ifPresent(report -> {
            try {
                report.requireProducer(tenant, principal);
            } catch (IllegalArgumentException malformed) {
                throw invalid(malformed.getMessage());
            }
        });
    }

    private static Optional<FrozenMediaValidatorReport> validatorReport(
            TrainingDatasetDefinitionValidator.Definition definition) {
        return TrainingDatasetDefinitionValidator.externalMediaQuality(definition).flatMap(policy ->
                readValidatorReport(TrainingDatasetDefinitionValidator.externalMediaQualityDocument(definition)
                        .get("validatorEvidence")));
    }

    private static void requirePassingValidator(FrozenMediaValidatorReport report) {
        var violations = report.violations();
        if (!violations.isEmpty()) {
            throw invalid("Producer-attested media validation blocked publication: " + violations.stream()
                    .map(Enum::name).sorted().collect(Collectors.joining(", ")));
        }
    }

    /** Apply the SDK's canonical digest shape only to new Dataset admission/publication. */
    static void requireCanonicalSimilarityEvidence(TrainingDatasetDefinitionValidator.Definition definition) {
        TrainingDatasetDefinitionValidator.externalMediaQuality(definition).ifPresent(policy -> {
            var evidence = DatasetSimilarityReviewEvidence.read(
                    TrainingDatasetDefinitionValidator.externalMediaQualityDocument(definition)
                            .get("similarityEvidence"));
            requireCanonicalEvidence(evidence);
            if (evidence != null) {
                try {
                    evidence.requireSourceBinding();
                } catch (IllegalArgumentException malformed) {
                    throw invalid(malformed.getMessage());
                }
            }
        });
    }

    private static void requireCanonicalEvidence(DatasetSimilarityReviewEvidence evidence) {
        if (evidence != null) {
            try {
                evidence.requireCanonicalDigests();
            } catch (IllegalArgumentException malformed) {
                throw invalid("New Dataset similarity evidence requires lowercase SHA-256 digests");
            }
        }
    }

    static Optional<DatasetExternalMediaQualityDecision> requirePublication(
            TrainingDatasetDefinitionValidator.Definition definition, DatasetExternalMediaManifest proof,
            String tenant, String principal, java.util.function.Supplier<DatasetMediaSliceDigests> verifiedSlices) {
        return evaluatePolicy(definition, proof).map(decision -> {
            requireCanonicalEvidence(decision.similarityEvidence());
            var similarity = decision.similarityEvidence();
            var validator = validatorReport(definition);
            try {
                validator.ifPresent(report -> {
                    report.requireProducer(tenant, principal);
                    requirePassingValidator(report);
                });
                if (similarity != null) {
                    similarity.requireSourceBinding();
                }
                var slices = verifiedSlices.get();
                slices.requireDistinct(proof);
                validator.ifPresent(report -> slices.requireReportedDigests(proof, report.memberDigests()));
                if (similarity != null) {
                    slices.requireSimilarityBinding(proof, similarity);
                }
                return decision.withSliceDigests(slices.sha256(proof));
            } catch (IllegalArgumentException failure) {
                throw invalid(failure.getMessage());
            }
        });
    }

    /** Replay only the original receipt. Never manufacture slice evidence for historical publications. */
    static void requireOriginalDecision(TrainingDatasetDefinitionValidator.Definition definition,
            DatasetExternalMediaManifest proof, Optional<DatasetExternalMediaQualityDecision> original) {
        var observed = evaluatePolicy(definition, proof);
        var validator = validatorReport(definition);
        validator.ifPresent(DatasetExternalMediaQualityPolicy::requirePassingValidator);
        var sliceDigest = original.map(DatasetExternalMediaQualityDecision::sliceDigestsSha256);
        boolean sourceBoundReview = observed.map(DatasetExternalMediaQualityDecision::similarityEvidence)
                .filter(review -> review.sourceBindingSha256() != null).isPresent();
        if ((validator.isPresent() || sourceBoundReview) && sliceDigest.isEmpty()) {
            throw invalid("Original producer-attested quality receipt lacks the verified retained slice roster");
        }
        if (sliceDigest.isPresent()) {
            observed = observed.map(decision -> decision.withSliceDigests(sliceDigest.orElseThrow()));
        }
        if (!original.equals(observed)) {
            throw invalid("Original Dataset external-media quality decision no longer matches its publication");
        }
    }

    private static Optional<DatasetExternalMediaQualityDecision> evaluatePolicy(
            TrainingDatasetDefinitionValidator.Definition definition, DatasetExternalMediaManifest proof) {
        return TrainingDatasetDefinitionValidator.externalMediaQuality(definition).map(policy -> {
            if (!definition.sha256().equals(proof.definitionSha256())) {
                throw invalid("Frozen media quality proof differs from the immutable Dataset definition");
            }
            String policySha = TrainingDatasetDefinitionValidator.externalMediaQualityFingerprint(definition);
            var report = FrozenMediaQualityGate.evaluate(definition.sha256(), proof.sha256(), policySha, policy,
                    proof.members().stream().map(member -> new Member(member.memberId(), member.objectSha256(),
                            member.offset(), member.length())).toList());
            if (!report.allowsPublication()) {
                throw invalid("Frozen media quality blocked publication: " + report.violations().stream()
                        .map(Enum::name).sorted().collect(Collectors.joining(", ")));
            }
            return new DatasetExternalMediaQualityDecision(DatasetExternalMediaQualityDecision.EXACT_MEDIA_V1,
                    report.definitionSha256(), report.proofRootSha256(), report.policySha256(),
                    policy.allowedUses().stream().map(Enum::name).toList(),
                    report.splitCounts().entrySet().stream().collect(Collectors.toUnmodifiableMap(
                            split -> split.getKey().name(), java.util.Map.Entry::getValue)),
                    DatasetSimilarityReviewEvidence.read(
                            TrainingDatasetDefinitionValidator.externalMediaQualityDocument(definition)
                                    .get("similarityEvidence")));
        });
    }

    private static java.util.List<Cohort> readCohorts(JsonNode value, int requiredMembers) {
        if (value.isMissingNode()) {
            return java.util.List.of();
        }
        if (!value.isArray() || value.isEmpty() || value.size() > DatasetExternalMediaManifest.MAX_REVIEW_MEMBERS) {
            throw new IllegalArgumentException("Media cohorts must be explicit and bounded");
        }
        var cohorts = new ArrayList<Cohort>(value.size());
        for (var cohort : value) {
            var rawMembers = cohort.path("members");
            if (!cohort.isObject() || cohort.size() != 4 || !rawMembers.isArray()
                    || rawMembers.size() < 2 || rawMembers.size() > requiredMembers
                    || rawMembers.size() > DatasetExternalMediaManifest.MAX_REVIEW_MEMBERS) {
                throw new IllegalArgumentException("Invalid media cohort or member count");
            }
            var members = new ArrayList<String>(rawMembers.size());
            for (var member : rawMembers) {
                if (!member.isTextual()) {
                    throw new IllegalArgumentException("Invalid media cohort member");
                }
                members.add(member.textValue());
            }
            cohorts.add(new Cohort(text(cohort, "id"), CohortKind.valueOf(text(cohort, "kind")),
                    text(cohort, "evidenceSha256"), members));
        }
        return cohorts;
    }

    private static void requireShape(JsonNode value, int requiredMembers) {
        var expected = new java.util.HashSet<>(java.util.Set.of("revision", "allowedUses", "minimumCounts",
                "assignments"));
        if (value != null && value.has("cohorts")) {
            expected.add("cohorts");
        }
        if (value != null && value.has("similarityEvidence")) {
            expected.add("similarityEvidence");
        }
        if (value != null && value.has("validatorEvidence")) {
            expected.add("validatorEvidence");
        }
        if (value == null || !value.isObject() || value.size() != expected.size()
                || expected.stream().anyMatch(name -> !value.has(name))
                || !value.path("allowedUses").isArray()
                || value.path("allowedUses").size() > AllowedUse.values().length
                || !value.path("minimumCounts").isObject()
                || value.path("minimumCounts").size() > Split.values().length
                || !value.path("assignments").isArray()
                || value.path("assignments").size() != requiredMembers) {
            throw new IllegalArgumentException();
        }
    }

    private static String text(JsonNode obj, String name) {
        var field = obj.path(name);
        if (!field.isTextual()) {
            throw new IllegalArgumentException();
        }
        return field.textValue();
    }

    private static PangrovaException invalid(String message) {
        return new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE, message);
    }
}
