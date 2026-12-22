package org.pangrova.coordinator.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaQualityDecision;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.AllowedUse;
import org.pangrova.governance.runtime.quality.FrozenMediaQualityGate.Assignment;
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
            var policy = new Policy(text(value, "revision"), uses, minimum, assignments);
            FrozenMediaQualityGate.requireExactRoster(policy,
                    declaration.members().stream().map(DatasetExternalMediaManifest.DeclaredMember::memberId)
                            .collect(Collectors.toUnmodifiableSet()));
            return policy;
        } catch (IllegalArgumentException failure) {
            throw invalid("Invalid frozen-media quality policy: require explicit usage, split counts and exact roster");
        }
    }

    static Optional<DatasetExternalMediaQualityDecision> requirePublication(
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
                            split -> split.getKey().name(), java.util.Map.Entry::getValue)));
        });
    }

    private static void requireShape(JsonNode value, int requiredMembers) {
        if (value == null || !value.isObject() || value.size() != 4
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
