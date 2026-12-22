package org.pangrova.persistence.materialization.postgresql;

import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.TargetLag;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.enums.SecurityMode;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.identity.StrategyId;
import org.pangrova.materialization.api.port.AttemptCommandIntent;

/** Strict codec for the immutable requested intent inside an existing command receipt. */
final class MaterializationCommandIntentJson {
    private static final int VERSION = 1;

    private MaterializationCommandIntentJson() {}

    static void write(ObjectNode receipt, AttemptCommandIntent intent, MaterializationId object, Principal requester) {
        receipt.put("intent_version", VERSION);
        receipt.set("intent", encode(intent));
        receipt.put("intent_sha256", intent.fingerprint(object, requester));
    }

    static Optional<AttemptCommandIntent> read(JsonNode receipt, MaterializationId object, Principal requester) {
        if (!receipt.has("intent_version") && !receipt.has("intent") && !receipt.has("intent_sha256")) {
            return Optional.empty();
        }
        if (!receipt.path("intent_version").isIntegralNumber() || !receipt.path("intent_version").canConvertToInt()
                || receipt.path("intent_version").intValue() != VERSION
                || !receipt.path("intent").isObject()) {
            throw new IllegalArgumentException("command intent version or shape is invalid");
        }
        JsonNode input = receipt.get("intent");
        AttemptCommandIntent decoded = decode(input);
        if (!encode(decoded).equals(input) || !Sha256Digests.equalSha256(decoded.fingerprint(object, requester),
                text(receipt, "intent_sha256"))) {
            throw new IllegalArgumentException("canonical command intent does not match its fingerprint");
        }
        return Optional.of(decoded);
    }

    private static ObjectNode encode(AttemptCommandIntent intent) {
        ObjectNode output = MaterializationJson.mapper().createObjectNode();
        if (intent instanceof AttemptCommandIntent.Definition definition) {
            output.put("operation", definition.operation().name());
            output.put("kind", definition.kind().name());
            output.put("canonical_sql", definition.canonicalSql());
            output.put("definer", definition.definer().name());
            var groups = output.putArray("groups");
            definition.groups().stream().sorted().forEach(groups::add);
            output.put("security", definition.security().name());
            output.put("mode", definition.mode().name());
            optional(output, "strategy", definition.strategy().map(StrategyId::value));
            optional(output, "target_lag", definition.targetLag().map(lag -> lag.value().toString()));
            var properties = output.putObject("session_properties");
            definition.sessionProperties().entrySet().stream().sorted(Map.Entry.comparingByKey())
                    .forEach(entry -> properties.put(entry.getKey(), entry.getValue()));
            output.put("if_not_exists", definition.ifNotExists());
        } else if (intent instanceof AttemptCommandIntent.Refresh refresh) {
            output.put("operation", "REFRESH");
            output.put("trigger", refresh.trigger().name());
            optional(output, "due", refresh.due().map(Instant::toString));
        } else if (intent instanceof AttemptCommandIntent.NoWorkRefresh unchanged) {
            output.put("operation", "REFRESH_NO_WORK");
            output.put("source_vector_sha256", unchanged.sourceVectorSha256());
        } else if (intent instanceof AttemptCommandIntent.ModeChange change) {
            output.put("operation", "SET_REFRESH_MODE");
            output.put("mode", change.mode().name());
            optional(output, "requested_strategy", change.requestedStrategy().map(StrategyId::value));
            optional(output, "selected_strategy", change.selectedStrategy().map(StrategyId::value));
        } else {
            throw new IllegalArgumentException("unknown materialization command intent");
        }
        return output;
    }

    private static AttemptCommandIntent decode(JsonNode intent) {
        String operation = text(intent, "operation");
        return switch (operation) {
            case "CREATE", "CREATE_OR_REPLACE" -> definition(intent, operation);
            case "REFRESH" -> new AttemptCommandIntent.Refresh(TriggerKind.valueOf(text(intent, "trigger")),
                    optional(intent, "due").map(Instant::parse));
            case "REFRESH_NO_WORK" -> new AttemptCommandIntent.NoWorkRefresh(text(intent, "source_vector_sha256"));
            case "SET_REFRESH_MODE" -> new AttemptCommandIntent.ModeChange(
                    RefreshMode.valueOf(text(intent, "mode")),
                    optional(intent, "requested_strategy").map(StrategyId::new),
                    optional(intent, "selected_strategy").map(StrategyId::new));
            default -> throw new IllegalArgumentException("unknown materialization command intent operation");
        };
    }

    private static AttemptCommandIntent.Definition definition(JsonNode intent, String operation) {
        JsonNode groupsNode = intent.path("groups");
        JsonNode propertiesNode = intent.path("session_properties");
        JsonNode ifNotExists = intent.path("if_not_exists");
        if (!groupsNode.isArray() || !propertiesNode.isObject() || !ifNotExists.isBoolean()) {
            throw new IllegalArgumentException("definition command intent has an invalid options shape");
        }
        Set<String> groups = new LinkedHashSet<>();
        groupsNode.forEach(group -> {
            if (!group.isTextual() || !groups.add(group.textValue())) {
                throw new IllegalArgumentException("definition command groups must be distinct strings");
            }
        });
        Map<String, String> properties = new LinkedHashMap<>();
        propertiesNode.fields().forEachRemaining(entry -> {
            if (!entry.getValue().isTextual()) {
                throw new IllegalArgumentException("definition command property must be textual");
            }
            properties.put(entry.getKey(), entry.getValue().textValue());
        });
        return new AttemptCommandIntent.Definition(MaterializationDefinitionOperation.valueOf(operation),
                MaterializationKind.valueOf(text(intent, "kind")), text(intent, "canonical_sql"),
                new Principal(text(intent, "definer")), groups,
                SecurityMode.valueOf(text(intent, "security")), RefreshMode.valueOf(text(intent, "mode")),
                optional(intent, "strategy").map(StrategyId::new),
                optional(intent, "target_lag").map(Duration::parse).map(TargetLag::new),
                properties, ifNotExists.booleanValue());
    }

    private static void optional(ObjectNode node, String key, Optional<String> value) {
        if (value.isPresent()) {
            node.put(key, value.orElseThrow());
        } else {
            node.putNull(key);
        }
    }

    private static Optional<String> optional(JsonNode node, String key) {
        if (node.has(key) && node.get(key).isNull()) {
            return Optional.empty();
        }
        return Optional.of(text(node, key));
    }

    private static String text(JsonNode node, String key) {
        JsonNode value = node.path(key);
        if (!value.isTextual()) {
            throw new IllegalArgumentException("missing intent text: " + key);
        }
        return value.textValue();
    }
}
