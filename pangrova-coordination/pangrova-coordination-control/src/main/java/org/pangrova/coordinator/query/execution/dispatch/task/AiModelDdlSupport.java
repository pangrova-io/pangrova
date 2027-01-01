package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.identity.UserIdentity;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Shared strict property parsing for native AI model DDL statements. */
final class AiModelDdlSupport {

    private AiModelDdlSupport() {}

    static UserIdentity requireIdentity(StatementExecutionContext context, String statement) {
        UserIdentity user = context.session() != null
                ? context.session().userIdentity() : null;
        if (user == null) {
            throw new PangrovaException(
                    PangrovaErrorCode.ACCESS_DENIED,
                    statement + " requires an authenticated session");
        }
        return user;
    }

    static void requireSupportedProperties(
            Map<String, String> properties, Set<String> supported, String operation) {
        for (String property : properties.keySet()) {
            if (!supported.contains(property)) {
                throw new IllegalArgumentException(
                        "Unsupported " + operation + " property: " + property);
            }
        }
    }

    static String requireProperty(Map<String, String> properties, String name, String operation) {
        String value = properties.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                    operation + " property required: " + name);
        }
        return value;
    }

    static AiModelKind kind(String value) {
        AiModelKind kind;
        try {
            kind = AiModelKind.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException(
                    "AI model kind must be AI_COMPLETE or MULTIMODAL: " + value, failure);
        }
        if (!kind.generative()) {
            throw new IllegalArgumentException(
                    "AI model kind must be AI_COMPLETE or MULTIMODAL: " + value);
        }
        return kind;
    }

    static String apiKeySecret(Map<String, String> properties) {
        String authentication = properties.getOrDefault("authentication", "bearer")
                .trim().toLowerCase(Locale.ROOT);
        if (!authentication.equals("bearer") && !authentication.equals("none")) {
            throw new IllegalArgumentException(
                    "AI model authentication must be 'bearer' or 'none'");
        }
        if (authentication.equals("none")) {
            if (properties.containsKey("api_key_secret")) {
                throw new IllegalArgumentException(
                        "authentication=none must not declare api_key_secret");
            }
            return "";
        }
        return requireProperty(properties, "api_key_secret", "AI model");
    }

    static List<String> capabilities(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("AI model property required: capabilities");
        }
        var seen = new LinkedHashSet<String>();
        var capabilities = new ArrayList<String>();
        for (String token : raw.split(",", -1)) {
            String value = token.trim();
            if (value.isEmpty()) {
                throw new IllegalArgumentException(
                        "AI model capabilities must not contain empty entries");
            }
            if (!seen.add(value)) {
                throw new IllegalArgumentException("Duplicate AI model capability: " + value);
            }
            capabilities.add(value);
        }
        capabilities.sort((left, right) -> Arrays.compareUnsigned(
                left.getBytes(StandardCharsets.UTF_8), right.getBytes(StandardCharsets.UTF_8)));
        return List.copyOf(capabilities);
    }

    static int parseInt(String value, String property, String operation) {
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException(
                    operation + " property must be an integer: " + property, failure);
        }
    }

    static int parsePositiveInt(String value, String property, String operation) {
        int parsed = parseInt(value, property, operation);
        if (parsed <= 0) {
            throw new IllegalArgumentException(
                    operation + " property must be positive: " + property);
        }
        return parsed;
    }

    static int parseNonNegativeInt(String value, String property, String operation) {
        int parsed = parseInt(value, property, operation);
        if (parsed < 0) {
            throw new IllegalArgumentException(
                    operation + " property must not be negative: " + property);
        }
        return parsed;
    }

    static long parseNonNegativeLong(String value, String property, String operation) {
        try {
            long parsed = Long.parseLong(value.trim());
            if (parsed < 0) {
                throw new IllegalArgumentException(
                        operation + " property must not be negative: " + property);
            }
            return parsed;
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException(
                    operation + " property must be an integer: " + property, failure);
        }
    }
}
