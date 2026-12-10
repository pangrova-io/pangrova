package org.pangrova.connector.api.metadata;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Separates Pangrova-owned catalog metadata from settings supplied to a connector or federation provider. */
public final class ConnectorCatalogProperties {
    private static final String PROFILE = "pangrova.artifact.storage-profile.";
    public static final String ARTIFACT_PROFILE_NAME = PROFILE + "name";
    public static final String ARTIFACT_PROFILE_INCARNATION = PROFILE + "incarnation-id";
    public static final String ARTIFACT_PROFILE_REVISION = PROFILE + "revision";
    private static final Set<String> CONTROL_METADATA = Set.of(
            ARTIFACT_PROFILE_NAME, ARTIFACT_PROFILE_INCARNATION, ARTIFACT_PROFILE_REVISION);

    private ConnectorCatalogProperties() {}

    /** Project only the three owned keys away. Do not interpret any value or change an ordinary provider setting. */
    public static Map<String, String> forProvider(Map<String, String> raw) {
        if (CONTROL_METADATA.stream().noneMatch(raw::containsKey)) return Map.copyOf(raw);
        var provider = new HashMap<>(raw);
        provider.keySet().removeAll(CONTROL_METADATA);
        return Map.copyOf(provider);
    }
}
