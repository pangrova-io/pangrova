package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Producer-declared media-to-source association inside the original immutable Dataset definition.
 * This is not cross-engine transactional or physical row provenance.
 */
@Internal
public final class DatasetExternalMediaSourceAssociation {
    public static final String FIELD = "external_media_sources";

    private DatasetExternalMediaSourceAssociation() {}

    /** Exact bounded inline ordinary multi-source cohort; existing singleton wire remains unchanged. */
    public static Map<String, String> require(JsonNode definition) {
        var sources = definition.path("source_snapshots");
        var media = definition.get("external_media");
        var association = definition.get(FIELD);
        boolean multi = sources.isObject() && sources.size() > 1;
        if (!multi || media == null) {
            if (association != null) {
                throw invalid("Media source association requires an original multi-source external-media Dataset");
            }
            return Map.of();
        }
        if (!"SNAPSHOT".equals(definition.path("read_strategy").textValue())
                || definition.has("external_media_derivation") || DatasetMediaPageDeclaration.isPaged(media)
                || sources.size() > DatasetSourceHold.MAX_SOURCES) {
            throw invalid("Multi-source external media requires its ordinary inline SNAPSHOT cohort");
        }
        DatasetSourceConsistencyEvidence.requireMatch(
                definition.path(DatasetSourceConsistencyEvidence.FIELD), sources);
        var declaration = DatasetExternalMediaManifest.Declaration.readExact(media.toString());
        if (!declaration.managedPublications().isEmpty()) {
            throw invalid("Multi-source managed media requires independent per-source copy custody");
        }
        if (association == null || !association.isObject() || association.size() != declaration.members().size()) {
            throw invalid("Multi-source external media requires exactly one source association per member");
        }
        Set<String> memberIds = new HashSet<>();
        declaration.members().forEach(member -> memberIds.add(member.memberId()));
        var result = new HashMap<String, String>();
        association.fields().forEachRemaining(entry -> {
            String source = entry.getValue().textValue();
            if (!memberIds.contains(entry.getKey()) || source == null || !sources.has(source)
                    || !sources.path(source).isTextual()) {
                throw invalid("External media member differs from its exact declared source vector");
            }
            result.put(entry.getKey(), source);
        });
        if (!result.keySet().equals(memberIds)) {
            throw invalid("Multi-source external media association is incomplete");
        }
        return Map.copyOf(result);
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }
}
