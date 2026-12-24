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

    /** Exact bounded inline map or the original paged header whose map is committed per leaf. */
    public static Map<String, String> require(JsonNode definition) {
        var sources = definition.path("source_snapshots");
        var media = definition.get("external_media");
        var association = definition.get(FIELD);
        boolean multi = sources.isObject() && sources.size() > 1;
        if (!multi || media == null) {
            if (association != null || (media != null && !DatasetMediaPageDeclaration.isPaged(media)
                    && media.has("sourceAssociations"))) {
                throw invalid("Media source association requires an original multi-source external-media Dataset");
            }
            return Map.of();
        }
        if (!"SNAPSHOT".equals(definition.path("read_strategy").textValue())
                || definition.has("external_media_derivation")
                || sources.size() > DatasetSourceHold.MAX_SOURCES) {
            throw invalid("Multi-source external media requires its ordinary inline SNAPSHOT or paged SNAPSHOT cohort");
        }
        DatasetSourceConsistencyEvidence.requireMatch(
                definition.path(DatasetSourceConsistencyEvidence.FIELD), sources);
        if (DatasetMediaPageDeclaration.isPaged(media)) {
            if (association != null) {
                throw invalid("Paged media source associations must be committed in each original declaration page");
            }
            DatasetMediaPageDeclaration.readHeader(media);
            return Map.of();
        }
        var declaration = DatasetExternalMediaManifest.Declaration.readExact(media.toString());
        if (media.has("sourceAssociations")) {
            throw invalid("Inline media source associations belong to the original Dataset definition");
        }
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

    /** All mapped and label-only sources stay pinned/authorized, including paged definitions without an inline map. */
    public static boolean multi(JsonNode definition) {
        require(definition);
        return definition.has("external_media") && definition.path("source_snapshots").size() > 1;
    }

    /** Admit the original bounded declaration page against the immutable definition. */
    public static void requirePage(JsonNode definition, DatasetExternalMediaManifest.Declaration declaration) {
        var sources = new HashSet<String>();
        if (multi(definition) && DatasetMediaPageDeclaration.isPaged(definition.get("external_media"))) {
            definition.path("source_snapshots").fieldNames().forEachRemaining(sources::add);
        }
        requirePage(sources, declaration);
    }

    /** Revalidate each bounded leaf against the same immutable, independently authorized vector. */
    public static void requirePage(Set<String> sources, DatasetExternalMediaManifest.Declaration declaration) {
        var mapping = declaration.sourceAssociations();
        if (sources.isEmpty()) {
            if (!mapping.isEmpty()) {
                throw invalid("Singleton media cannot declare a paged source vector");
            }
            return;
        }
        if (sources.size() < 2 || !declaration.managedPublications().isEmpty()
                || mapping.size() != declaration.members().size() || !sources.containsAll(mapping.values())) {
            throw invalid("Paged media requires every ordinary member to match its exact original source vector");
        }
    }

    private static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException(message);
    }
}
