package org.pangrova.ai.control.feature;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.protocol.source.SourceSnapshotCodec.PublicationIdentity;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.HashSet;

/** The immutable, server-authored selection stored in an existing Dataset version definition. */
@Internal
public record DatasetRealtimeHistorySelector(String sourceId, PublicationIdentity base,
        String exactScopeSha256, String commitFingerprint, String stream, String checkpoint,
        CdcSourceIncarnation source) {
    public static final String DEFINITION_FIELD = "source_event_history";
    private static final int MAX_IDENTITY_BYTES = 2048;

    public DatasetRealtimeHistorySelector {
        Objects.requireNonNull(base);
        Objects.requireNonNull(source);
        if (sourceId == null || sourceId.split("\\.", -1).length != 3
                || java.util.Arrays.stream(sourceId.split("\\.", -1)).anyMatch(String::isBlank)
                || !bounded(sourceId) || !bounded(stream) || !bounded(checkpoint)
                || !bounded(source.provider()) || !bounded(source.incarnation())
                || !Sha256Digests.isSha256Hex(exactScopeSha256)
                || !Sha256Digests.isSha256Hex(commitFingerprint)) {
            throw new IllegalArgumentException("Invalid immutable retained event history selector");
        }
    }

    private static boolean bounded(String value) {
        return value != null && !value.isBlank()
                && value.getBytes(StandardCharsets.UTF_8).length <= MAX_IDENTITY_BYTES;
    }

    /** Reads only the immutable persisted original selector, never a caller's split, scope or manifest. */
    public static Optional<DatasetRealtimeHistorySelector> fromDefinition(
            FeatureCatalogStore.TrainingDatasetVersion logical) {
        JsonNode tree;
        try {
            tree = CanonicalJsonMapper.readTree(logical.definitionJson());
        } catch (IOException failure) {
            throw new IllegalArgumentException("Invalid persisted Dataset definition", failure);
        }
        if (tree == null || !tree.has(DEFINITION_FIELD)) return Optional.empty();
        String canonical = CanonicalJsonMapper.writeValueAsStringUnchecked(DatasetDefinitionJson.canonicalize(tree));
        if (!Sha256Digests.matchesSha256(canonical.getBytes(StandardCharsets.UTF_8), logical.definitionSha256())) {
            throw new IllegalArgumentException("Retained event history differs from its original definition digest");
        }
        var selector = decode(tree.get(DEFINITION_FIELD));
        if (!logical.sourceSnapshots().equals(Map.of(selector.sourceId(), Long.toString(selector.base().version())))) {
            throw new IllegalArgumentException("Retained event history source differs from its original Dataset");
        }
        return Optional.of(selector);
    }

    /** Decodes only the exact immutable persisted selector fields. */
    public static DatasetRealtimeHistorySelector decode(JsonNode node) {
        requireFields(node, Set.of("sourceId", "base", "exactScopeSha256", "commitFingerprint", "stream",
                "checkpoint", "source"));
        var baseNode = node.path("base");
        requireFields(baseNode, Set.of("version", "membershipId", "manifestSha256", "schemaSha256"));
        var version = baseNode.path("version");
        if (!version.isIntegralNumber() || !version.canConvertToLong()) {
            throw new IllegalArgumentException("Invalid retained history base version");
        }
        var base = new PublicationIdentity(version.longValue(), text(baseNode, "membershipId"),
                text(baseNode, "manifestSha256"), text(baseNode, "schemaSha256"));
        var sourceNode = node.path("source");
        requireFields(sourceNode, Set.of("provider", "incarnation"));
        var source = new CdcSourceIncarnation(text(sourceNode, "provider"), text(sourceNode, "incarnation"));
        return new DatasetRealtimeHistorySelector(text(node, "sourceId"), base, text(node, "exactScopeSha256"),
                text(node, "commitFingerprint"), text(node, "stream"), text(node, "checkpoint"), source);
    }

    private static void requireFields(JsonNode node, Set<String> expected) {
        if (node == null || !node.isObject()) throw new IllegalArgumentException("Missing retained event selector");
        var fields = new HashSet<String>();
        node.fieldNames().forEachRemaining(fields::add);
        if (!fields.equals(expected)) throw new IllegalArgumentException("Unexpected retained event selector fields");
    }

    private static String text(JsonNode node, String name) {
        var value = node.path(name);
        if (!value.isTextual()) throw new IllegalArgumentException("Invalid retained event selector field: " + name);
        return value.textValue();
    }

    /** Uses the existing common canonical JSON mapper. */
    public JsonNode encode() {
        try {
            return CanonicalJsonMapper.readTree(CanonicalJsonMapper.writeValueAsString(this));
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot serialize immutable retained event history selector", failure);
        }
    }

    /** Verifies the neutral selection against its original enrolled Dataset source hold. */
    public void requireHold(DatasetSourceHold hold) {
        var selected = hold.source();
        String baseReadIdentity = "lance-v1:" + base.membershipId() + ":" + base.manifestSha256();
        if (!sourceId.equals(selected.id()) || !"LANCE".equals(selected.format())
                || !Long.toString(base.version()).equals(selected.snapshot())
                || !Sha256Digests.equalSha256(base.schemaSha256(), selected.schemaFingerprint())
                || !baseReadIdentity.equals(hold.readIdentity())) {
            throw new IllegalArgumentException("Retained event history differs from its original Dataset hold");
        }
    }
}
