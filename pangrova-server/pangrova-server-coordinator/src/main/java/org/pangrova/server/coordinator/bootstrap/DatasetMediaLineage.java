package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.metastore.client.TrainingDatasetClient.Key;
import org.pangrova.metastore.client.TrainingDatasetClient.Row;
import org.pangrova.metastore.client.TrainingMediaRelease;
import org.pangrova.metastore.client.TrainingMediaRelease.Input;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;

/** Deterministic projection of a sealed definition and its append-only review history. */
final class DatasetMediaLineage {
    private DatasetMediaLineage() {}

    static Optional<TrainingMediaRelease> release(Row row, DatasetLedger ledger) {
        String root = ledger.media == null ? ledger.paged.root : ledger.media.sha256();
        if (root == null || ledger.snapshot == null) return Optional.empty();
        String manifest = ledger.snapshot.manifestSha256();
        var approved = new TreeSet<>(ByteString.unsignedLexicographicalComparator());
        var withdrawn = new TreeSet<>(ByteString.unsignedLexicographicalComparator());
        for (var item : ledger.annotations) {
            var command = item.command();
            if (!root.equals(command.target().mediaRootSha256())
                    || !manifest.equals(command.target().manifestSha256())) {
                throw new IllegalArgumentException("Annotation release differs from retained media");
            }
            switch (command.action()) {
                case APPROVE -> approved.add(approval(command.annotationId(), command.eventId(), command.annotationSha256()));
                case WITHDRAW -> withdrawn.add(approval(command.annotationId(),
                        command.withdrawalOf() == null ? command.predecessor() : command.withdrawalOf(),
                        command.annotationSha256()));
                case SUBMIT, REJECT -> { }
            }
        }
        var original = MetaTrainingDatasets.Document.decode(row).logical();
        var definition = CanonicalJsonMapper.readValueUnchecked(original.definitionJson(), JsonNode.class);
        return Optional.of(new TrainingMediaRelease(identity(manifest, root), List.copyOf(approved),
                List.copyOf(withdrawn), inputs(row.key().tenant(), definition)));
    }

    static List<Input> inputs(String tenant, JsonNode definition) {
        if (!definition.has("external_media_derivation")) return List.of();
        var recipe = definition.required("external_media_derivation");
        var required = new TreeSet<>(ByteString.unsignedLexicographicalComparator());
        for (var item : recipe.path("annotationApprovals")) {
            if (!required.add(approval(UUID.fromString(item.required("annotationId").textValue()),
                    UUID.fromString(item.required("eventId").textValue()), item.required("annotationSha256").textValue()))) {
                throw new IllegalArgumentException("Repeated Dataset annotation approval");
            }
        }
        var result = new ArrayList<Input>();
        result.add(input(tenant, recipe.required("original"), List.copyOf(required)));
        if (recipe.hasNonNull("supersedes")) result.add(input(tenant, recipe.required("supersedes"), List.of()));
        return List.copyOf(result);
    }

    private static Input input(String tenant, JsonNode ref, List<ByteString> approvals) {
        var key = new Key(tenant, ref.required("catalog").textValue(), ref.required("schema").textValue(),
                ref.required("dataset").textValue(), ref.required("version").longValue());
        return new Input(key, identity(ref.required("manifestSha256").textValue(),
                ref.required("mediaRootSha256").textValue()), approvals);
    }

    private static ByteString identity(String manifest, String root) {
        var digest = Sha256Digests.sha256();
        digest.update("pangrova.dataset.media.release.v1\0".getBytes(StandardCharsets.US_ASCII));
        digest.update(bytes(manifest));
        return ByteString.copyFrom(digest.digest(bytes(root)));
    }

    private static ByteString approval(UUID annotation, UUID event, String revision) {
        var digest = Sha256Digests.sha256();
        digest.update("pangrova.dataset.media.approval.v1\0".getBytes(StandardCharsets.US_ASCII));
        digest.update(ByteBuffer.allocate(32)
                .putLong(annotation.getMostSignificantBits()).putLong(annotation.getLeastSignificantBits())
                .putLong(event.getMostSignificantBits()).putLong(event.getLeastSignificantBits()).array());
        return ByteString.copyFrom(digest.digest(bytes(revision)));
    }

    private static byte[] bytes(String value) {
        Sha256Digests.requireSha256(value, "Dataset media lineage");
        return HexFormat.of().parseHex(value);
    }
}
