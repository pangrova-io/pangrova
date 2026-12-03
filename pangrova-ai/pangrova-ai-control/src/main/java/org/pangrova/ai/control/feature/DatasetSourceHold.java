package org.pangrova.ai.control.feature;

import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;

/** Durable physical claim for one protected source; the logical snapshot map remains the catalog contract. */
public record DatasetSourceHold(Source source, String catalogSha256, String readIdentity, String owner) {
    public static final int MAX_SOURCES = 16;
    private static final int MAX_IDENTITY_LENGTH = 2048;

    public DatasetSourceHold {
        Objects.requireNonNull(source);
        String[] parts = source.id().split("\\.", -1);
        if (parts.length != 3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("Dataset member requires an unambiguous qualified source");
        }
        if (!Sha256Digests.isSha256Hex(catalogSha256) || readIdentity == null || readIdentity.isBlank()
                || readIdentity.length() > MAX_IDENTITY_LENGTH || owner == null || owner.isBlank()
                || owner.length() > MAX_IDENTITY_LENGTH) {
            throw new IllegalArgumentException("Dataset member requires exact deployment, read identity and owner");
        }
    }

    /**
     * A child connector owner is derived from its independently unique version owner and logical source.
     * The connector's existing snapshot-owner factory encodes this digest; no second tag syntax is introduced.
     */
    public static String ownerDigest(String versionOwner, String sourceId) {
        var digest = Sha256Digests.sha256();
        for (String field : List.of("dataset-source-owner-v1", versionOwner, sourceId)) {
            byte[] bytes = field.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Produces a canonical lock/order independent of planner or JSON map iteration. */
    public static List<DatasetSourceHold> validate(List<DatasetSourceHold> input, Definition definition,
            Map<String, String> snapshots) {
        if (input.isEmpty() || input.size() > MAX_SOURCES
                || (definition.publicSnapshotVector() && input.size() < 2)
                || (definition.privateSingletonQualification() && input.size() != 1)) {
            throw new IllegalArgumentException("Invalid source count");
        }
        var ordered = input.stream().sorted((a, b) -> Utf8Order.compareUnsigned(a.source.id(), b.source.id())).toList();
        var owners = new HashSet<String>();
        var selectors = new java.util.HashMap<String, String>();
        for (var member : ordered) {
            if (definition.publicSnapshotVector() && !publicSnapshotFormat(member.source)) {
                throw new IllegalArgumentException("Public vector requires a qualified retained source format");
            }
            if (!owners.add(member.owner()) || selectors.put(member.source.id(), member.source.snapshot()) != null) {
                throw new IllegalArgumentException("Dataset member source and owner must be unique");
            }
        }
        if (ordered.size() > 1 && definition.strategy() != TrainingDatasetReadStrategy.SNAPSHOT) {
            throw new IllegalArgumentException("Multi-source materialized Dataset is not qualified");
        }
        var primary = ordered.get(0);
        if (!selectors.equals(snapshots) || !primary.source.equals(definition.source())
                || !primary.owner.equals(definition.pinOwner())
                || !primary.catalogSha256.equals(definition.sourceCatalogSha256())) {
            throw new IllegalArgumentException("Dataset member set differs from its immutable catalog definition");
        }
        return List.copyOf(ordered);
    }

    // The serving Paimon cohort is versioned S3 only; authoritative acceptance and exact
    // publication ownership are checked independently by the lifecycle store and source authority.
    private static boolean publicSnapshotFormat(Source source) {
        return switch (source.format()) {
            case "ICEBERG", "LANCE" -> true;
            case "PAIMON" -> source.location().startsWith("s3://");
            default -> false;
        };
    }

    /** A storage claim is not authorization. Require exact protected SELECT obligations and the actual target ALTER. */
    public static void requireAuthority(List<DatasetSourceHold> holds, Definition definition, Intent intent) {
        if (intent.authorizationScope().definitionSnapshot().isPresent()) {
            throw new IllegalStateException("Dataset source authorization cannot include a write receipt");
        }
        Set<String> sources = holds.stream().map(hold -> hold.source.id()).collect(Collectors.toUnmodifiableSet());
        var id = definition.key().id();
        var seen = new HashSet<String>();
        boolean alter = false;
        for (var permission : intent.authorizationScope().permissions()) {
            String table = permission.table().toString();
            if (permission.privilege() == Privilege.SELECT
                    && permission.readMode() == AuthorizedReadMode.SECURITY_TRANSFORMED
                    && sources.contains(table) && seen.add(table)) continue;
            if (permission.privilege() == Privilege.ALTER && !alter
                    && id.catalogName().equals(permission.table().catalog())
                    && id.schemaName().equals(permission.table().schema())
                    && id.datasetName().equals(permission.table().table())) {
                alter = true;
                continue;
            }
            throw new IllegalStateException("Dataset has an unexpected or duplicate deferred authorization");
        }
        if (!seen.equals(sources) || !alter) {
            throw new IllegalStateException("Dataset member authorization is incomplete");
        }
    }
}
