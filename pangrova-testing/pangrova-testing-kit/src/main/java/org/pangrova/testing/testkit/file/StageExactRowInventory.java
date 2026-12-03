package org.pangrova.testing.testkit.file;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.file.api.importing.StageImportRows;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.filesystem.api.blob.ManagedFileCapabilityKeyring;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Bounded private Stage row multiset verification against the original frozen exact intent.
 * Only an independent, qualified immutable format reader can establish that every physical row
 * was observed. This verifier itself grants no publication, table membership, read or GC authority.
 */
@Internal
public final class StageExactRowInventory {
    private static final byte[] DOMAIN = "PANGROVA_STAGE_EXACT_ROW_V1".getBytes(StandardCharsets.UTF_8);
    private final Map<String, Integer> remaining = new HashMap<>();
    private final int expectedRows;
    private int observedRows;
    private boolean closed;

    private StageExactRowInventory(StageImportRows.Plan original) {
        expectedRows = original.expectedRows();
        for (var row : original.rows()) {
            String identity = rowIdentity(row.uri(), row.mimeType(), row.sizeBytes(), row.checksum(), row.createdAt());
            remaining.merge(identity, 1, Math::addExact);
        }
    }

    /** Replays the original retained key generation and checks both durable intent digests before observing rows. */
    public static StageExactRowInventory open(StageImportManifest manifest,
            List<StageImportManifest.JoinedExactCopy> joined, StageImportRows.FrozenExactRows frozen,
            ManagedFileCapabilityKeyring keys, StageImportRows.Target target,
            String frozenRowManifestSha256, String frozenSqlSha256) {
        var original = StageImportRows.replayExactPlan(manifest, joined, frozen, keys, target);
        if (!Sha256Digests.equalSha256(original.rowManifestSha256(), frozenRowManifestSha256)
                || !Sha256Digests.equalSha256(original.sqlSha256(), frozenSqlSha256)) {
            throw new IllegalArgumentException("Stage exact inventory differs from the frozen intent");
        }
        return new StageExactRowInventory(original);
    }

    /** Consumes exactly one independently inspected physical FILE row; physical order is not assumed. */
    public void observe(String uri, String mimeType, long sizeBytes, String checksum, Instant createdAt) {
        requireOpen();
        try {
            String identity = rowIdentity(uri, mimeType, sizeBytes, checksum, createdAt);
            Integer count = remaining.get(identity);
            if (count == null) throw mismatch();
            if (count == 1) remaining.remove(identity);
            else remaining.put(identity, count - 1);
            observedRows++;
        } catch (RuntimeException | Error failure) {
            // No partial success may be resumed after an ordinary inconsistent or invalid row.
            closed = true;
            throw failure;
        }
    }

    /** Completes only when the independently established physical row count and all multiplicities agree. */
    public void verifyComplete(long physicalRows) {
        requireOpen();
        closed = true;
        if (physicalRows != expectedRows || observedRows != expectedRows || !remaining.isEmpty()) throw mismatch();
    }

    private void requireOpen() {
        if (closed) throw new IllegalStateException("Stage exact inventory is closed");
    }

    private static String rowIdentity(String uri, String mimeType, long sizeBytes, String checksum, Instant createdAt) {
        // The canonical reference retains selected logical identity, not provider paths or versions.
        ExactManagedFileReference.parse(uri, mimeType, sizeBytes, checksum);
        Objects.requireNonNull(createdAt);
        if (createdAt.getNano() % 1_000 != 0) throw mismatch();
        var digest = Sha256Digests.sha256();
        digest.update(DOMAIN);
        Sha256Digests.updateUtf8Frame(digest, uri);
        Sha256Digests.updateUtf8Frame(digest, mimeType);
        digest.update(ByteBuffer.allocate(Long.BYTES).putLong(sizeBytes).array());
        Sha256Digests.updateUtf8Frame(digest, checksum);
        digest.update(ByteBuffer.allocate(Long.BYTES + Integer.BYTES).putLong(createdAt.getEpochSecond())
                .putInt(createdAt.getNano()).array());
        return HexFormat.of().formatHex(digest.digest());
    }

    private static IllegalArgumentException mismatch() {
        return new IllegalArgumentException("Observed Stage exact FILE rows differ from the original frozen intent");
    }
}
