package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.PaimonAppendAuthority;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.HexFormat;
import java.util.Objects;

/** Private writer for the actual SDK-generated names. All durable actions are bound to one original execution. */
final class PaimonReservedObjectWriter {
    private static final int RANGE_BYTES = 8 * 1024 * 1024;
    private static final int BUFFER_BYTES = 64 * 1024;

    private final PaimonStagedObject.Plan plan;
    private final PaimonAppendAuthority.Reservations ledger;
    private final ObjectStoreAccessor storage;
    private final ObjectLocation location;
    private final String tableRoot;

    PaimonReservedObjectWriter(PaimonStagedObject.Plan plan, PaimonAppendAuthority.Reservations ledger,
            ObjectStoreAccessor storage,
            ObjectLocation location) {
        this.plan = Objects.requireNonNull(plan);
        this.ledger = Objects.requireNonNull(ledger);
        this.storage = Objects.requireNonNull(storage);
        this.location = Objects.requireNonNull(location);
        tableRoot = plan.root().scope().tableRoot();
        var root = URI.create(tableRoot);
        PaimonObjectRoute.require(location, storage.storageType(), root);
        if (!storage.supportsExactVersionReads()
                || !Sha256Digests.equalSha256(plan.root().scope().namespaceId(), location.revisionScopeSha256())) {
            throw new IllegalArgumentException("Paimon writer must use its original table-rooted versioned provider");
        }
    }

    PaimonStagedObject reserve(String uri, long bytes, String sha256) {
        // Validate before making a ledger mutation, then validate the returned durable slot as well.
        requireWritableTarget(new PaimonStagedObject(new java.util.UUID(0, 0), plan, uri, bytes, sha256));
        var reserved = ledger.reserve(plan, uri, bytes, sha256);
        if (!reserved.uri().equals(uri) || reserved.bytes() != bytes
                || !Sha256Digests.equalSha256(reserved.sha256(), sha256)) {
            throw new IllegalStateException("Ledger did not reserve the intended SDK object");
        }
        requireWritableTarget(reserved);
        return reserved;
    }

    /** A single durable START precedes the physical PUT. The caller owns the input. Never retransmit on uncertainty. */
    void submit(PaimonStagedObject slot, InputStream bytes) throws IOException {
        Objects.requireNonNull(bytes);
        String relative = requireWritableTarget(slot);
        ledger.start(slot);
        var version = storage.putReservedRevision(location, relative, bytes, slot.bytes(), "application/octet-stream");
        slot.requireRevision(version);
        ledger.acknowledge(slot, version);
    }

    /** Repeatable after a process restart, and independent from the mutable current object. */
    CatalogObjectMembership.Receipt verify(PaimonStagedObject slot) throws IOException {
        String relative = relative(slot);
        var version = ledger.observed(slot);
        slot.requireRevision(version);
        var stat = storage.statReservedRevision(location, version);
        if (!relative.equals(stat.path()) || stat.size() != slot.bytes()
                || !version.versionId().equals(stat.immutableVersionId())) {
            throw new IOException("Provider did not verify its exact Paimon submission");
        }
        String digest = contentDigest(slot, version);
        var expected = slot.verified(version, digest);
        var confirmed = ledger.confirm(slot, version, digest);
        if (!expected.equals(confirmed)) throw new IllegalStateException("Paimon ledger changed verified receipt");
        return confirmed;
    }

    private String contentDigest(PaimonStagedObject slot, ExactObjectRevision version) throws IOException {
        var digest = Sha256Digests.sha256();
        byte[] buffer = new byte[BUFFER_BYTES];
        for (long offset = 0; offset < slot.bytes();) {
            long range = Math.min(RANGE_BYTES, slot.bytes() - offset);
            try (var stream = storage.openRevisionRange(location, version, offset, range)) {
                readRange(stream, range, buffer, digest);
            }
            offset += range;
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void readRange(InputStream stream, long remaining, byte[] buffer, java.security.MessageDigest digest)
            throws IOException {
        while (remaining > 0) {
            int bytes = stream.read(buffer, 0, (int) Math.min(buffer.length, remaining));
            if (bytes <= 0) throw new IOException("Incomplete historical Paimon staged range");
            digest.update(buffer, 0, bytes);
            remaining -= bytes;
        }
        if (stream.read() != -1) throw new IOException("Historical Paimon staged range exceeded its exact length");
    }

    private String requireWritableTarget(PaimonStagedObject slot) {
        String relative = relative(slot);
        var target = storage.requireReservedPutTarget(location, relative, slot.bytes());
        if (!location.exactTarget(relative, slot.bytes()).equals(target)) {
            throw new IllegalArgumentException("Paimon reserved target differs from the validated provider route");
        }
        return relative;
    }

    private String relative(PaimonStagedObject slot) {
        if (!plan.equals(slot.plan())) throw new SecurityException("Paimon slot belongs to another original plan");
        String relative = slot.uri().substring(tableRoot.length() + 1);
        if (!slot.objectKey().equals(location.key(relative))) {
            throw new SecurityException("Paimon slot has another key");
        }
        return relative;
    }
}
