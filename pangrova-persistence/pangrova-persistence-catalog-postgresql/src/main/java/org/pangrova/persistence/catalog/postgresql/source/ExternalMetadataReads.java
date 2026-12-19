package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReader;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Observation;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Selection;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.IOException;
import java.security.DigestInputStream;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Host-owned bounded metadata reads and independent exact-version readback. No external writes or listing. */
final class ExternalMetadataReads implements MetadataReader {
    private static final int PAGE_BYTES = 64 * 1024;
    private final Selection selection;
    private final ObjectLocation location;
    private final ObjectStoreAccessor accessor;
    private final Runnable requireCurrent;
    private final List<MetadataReceipt> replay;
    private final List<MetadataReceipt> receipts = new ArrayList<>(2);
    private long remaining;

    ExternalMetadataReads(Selection selection, ObjectLocation location, ObjectStoreAccessor accessor,
            Runnable requireCurrent) {
        this(selection, location, accessor, requireCurrent, Optional.empty());
    }

    ExternalMetadataReads(Selection selection, ObjectLocation location, ObjectStoreAccessor accessor,
            Runnable requireCurrent, Optional<Observation> original) {
        this.selection = Objects.requireNonNull(selection);
        this.location = Objects.requireNonNull(location);
        this.accessor = Objects.requireNonNull(accessor);
        this.requireCurrent = Objects.requireNonNull(requireCurrent);
        if (!accessor.supportsExactVersionReads() || accessor.storageType() != location.profile().type()
                || !Sha256Digests.equalSha256(selection.scopeSha256(), location.revisionScopeSha256())) {
            throw new IllegalStateException("External metadata needs its original exact provider route");
        }
        replay = original.map(selection::requireObservation).map(Observation::receipts).orElseGet(List::of);
        remaining = selection.maxBytes();
    }

    @Override
    public MetadataObject read(String uri, long limit) throws IOException {
        requireCurrent.run();
        if (limit <= 0 || receipts.size() >= 2 || receipts.stream().anyMatch(receipt -> uri.equals(receipt.uri()))
                || (receipts.isEmpty() && !selection.metadataUri().equals(uri))) {
            throw new IOException("External metadata decoder requested an unsupported observation");
        }
        var relative = relativePath(uri);
        var expected = replayReceipt(uri);
        var revision = expected.map(MetadataReceipt::revision)
                .orElseGet(() -> accessor.headExactVersion(location, relative));
        if (!relative.equals(location.requireRevisionPath(accessor.storageType(), revision))
                || revision.sizeBytes() <= 0 || revision.sizeBytes() > Math.min(remaining, limit)) {
            throw new IOException("External metadata object exceeds its original bounded inventory");
        }
        if (expected.isPresent()) accessor.statRevision(location, revision);
        byte[] bytes = new byte[Math.toIntExact(revision.sizeBytes())];
        readExactBody(location, accessor, revision, bytes, requireCurrent);
        remaining -= revision.sizeBytes();
        var receipt = new MetadataReceipt(uri, revision, Sha256Digests.sha256Hex(bytes));
        if (expected.isPresent() && !Sha256Digests.equalSha256(expected.orElseThrow().sha256(), receipt.sha256())) {
            throw new IOException("External replay metadata differs from its original exact revision");
        }
        receipts.add(receipt);
        return new MetadataObject(receipt, bytes);
    }

    private Optional<MetadataReceipt> replayReceipt(String uri) throws IOException {
        if (replay.isEmpty()) return Optional.empty();
        int index = receipts.size();
        if (index >= replay.size() || !uri.equals(replay.get(index).uri())) {
            throw new IOException("External replay requested a different immutable metadata object");
        }
        return Optional.of(replay.get(index));
    }

    /** Only the actual original receipts collected by this owner may enter a registration. */
    Observation requireObserved(Observation observation) {
        selection.requireObservation(observation);
        if (observation.receipts().size() != receipts.size()
                || (!replay.isEmpty() && replay.size() != receipts.size())) {
            throw new IllegalArgumentException("External metadata observation differs from actual reads");
        }
        for (int index = 0; index < receipts.size(); index++) {
            var actual = receipts.get(index);
            var selected = observation.receipts().get(index);
            if (!actual.uri().equals(selected.uri()) || !actual.revision().equals(selected.revision())
                    || !Sha256Digests.equalSha256(actual.sha256(), selected.sha256())) {
                throw new IllegalArgumentException("External metadata observation differs from actual read identity");
            }
        }
        return observation;
    }

    /**
     * Read each independent exact version a second time from the original provider. The aggregate
     * observation limit was reserved as half of the original total grant, so both bodies are charged.
     */
    void verifyReadback() throws IOException {
        for (var receipt : receipts) {
            requireCurrent.run();
            verifyExactBody(location, accessor, receipt, requireCurrent);
        }
        requireCurrent.run();
    }

    static void verifyExactBody(ObjectLocation location, ObjectStoreAccessor accessor, MetadataReceipt receipt,
            Runnable requireCurrent) throws IOException {
        requireCurrent.run();
        var revision = receipt.revision();
        accessor.statRevision(location, revision);
        var digest = Sha256Digests.sha256();
        try (var source = accessor.openRevisionRange(location, revision, 0, revision.sizeBytes());
                var input = new DigestInputStream(source, digest)) {
            byte[] page = new byte[PAGE_BYTES];
            long left = revision.sizeBytes();
            while (left > 0) {
                requireCurrent.run();
                int count = input.read(page, 0, (int) Math.min(left, page.length));
                if (count <= 0) throw new IOException("External metadata readback ended before its exact length");
                left -= count;
            }
            requireCurrent.run();
            if (input.read() != -1) throw new IOException("External metadata readback exceeded its exact length");
        }
        requireCurrent.run();
        if (!Sha256Digests.equalSha256(receipt.sha256(), HexFormat.of().formatHex(digest.digest()))) {
            throw new IOException("External metadata readback differs from its original receipt");
        }
    }

    static void readExactBody(ObjectLocation location, ObjectStoreAccessor accessor,
            org.pangrova.common.file.ExactObjectRevision revision, byte[] bytes, Runnable requireCurrent)
            throws IOException {
        try (var input = accessor.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
            int offset = 0;
            while (offset < bytes.length) {
                requireCurrent.run();
                int count = input.read(bytes, offset, Math.min(bytes.length - offset, PAGE_BYTES));
                if (count <= 0) throw new IOException("External metadata object ended before its exact length");
                offset += count;
            }
            requireCurrent.run();
            if (input.read() != -1) throw new IOException("External metadata object exceeded its exact length");
        }
    }

    private String relativePath(String uri) {
        var scheme = accessor.storageType().name().toLowerCase(java.util.Locale.ROOT);
        StorageObjectScope.object(scheme, selection.externalRoot(), uri);
        var root = StorageObjectScope.directory(scheme, selection.externalRoot(), selection.externalRoot());
        return uri.substring(root.length());
    }
}
