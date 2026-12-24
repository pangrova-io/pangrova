package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaPageCodec;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.function.LongConsumer;

/** Original immutable external-media page transfer; the selected current
 * Dataset owner and authenticated directory remain the authority. */
@Internal
public final class DatasetExternalMediaPageObjects {
    private static final String CONTENT_TYPE = "application/octet-stream";
    private static final int MAX_MEMBER_ID_BYTES = 128;

    private DatasetExternalMediaPageObjects() {}

    /** New semantic leaf is distinct from the whole exact object identity and digest. */
    public record PageIdentity(DatasetExternalMediaPageCodec.Header header, int ordinal,
            String firstMemberId, String lastMemberId, int memberCount, String semanticLeaf) {
        public PageIdentity {
            Objects.requireNonNull(header);
            if (ordinal < 0 || ordinal >= header.pageCount()
                    || memberCount != Math.min(DatasetExternalMediaManifest.MAX_PAGE_MEMBERS,
                        header.memberCount() - ordinal * DatasetExternalMediaManifest.MAX_PAGE_MEMBERS)
                    || !memberId(firstMemberId) || !memberId(lastMemberId)
                    || (memberCount == 1 ? !firstMemberId.equals(lastMemberId)
                        : Utf8Order.compareUnsigned(firstMemberId, lastMemberId) >= 0)
                    || !Sha256Digests.isSha256Hex(semanticLeaf)) {
                throw new IllegalArgumentException("Invalid immutable external-media page directory identity");
            }
        }

        private static boolean memberId(String id) {
            return id != null && !id.isBlank() && id.indexOf('\0') < 0
                    && StandardCharsets.UTF_8.newEncoder().canEncode(id)
                    && id.getBytes(StandardCharsets.UTF_8).length <= MAX_MEMBER_ID_BYTES;
        }

        public static PageIdentity of(DatasetExternalMediaPageCodec.Page page) {
            return new PageIdentity(page.header(), page.ordinal(), page.members().get(0).memberId(),
                    page.members().get(page.members().size() - 1).memberId(), page.members().size(),
                    DatasetExternalMediaPageCodec.leaf(page));
        }
    }

    /** Exact qualified provider version; no URI/latest lookup or authorization ticket. */
    public record PageReference(PageIdentity identity, ExactObjectRevision revision, String contentSha256) {
        public PageReference {
            Objects.requireNonNull(identity);
            Objects.requireNonNull(revision);
            if (revision.sizeBytes() <= 0 || revision.sizeBytes() > DatasetExternalMediaPageCodec.MAX_OBJECT_BYTES
                    || !Sha256Digests.isSha256Hex(contentSha256)) {
                throw new IllegalArgumentException("Invalid immutable external-media page object receipt");
            }
        }
    }

    /** Freeze exact bytes and directory identity before the original owner reserves a unique slot. */
    public static Prepared prepare(DatasetExternalMediaPageCodec.Page page) {
        return new Prepared(PageIdentity.of(page), DatasetExternalMediaPageCodec.encode(page));
    }

    public static final class Prepared {
        private final PageIdentity identity;
        private final DatasetImmutablePageTransfer transfer;

        private Prepared(PageIdentity identity, byte[] bytes) {
            this.identity = identity;
            transfer = new DatasetImmutablePageTransfer(bytes, CONTENT_TYPE);
        }

        public PageIdentity identity() { return identity; }
        public long sizeBytes() { return transfer.sizeBytes(); }
        public String contentSha256() { return transfer.contentSha256(); }

        /** Original authorized target validation before allocation; not a write. */
        public ReservedObjectTransfer.Intent preflight(ObjectStoreAccessor accessor, ObjectLocation location,
                String path) {
            return transfer.preflight(accessor, location, path);
        }

        /** One original durable START/ACK path; unknown never enters again. */
        public PageReference submit(ObjectStoreAccessor accessor, ObjectLocation location, String path,
                ReservedObjectTransfer.OriginalReservation reservation, LongConsumer readback) throws IOException {
            return new PageReference(identity, transfer.submit(accessor, location, path, reservation, readback),
                    contentSha256());
        }

        /** Original known ACK read-only recovery; never submits a provider PUT. */
        public PageReference recoverAcknowledged(ObjectStoreAccessor accessor, ObjectLocation location, String path,
                ReservedObjectTransfer.OriginalReservation reservation, LongConsumer readback) throws IOException {
            return new PageReference(identity, transfer.recoverAcknowledged(accessor, location, path, reservation,
                    readback), contentSha256());
        }
    }

    /** Read one exact current-authorized directory entry; verify complete bytes and roster identity.
     * Caller still supplies the actual original semantic tree proof and current owner/custody.
     */
    public static DatasetExternalMediaPageCodec.VerifiedPage read(ObjectStoreAccessor accessor, ObjectLocation location,
            PageReference reference, LongConsumer reserveRead, Runnable requireCurrent) throws IOException {
        Objects.requireNonNull(reference);
        var revision = reference.revision();
        byte[] bytes = DatasetImmutablePageTransfer.read(accessor, location, revision, reference.contentSha256(),
                DatasetExternalMediaPageCodec.MAX_OBJECT_BYTES, reserveRead, requireCurrent);
        var verified = DatasetExternalMediaPageCodec.decode(bytes, revision.sizeBytes(), reference.contentSha256());
        if (!PageIdentity.of(verified.page()).equals(reference.identity())) {
            throw new IOException("Immutable external-media page differs from its exact directory entry");
        }
        requireCurrent.run();
        return verified;
    }
}
