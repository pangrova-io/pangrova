package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.LongConsumer;

/** Physical actor for the one selected original catalog configuration reservation.
 * No authority is created by these objects. Actual Meta START/ACK/VERIFY transitions
 * remain with the original selected typed domain, and UNKNOWN never resubmits.
 */
final class CatalogConfigTransferObjects {
    private static final int MAX_CONFIG_BYTES = 4 * 1024 * 1024;
    private static final String CONTENT_TYPE = "application/json";

    private CatalogConfigTransferObjects() {}

    static final class Prepared {
        private final CatalogDescriptor descriptor;
        private final byte[] bytes;
        private final String relativePath;
        private final ReservedObjectTransfer.Intent intent;

        private Prepared(CatalogDescriptor descriptor, byte[] bytes, String relativePath,
                ReservedObjectTransfer.Intent intent) {
            this.descriptor = descriptor;
            this.bytes = bytes.clone();
            this.relativePath = relativePath;
            this.intent = intent;
        }

        CatalogDescriptor descriptor() { return descriptor; }
        ReservedObjectTransfer.Intent intent() { return intent; }
    }

    static Prepared prepare(CatalogDescriptor descriptor, ObjectStoreAccessor accessor, ObjectLocation location,
            CoordinatorMetaCatalogConfigQualification.CatalogConfigProviderPolicy policy) throws IOException {
        if (!policy.equals(CoordinatorMetaCatalogConfigQualification.CatalogConfigProviderPolicy
                .fromConfiguredLocation(location))) {
            throw new IllegalArgumentException("Catalog reservation differs from actual signed provider route");
        }
        byte[] bytes = CatalogDescriptorMaterializer.encode(descriptor);
        String sha = Sha256Digests.sha256Hex(bytes);
        String relativePath = Sha256Digests.sha256Hex(descriptor.name().getBytes(StandardCharsets.UTF_8))
                + "/" + Sha256Digests.sha256Hex(descriptor.incarnationId().getBytes(StandardCharsets.UTF_8))
                + "/" + descriptor.revision() + "/" + sha + ".json";
        var intent = ReservedObjectTransfer.preflight(accessor, location, relativePath, bytes.length, sha);
        return new Prepared(descriptor, bytes, relativePath, intent);
    }

    /** Only a genuinely new durable START may return from the original reservation's start method. */
    static ExactObjectRevision submit(Prepared prepared, ObjectStoreAccessor accessor, ObjectLocation location,
            ReservedObjectTransfer.OriginalReservation reservation, MetaCallDeadline deadline) throws IOException {
        if (!prepared.intent.equals(reservation.intent())
                || !prepared.intent.equals(ReservedObjectTransfer.preflight(accessor, location,
                        prepared.relativePath, prepared.intent.target().sizeBytes(), prepared.intent.sha256()))) {
            throw new IllegalArgumentException("Catalog reservation differs from actual canonical descriptor or route");
        }
        reservation.requireCurrent();
        deadline.requireLive();
        if (!prepared.intent.equals(reservation.intent())) {
            throw new IOException("Original catalog reservation changed before submission");
        }
        reservation.start();
        deadline.requireLive();
        var original = ReservedObjectTransfer.putOriginal(accessor, location, prepared.relativePath,
                prepared.intent.target(), new ByteArrayInputStream(prepared.bytes), CONTENT_TYPE,
                Duration.ofNanos(deadline.remainingNanos()));
        // The actual immutable version must become durable before any
        // foreground/live checkpoint. Losing foreground authorization is
        // not permission to discard the known original ACK.
        reservation.acknowledge(original);
        if (!original.equals(reservation.acknowledged())) {
            throw new IOException("Host did not retain the original catalog configuration ACK");
        }
        return original;
    }

    /** Independent readback only; no provider write even if verification fails or ACK is unknown. */
    static ReservedObjectTransfer.Verified verify(Prepared prepared, ObjectStoreAccessor accessor,
            ObjectLocation location, ReservedObjectTransfer.OriginalReservation reservation,
            MetaCallDeadline deadline, ScheduledExecutorService cancellation, LongConsumer reserveRead)
            throws IOException {
        if (!prepared.intent.equals(reservation.intent())) {
            throw new IllegalArgumentException("Catalog reservation differs from actual canonical descriptor");
        }
        Runnable checkpoint = () -> {
            reservation.requireCurrent();
            deadline.requireLive();
        };
        checkpoint.run();
        var original = reservation.acknowledged();
        if (!prepared.intent.equals(reservation.intent()) || original == null
                || !prepared.intent.target().equals(new ExactObjectRevision.Target(original.provider(),
                        original.scopeSha256(), original.objectKey(), original.sizeBytes()))) {
            throw new IOException("No exact durable original catalog config ACK");
        }
        byte[] observed = ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, original,
                prepared.intent.sha256(), MAX_CONFIG_BYTES, reserveRead,
                () -> Duration.ofNanos(deadline.remainingNanos()), cancellation, checkpoint);
        if (!Arrays.equals(prepared.bytes, observed)) {
            throw new IOException("Original catalog config readback differs from the complete canonical descriptor");
        }
        checkpoint.run();
        if (!prepared.intent.equals(reservation.intent()) || !original.equals(reservation.acknowledged())) {
            throw new IOException("Original catalog reservation or ACK changed during verification");
        }
        var expected = new ReservedObjectTransfer.Verified(original, Sha256Digests.sha256Hex(observed));
        if (!expected.equals(reservation.confirm(original, expected.sha256()))) {
            throw new IOException("Host did not retain the exact original verified catalog revision");
        }
        return expected;
    }
}
