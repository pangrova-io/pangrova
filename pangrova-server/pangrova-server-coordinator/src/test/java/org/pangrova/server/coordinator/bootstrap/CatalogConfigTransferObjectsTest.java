package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metastore.client.MetaCallDeadline;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Local original callback ordering; actual provider SDK TLS is tested separately. */
class CatalogConfigTransferObjectsTest {
    @Test
    void exactKnownAckSurvivesForegroundLossAndNoVerificationOrPutReplay() throws Exception {
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://bucket/lake"), "original", Set.of());
        var location = ObjectLocation.forRoot("configs", StorageType.S3, "s3://bucket/private/catalog-config",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        var policy = CoordinatorMetaCatalogConfigQualification.CatalogConfigProviderPolicy
                .fromConfiguredLocation(location);
        var calls = new ArrayList<String>();
        var live = new AtomicBoolean(true);
        var upload = new AtomicReference<byte[]>();
        var actual = new AtomicReference<ExactObjectRevision>();
        var accessor = (ObjectStoreAccessor) Proxy.newProxyInstance(ObjectStoreAccessor.class.getClassLoader(),
                new Class<?>[]{ObjectStoreAccessor.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "storageType" -> StorageType.S3;
                    case "supportsReservedPut", "supportsExactVersionReads" -> true;
                    case "requireReservedPutTarget" -> location.exactTarget((String) args[1], (Long) args[2]);
                    case "putReservedRevision" -> {
                        assertThat(args).hasSize(6);
                        assertThat((Duration) args[5]).isPositive();
                        calls.add("PUT");
                        upload.set(((java.io.InputStream) args[2]).readAllBytes());
                        var version = location.exactTarget((String) args[1], (Long) args[3]).acknowledged("original");
                        actual.set(version);
                        live.set(false); // original foreground loses authority during the joined PUT
                        yield version;
                    }
                    case "statReservedRevision" -> {
                        calls.add("HEAD");
                        yield new FileStat(location.requireRevisionPath(StorageType.S3, actual.get()),
                                upload.get().length, Instant.now(), null,
                                null, "original", null, "original");
                    }
                    case "openRevisionRange" -> {
                        calls.add("RANGE");
                        yield new ExactObjectReadStream(new ByteArrayInputStream(upload.get()), () -> {},
                                upload.get().length);
                    }
                    default -> throw new AssertionError("Unexpected original provider operation");
                });
        var prepared = CatalogConfigTransferObjects.prepare(descriptor, accessor, location, policy);
        var reservation = new Reservation(prepared.intent(), calls, live);
        var deadline = MetaCallDeadline.start(Instant.now().plusSeconds(5), Duration.ofSeconds(5));
        var foreign = ObjectLocation.forRoot("foreign", StorageType.S3, "s3://bucket/other",
                "https://fixture.invalid", "region", Map.of(), Map.of());
        assertThatThrownBy(() -> CatalogConfigTransferObjects.submit(prepared, accessor, foreign, reservation,
                deadline)).isInstanceOf(IllegalArgumentException.class);
        var changed = new Reservation(prepared.intent(), calls, live);
        changed.replacement = new ReservedObjectTransfer.Intent(prepared.intent().target(), "22".repeat(32));
        assertThatThrownBy(() -> CatalogConfigTransferObjects.submit(prepared, accessor, location, changed,
                deadline)).isInstanceOf(IOException.class);
        assertThat(calls).isEmpty();
        var original = CatalogConfigTransferObjects.submit(prepared, accessor, location, reservation, deadline);
        assertThat(original).isEqualTo(actual.get());
        assertThat(reservation.original).isEqualTo(original);
        assertThat(calls).containsExactly("START", "PUT", "ACK");
        var cancellation = new ScheduledThreadPoolExecutor(1);
        try {
            assertThatThrownBy(() -> CatalogConfigTransferObjects.verify(prepared, accessor, location, reservation,
                    deadline, cancellation, ignored -> {})).isInstanceOf(IllegalStateException.class);
            assertThat(calls).containsExactly("START", "PUT", "ACK");
            live.set(true); // separately current authorized recovery/observer, not new START
            assertThatThrownBy(() -> CatalogConfigTransferObjects.submit(prepared, accessor, location,
                    reservation, deadline)).isInstanceOf(IOException.class);
            CatalogConfigTransferObjects.verify(prepared, accessor, location, reservation, deadline,
                    cancellation, ignored -> {});
            assertThat(calls).containsExactly("START", "PUT", "ACK", "HEAD", "RANGE", "VERIFY");
            reservation.wrongConfirmation = true;
            assertThatThrownBy(() -> CatalogConfigTransferObjects.verify(prepared, accessor, location, reservation,
                    deadline, cancellation, ignored -> {})).isInstanceOf(IOException.class);
            assertThat(calls).containsExactly("START", "PUT", "ACK", "HEAD", "RANGE", "VERIFY",
                    "HEAD", "RANGE", "VERIFY");
        } finally {
            cancellation.shutdownNow();
        }
    }

    private static final class Reservation implements ReservedObjectTransfer.OriginalReservation {
        private ReservedObjectTransfer.Intent intent;
        private ReservedObjectTransfer.Intent replacement;
        private boolean wrongConfirmation;
        private final List<String> calls;
        private final AtomicBoolean live;
        private boolean entered;
        private ExactObjectRevision original;

        private Reservation(ReservedObjectTransfer.Intent intent, List<String> calls, AtomicBoolean live) {
            this.intent = intent;
            this.calls = calls;
            this.live = live;
        }

        @Override public ReservedObjectTransfer.Intent intent() { return intent; }
        @Override public void requireCurrent() {
            if (!live.get()) throw new IllegalStateException("original foreground lost");
            if (replacement != null) {
                intent = replacement;
                replacement = null;
            }
        }
        @Override public void start() throws IOException {
            requireCurrent();
            if (entered) throw new IOException("No new START on replay");
            entered = true;
            calls.add("START");
        }
        @Override public void acknowledge(ExactObjectRevision revision) {
            original = revision;
            calls.add("ACK");
        }
        @Override public ExactObjectRevision acknowledged() { return original; }
        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String sha) {
            requireCurrent();
            calls.add("VERIFY");
            return new ReservedObjectTransfer.Verified(revision, wrongConfirmation ? "33".repeat(32) : sha);
        }
    }
}
