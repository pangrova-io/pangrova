package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.ai.control.feature.DatasetExternalMediaPageCodec;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.coordinator.feature.DatasetPhysicalPageObjects;
import org.pangrova.coordinator.feature.DatasetExternalMediaPageObjects;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.protocol.v2.DataSplit;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Official SDK through genuine local TLS; test reservation is not a production Meta owner. */
@Isolated
class DatasetPhysicalPageObjectsSdkTest {
    @TempDir Path directory;
    private static final String PAGE_PATH = "dataset/pages/fixture-page";
    private static final String UNKNOWN_PATH = "dataset/pages/fixture-unknown";
    private static final String SCOPE = "immutable-page-test";

    @Test
    void s3UsesExactlyAcknowledgedImmutablePageAndNeverResubmitsUnknown() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire -> {
            try (var provider = wire.provider()) {
                var location = location(StorageType.S3, wire.wire().endpoint(), SCOPE);
                exercise(provider, location, wire.wire()::omitPutVersion,
                        () -> wire.wire().requests().stream()
                                .map(r -> new Request(r.method(), r.path(), r.query())).toList(),
                        ref -> wire.wire().withdraw(ref.revision().objectKey(), ref.revision().versionId()));
            }
        });
    }

    @Test
    void ossUsesExactlyAcknowledgedImmutablePageAndNeverResubmitsUnknown() throws Exception {
        OssSdkWireFixture.exercise(directory, "immutable-page-oss", wire -> {
            try (var provider = wire.provider()) {
                var location = location(StorageType.OSS, wire.wire().endpoint(), SCOPE);
                exercise(provider, location, wire.wire()::omitPutVersion,
                        () -> wire.wire().requests().stream()
                                .map(r -> new Request(r.method(), r.path(), r.query())).toList(),
                        ref -> wire.wire().withdraw("/fixture-bucket/" + ref.revision().objectKey(),
                                ref.revision().versionId()));
            }
        });
    }

    @Test
    void s3ExternalMediaDirectoryUsesSingleOriginalTransferAndExactSemanticProof() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire -> {
            try (var provider = wire.provider()) {
                var location = location(StorageType.S3, wire.wire().endpoint(), SCOPE);
                exerciseMedia(provider, location, wire.wire()::omitPutVersion,
                        () -> wire.wire().requests().stream().map(r -> new Request(r.method(), r.path(), r.query())).toList(),
                        revision -> wire.wire().withdraw(revision.objectKey(), revision.versionId()));
            }
        });
    }

    @Test
    void ossExternalMediaDirectoryUsesSingleOriginalTransferAndExactSemanticProof() throws Exception {
        OssSdkWireFixture.exercise(directory, "immutable-media-page-oss", wire -> {
            try (var provider = wire.provider()) {
                var location = location(StorageType.OSS, wire.wire().endpoint(), SCOPE);
                exerciseMedia(provider, location, wire.wire()::omitPutVersion,
                        () -> wire.wire().requests().stream().map(r -> new Request(r.method(), r.path(), r.query())).toList(),
                        revision -> wire.wire().withdraw("/fixture-bucket/" + revision.objectKey(), revision.versionId()));
            }
        });
    }

    @FunctionalInterface
    private interface MediaWithdrawal {
        AutoCloseable withdraw(ExactObjectRevision revision) throws Exception;
    }

    private static void exerciseMedia(ObjectStoreAccessorProvider provider, ObjectLocation location,
            Consumer<Boolean> omitPutVersion, Supplier<List<Request>> requests, MediaWithdrawal withdrawal) throws Exception {
        var accessor = provider.accessor(location.profile());
        var header = new DatasetExternalMediaPageCodec.Header(new TrainingDatasetId("tenant", "lake", "ml", "media"),
                1, "a".repeat(64), Instant.ofEpochSecond(2_000_000_000), 17);
        var pages = new ArrayList<DatasetExternalMediaPageCodec.Page>();
        var refs = new ArrayList<DatasetExternalMediaPageObjects.PageReference>();
        var owners = new ArrayList<FixtureReservation>();
        var budget = new AtomicLong();
        long total = 0;
        for (int ordinal = 0; ordinal < header.pageCount(); ordinal++) {
            var members = new ArrayList<DatasetExternalMediaManifest.Member>();
            for (int i = ordinal * 8; i < Math.min(ordinal * 8 + 8, header.memberCount()); i++) {
                String id = "sample-%03d".formatted(i);
                String path = "source/" + id;
                members.add(new DatasetExternalMediaManifest.Member(id, new UUID(0, 11),
                        Instant.ofEpochSecond(1_800_000_000), new UUID(0, 12), 3, path,
                        new ExactObjectRevision(StorageType.S3, "b".repeat(64), path, "source-version", 1024),
                        "c".repeat(64), 64, 128, header.retainThrough()));
            }
            var page = new DatasetExternalMediaPageCodec.Page(header, ordinal, members);
            String path = "dataset/media/page-" + ordinal;
            var prepared = DatasetExternalMediaPageObjects.prepare(page);
            var owner = new FixtureReservation(prepared.preflight(accessor, location, path));
            var ref = prepared.submit(accessor, location, path, owner, budget::addAndGet);
            assertThat(owner.phase).isEqualTo(Phase.VERIFIED);
            assertThat(ref.revision()).isEqualTo(owner.original);
            assertThat(ref.contentSha256()).isEqualTo(prepared.contentSha256());
            assertThat(ref.identity()).isEqualTo(prepared.identity());
            assertThat(puts(requests, path)).isOne();
            pages.add(page);
            refs.add(ref);
            owners.add(owner);
            total += prepared.sizeBytes();
        }
        assertThat(pages).hasSize(3);
        assertThat(budget.get()).isEqualTo(total);
        String selectedPath = "dataset/media/page-2";
        var page = pages.get(2);
        var ref = refs.get(2);
        var owner = owners.get(2);
        var prepared = DatasetExternalMediaPageObjects.prepare(page);
        var replacement = accessor.put(location, selectedPath,
                new ByteArrayInputStream(new byte[Math.toIntExact(prepared.sizeBytes())]), prepared.sizeBytes(), null);
        assertThat(replacement.immutableVersionId()).isNotEqualTo(ref.revision().versionId());
        int before = requests.get().size();
        budget.set(0);
        var verified = DatasetExternalMediaPageObjects.read(accessor, location, ref, budget::addAndGet, owner::requireCurrent);
        assertThat(verified.page()).isEqualTo(page);
        assertThat(budget.get()).isEqualTo(ref.revision().sizeBytes());
        var observed = requests.get();
        var selected = observed.subList(before, observed.size()).stream()
                .filter(r -> r.path().contains("dataset/media/")).toList();
        assertThat(selected).isNotEmpty().allSatisfy(r -> {
            assertThat(r.path()).endsWith(selectedPath);
            assertThat(r.query()).isEqualTo("versionId=" + ref.revision().versionId());
        });
        assertThat(selected.stream().filter(r -> r.method().equals("GET"))).hasSize(1);
        String left = DatasetExternalMediaPageCodec.combine(refs.get(0).identity().semanticLeaf(),
                refs.get(1).identity().semanticLeaf());
        String empty = DatasetExternalMediaPageCodec.empty(0);
        String right = DatasetExternalMediaPageCodec.combine(ref.identity().semanticLeaf(), empty);
        String root = DatasetExternalMediaPageCodec.root(header, DatasetExternalMediaPageCodec.combine(left, right));
        verified.requireSemanticRoot(List.of(empty, left), root);
        assertThatThrownBy(() -> verified.requireSemanticRoot(List.of(empty, left), "f".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class);
        long beforeRecovery = puts(requests, selectedPath);
        budget.set(0);
        assertThat(prepared.recoverAcknowledged(accessor, location, selectedPath, owner, budget::addAndGet)).isEqualTo(ref);
        assertThat(budget.get()).isEqualTo(prepared.sizeBytes());
        assertThat(puts(requests, selectedPath)).isEqualTo(beforeRecovery);

        var wrongScope = location(location.profile().type(), location.profile().endpoint(), "other-page-scope");
        int beforeDenied = requests.get().size();
        budget.set(0);
        assertThatThrownBy(() -> DatasetExternalMediaPageObjects.read(accessor, wrongScope, ref,
                budget::addAndGet, owner::requireCurrent)).isInstanceOf(RuntimeException.class);
        assertThat(budget.get()).isZero();
        assertThat(requests.get()).hasSize(beforeDenied);
        var wrongDirectory = new DatasetExternalMediaPageObjects.PageReference(
                new DatasetExternalMediaPageObjects.PageIdentity(header, page.ordinal(), "changed", "changed", 1,
                        ref.identity().semanticLeaf()), ref.revision(), ref.contentSha256());
        assertThatThrownBy(() -> DatasetExternalMediaPageObjects.read(accessor, location, wrongDirectory,
                budget::addAndGet, owner::requireCurrent)).isInstanceOf(IOException.class);
        var wrongDigest = new DatasetExternalMediaPageObjects.PageReference(ref.identity(), ref.revision(), "f".repeat(64));
        assertThatThrownBy(() -> DatasetExternalMediaPageObjects.read(accessor, location, wrongDigest,
                budget::addAndGet, owner::requireCurrent)).isInstanceOf(IOException.class);
        beforeDenied = requests.get().size();
        budget.set(0);
        owner.current = false;
        assertThatThrownBy(() -> DatasetExternalMediaPageObjects.read(accessor, location, ref,
                budget::addAndGet, owner::requireCurrent)).isInstanceOf(IllegalStateException.class);
        assertThat(budget.get()).isZero();
        assertThat(requests.get()).hasSize(beforeDenied);
        owner.current = true;
        try (var ignored = withdrawal.withdraw(ref.revision())) {
            assertThatThrownBy(() -> DatasetExternalMediaPageObjects.read(accessor, location, ref,
                    budget::addAndGet, owner::requireCurrent)).isInstanceOf(Exception.class);
        }
        var changed = new FixtureReservation(prepared.preflight(accessor, location, "dataset/media/changed-intent"));
        int beforeChanged = requests.get().size();
        assertThatThrownBy(() -> prepared.submit(accessor, location, "dataset/media/changed-intent", changed,
                ignored -> changed.intent = new ReservedObjectTransfer.Intent(changed.intent.target(), "f".repeat(64))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(changed.phase).isEqualTo(Phase.RESERVED);
        assertThat(requests.get()).hasSize(beforeChanged);
        String unknownPath = "dataset/media/unknown";
        var unknown = new FixtureReservation(prepared.preflight(accessor, location, unknownPath));
        omitPutVersion.accept(true);
        try {
            assertThatThrownBy(() -> prepared.submit(accessor, location, unknownPath, unknown, budget::addAndGet))
                    .isInstanceOf(Exception.class);
        } finally {
            omitPutVersion.accept(false);
        }
        assertThat(unknown.phase).isEqualTo(Phase.STARTED);
        assertThat(unknown.original).isNull();
        assertThat(puts(requests, unknownPath)).isOne();
        int beforeUnknown = requests.get().size();
        assertThatThrownBy(() -> prepared.recoverAcknowledged(accessor, location, unknownPath, unknown, budget::addAndGet))
                .isInstanceOf(IOException.class);
        assertThat(requests.get()).hasSize(beforeUnknown);
        assertThatThrownBy(() -> prepared.submit(accessor, location, unknownPath, unknown, budget::addAndGet))
                .isInstanceOf(IOException.class);
        assertThat(puts(requests, unknownPath)).isOne();
    }

    @FunctionalInterface
    private interface Withdrawal {
        AutoCloseable withdraw(DatasetPhysicalPageObjects.PageReference ref) throws Exception;
    }

    private static void exercise(ObjectStoreAccessorProvider provider, ObjectLocation location,
            Consumer<Boolean> omitPutVersion, Supplier<List<Request>> requests, Withdrawal withdrawal)
            throws Exception {
        var accessor = provider.accessor(location.profile());
        var page = page();
        var prepared = DatasetPhysicalPageObjects.prepare(page);
        var budget = new AtomicLong();
        var reservation = new FixtureReservation(prepared.preflight(accessor, location, PAGE_PATH));
        var ref = prepared.submit(accessor, location, PAGE_PATH, reservation, budget::addAndGet);
        assertThat(budget.get()).isEqualTo(prepared.sizeBytes());
        assertThat(reservation.phase).isEqualTo(Phase.VERIFIED);
        assertThat(ref.identity()).isEqualTo(prepared.identity());
        assertThat(ref.contentSha256()).isEqualTo(prepared.contentSha256());
        assertThat(ref.revision()).isEqualTo(reservation.original);
        assertThat(puts(requests, PAGE_PATH)).isOne();

        // Only the test simulates an outside replacement of the current object.
        var replacement = accessor.put(location, PAGE_PATH,
                new ByteArrayInputStream(new byte[Math.toIntExact(prepared.sizeBytes())]),
                prepared.sizeBytes(), null);
        assertThat(replacement.immutableVersionId()).isNotEqualTo(ref.revision().versionId());

        int beforeRead = requests.get().size();
        budget.set(0);
        assertThat(DatasetPhysicalPageObjects.read(accessor, location, ref, budget::addAndGet,
                reservation::requireCurrent)).isEqualTo(page);
        assertThat(budget.get()).isEqualTo(prepared.sizeBytes());
        var observedRequests = requests.get();
        var physicalReads = observedRequests.subList(beforeRead, observedRequests.size()).stream()
                .filter(request -> request.path().endsWith(PAGE_PATH)).toList();
        assertThat(physicalReads).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("HEAD", "GET");
            assertThat(request.query()).isEqualTo("versionId=" + ref.revision().versionId());
        });
        assertThat(physicalReads.stream().filter(request -> request.method().equals("GET"))).hasSize(1);

        long beforeRecovery = puts(requests, PAGE_PATH);
        budget.set(0);
        var reopened = DatasetPhysicalPageObjects.prepare(page);
        assertThat(reopened.recoverAcknowledged(accessor, location, PAGE_PATH, reservation, budget::addAndGet))
                .isEqualTo(ref);
        assertThat(budget.get()).isEqualTo(prepared.sizeBytes());
        assertThat(puts(requests, PAGE_PATH)).isEqualTo(beforeRecovery);

        var wrongScope = location(location.profile().type(), location.profile().endpoint(), "other-page-scope");
        int beforeDenied = requests.get().size();
        budget.set(0);
        assertThatThrownBy(() -> DatasetPhysicalPageObjects.read(accessor, wrongScope, ref,
                budget::addAndGet, reservation::requireCurrent)).isInstanceOf(RuntimeException.class);
        assertThat(budget.get()).isZero();
        assertThat(requests.get()).hasSize(beforeDenied);

        var wrongDigest = new DatasetPhysicalPageObjects.PageReference(ref.identity(), ref.revision(),
                "f".repeat(64));
        assertThatThrownBy(() -> DatasetPhysicalPageObjects.read(accessor, location, wrongDigest,
                budget::addAndGet, reservation::requireCurrent)).isInstanceOf(IOException.class);
        var alteredIdentity = new DatasetPhysicalPageObjects.PageIdentity(ref.identity().planSha256(),
                ref.identity().ordinal(), ref.identity().previousMemberId(), "e".repeat(64),
                ref.identity().memberCount(), ref.identity().pageSha256());
        var wrongDirectory = new DatasetPhysicalPageObjects.PageReference(alteredIdentity, ref.revision(),
                ref.contentSha256());
        assertThatThrownBy(() -> DatasetPhysicalPageObjects.read(accessor, location, wrongDirectory,
                budget::addAndGet, reservation::requireCurrent)).isInstanceOf(IOException.class);

        beforeDenied = requests.get().size();
        budget.set(0);
        reservation.current = false;
        assertThatThrownBy(() -> DatasetPhysicalPageObjects.read(accessor, location, ref,
                budget::addAndGet, reservation::requireCurrent)).isInstanceOf(IllegalStateException.class);
        assertThat(budget.get()).isZero();
        assertThat(requests.get()).hasSize(beforeDenied);
        reservation.current = true;
        try (var ignored = withdrawal.withdraw(ref)) {
            assertThatThrownBy(() -> DatasetPhysicalPageObjects.read(accessor, location, ref,
                    budget::addAndGet, reservation::requireCurrent)).isInstanceOf(Exception.class);
        }
        assertThat(puts(requests, PAGE_PATH)).isEqualTo(beforeRecovery);

        var changed = new FixtureReservation(prepared.preflight(accessor, location, "dataset/pages/changed-intent"));
        int beforeChanged = requests.get().size();
        assertThatThrownBy(() -> prepared.submit(accessor, location, "dataset/pages/changed-intent", changed,
                ignored -> changed.intent = new ReservedObjectTransfer.Intent(changed.intent.target(),
                        "f".repeat(64)))).isInstanceOf(IllegalArgumentException.class);
        assertThat(changed.phase).isEqualTo(Phase.RESERVED);
        assertThat(requests.get()).hasSize(beforeChanged);

        var uncertain = new FixtureReservation(prepared.preflight(accessor, location, UNKNOWN_PATH));
        omitPutVersion.accept(true);
        try {
            assertThatThrownBy(() -> prepared.submit(accessor, location, UNKNOWN_PATH, uncertain,
                    budget::addAndGet)).isInstanceOf(Exception.class);
        } finally {
            omitPutVersion.accept(false);
        }
        assertThat(uncertain.phase).isEqualTo(Phase.STARTED);
        assertThat(uncertain.original).isNull();
        assertThat(puts(requests, UNKNOWN_PATH)).isOne();
        int unknownRequests = requests.get().size();
        assertThatThrownBy(() -> prepared.recoverAcknowledged(accessor, location, UNKNOWN_PATH,
                uncertain, budget::addAndGet)).isInstanceOf(IOException.class);
        assertThat(requests.get()).hasSize(unknownRequests);
        assertThatThrownBy(() -> prepared.submit(accessor, location, UNKNOWN_PATH, uncertain,
                budget::addAndGet)).isInstanceOf(IOException.class);
        assertThat(puts(requests, UNKNOWN_PATH)).isOne();
        assertThat(uncertain.phase).isEqualTo(Phase.STARTED);
        boundedPageObjects(accessor, location, requests);
    }

    /** Actual fixture count/bytes and one bounded selected object read, not a production throughput claim. */
    private static void boundedPageObjects(ObjectStoreAccessor accessor, ObjectLocation location,
            Supplier<List<Request>> requests) throws Exception {
        String plan = "b".repeat(64);
        String previous = "";
        var refs = new ArrayList<DatasetPhysicalPageObjects.PageReference>();
        var pages = new ArrayList<DatasetPhysicalManifest.Page>();
        var owners = new ArrayList<FixtureReservation>();
        var budget = new AtomicLong();
        long payload = 0;
        long startNanos = System.nanoTime();
        for (int start = 0; start < 513; start += DatasetPhysicalManifest.MAX_PAGE_MEMBERS) {
            var members = new ArrayList<DatasetPhysicalManifest.Member>();
            for (int i = start; i < Math.min(start + DatasetPhysicalManifest.MAX_PAGE_MEMBERS, 513); i++) {
                String id = "object-" + i;
                var descriptor = DataSplit.newBuilder().setDataObjectId(id)
                        .setSourceId("fixture-source-" + "x".repeat(1200)).build();
                members.add(new DatasetPhysicalManifest.Member(String.format(java.util.Locale.ROOT, "%064x", i + 1),
                        GenerationSplit.of(id, DatasetPhysicalManifest.canonical(descriptor))));
            }
            var page = DatasetPhysicalManifest.Page.of(plan, pages.size(), previous, members);
            String path = "dataset/pages/scale-" + page.ordinal();
            var prepared = DatasetPhysicalPageObjects.prepare(page);
            var reservation = new FixtureReservation(prepared.preflight(accessor, location, path));
            refs.add(prepared.submit(accessor, location, path, reservation, budget::addAndGet));
            pages.add(page);
            owners.add(reservation);
            payload += prepared.sizeBytes();
            previous = page.lastMemberId();
        }
        long writeMillis = (System.nanoTime() - startNanos) / 1_000_000;
        assertThat(pages).hasSize(3);
        assertThat(refs).hasSize(3);
        assertThat(budget.get()).isEqualTo(payload);
        assertThat(requests.get().stream().filter(r -> r.method().equals("PUT")
                && r.path().contains("dataset/pages/scale-"))).hasSize(3);
        int beforeRead = requests.get().size();
        budget.set(0);
        startNanos = System.nanoTime();
        assertThat(DatasetPhysicalPageObjects.read(accessor, location, refs.get(1),
                budget::addAndGet, owners.get(1)::requireCurrent)).isEqualTo(pages.get(1));
        long readMillis = (System.nanoTime() - startNanos) / 1_000_000;
        assertThat(budget.get()).isEqualTo(refs.get(1).revision().sizeBytes());
        var observed = requests.get();
        var selected = observed.subList(beforeRead, observed.size()).stream()
                .filter(r -> r.path().contains("dataset/pages/scale-")).toList();
        assertThat(selected).isNotEmpty().allSatisfy(r -> {
            assertThat(r.path()).endsWith("dataset/pages/scale-1");
            assertThat(r.query()).isEqualTo("versionId=" + refs.get(1).revision().versionId());
        });
        assertThat(selected.stream().filter(r -> r.method().equals("GET"))).hasSize(1);
        org.slf4j.LoggerFactory.getLogger(DatasetPhysicalPageObjectsSdkTest.class).info(
                "event=immutable_dataset_page_fixture provider={} members=513 objects={} payloadBytes={} "
                        + "selectedReadBytes={} writeMillis={} readMillis={} selectedObjectGets=1",
                location.profile().type(), refs.size(), payload, budget.get(), writeMillis, readMillis);
    }

    private static ObjectLocation location(StorageType provider, String endpoint, String scope) {
        return ObjectLocation.forRoot(scope, provider, provider.name().toLowerCase(java.util.Locale.ROOT)
                + "://fixture-bucket/protected-root", endpoint,
                provider == StorageType.S3 ? "us-west-1" : "cn-hangzhou",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                provider == StorageType.S3 ? Map.of("path-style-access", "true",
                        "expected-bucket-owner", "123456789012") : Map.of("path-style-access", "true"));
    }

    private static DatasetPhysicalManifest.Page page() {
        var descriptor = DataSplit.newBuilder().setDataObjectId("fixture-object").setSourceId("fixture-source")
                .build();
        var split = GenerationSplit.of(descriptor.getDataObjectId(), DatasetPhysicalManifest.canonical(descriptor));
        return DatasetPhysicalManifest.Page.of("a".repeat(64), 0, "",
                List.of(new DatasetPhysicalManifest.Member("1".repeat(64), split)));
    }

    private static long puts(Supplier<List<Request>> requests, String path) {
        return requests.get().stream().filter(request -> request.method().equals("PUT")
                && request.path().endsWith(path)).count();
    }

    private record Request(String method, String path, String query) {}

    private enum Phase { RESERVED, STARTED, ACKNOWLEDGED, VERIFIED }

    /** Deliberately fixture-only state; production must implement the original durable owner. */
    private static final class FixtureReservation implements ReservedObjectTransfer.OriginalReservation {
        private ReservedObjectTransfer.Intent intent;
        private Phase phase = Phase.RESERVED;
        private ExactObjectRevision original;
        private boolean current = true;

        private FixtureReservation(ReservedObjectTransfer.Intent intent) {
            this.intent = intent;
        }

        @Override public ReservedObjectTransfer.Intent intent() { return intent; }

        @Override public void requireCurrent() {
            if (!current) throw new IllegalStateException("Original fixture owner is not current");
        }

        @Override public void start() throws IOException {
            requireCurrent();
            if (phase != Phase.RESERVED) throw new IOException("Original fixture reservation already entered");
            phase = Phase.STARTED;
        }

        @Override public void acknowledge(ExactObjectRevision revision) throws IOException {
            if (phase != Phase.STARTED || !intent.target().acknowledged(revision.versionId()).equals(revision)) {
                throw new IOException("Original fixture acknowledgment differs");
            }
            original = revision;
            phase = Phase.ACKNOWLEDGED;
        }

        @Override public ExactObjectRevision acknowledged() throws IOException {
            if (original == null) throw new IOException("Original fixture acknowledgment absent");
            return original;
        }

        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String observed)
                throws IOException {
            requireCurrent();
            if (!acknowledged().equals(revision) || !intent.sha256().equals(observed)) {
                throw new IOException("Original fixture verification differs");
            }
            phase = Phase.VERIFIED;
            return new ReservedObjectTransfer.Verified(revision, observed);
        }
    }
}
