package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.PaimonAppendAuthority;

import org.apache.paimon.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.NotSerializableException;
import java.io.ObjectOutputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

/** SPI ownership/stream tests; protocol qualification lives in the actual S3/OSS SDK tests. */
class PaimonSharedObjectFileIOTest {
    @TempDir java.nio.file.Path staging;

    @Test
    void seekPinsOneExactVersionAndOwnerCannotCloseBeforeStreamDrain() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        owner.store.replace("schema", "first", new byte[]{1, 2, 3, 4, 5});
        var io = fileIO(owner, 32);
        var read = io.newInputStream(path(owner, "schema"));
        owner.store.replace("schema", "replacement", new byte[]{9, 9, 9, 9, 9});
        assertThat(read.read()).isEqualTo(1);
        read.seek(3);
        assertThat(read.readAllBytes()).containsExactly(4, 5);
        assertThat(owner.store.ranges).containsExactly("first:0:5", "first:3:2");
        assertThat(owner.store.heads).isEqualTo(1);
        assertThatThrownBy(io::close).hasMessageContaining("active streams");
        assertThat(owner.closes).isZero();
        assertThatThrownBy(() -> io.newInputStream(path(owner, "schema"))).hasMessageContaining("draining");
        assertThatThrownBy(() -> io.getFileStatus(path(owner, "schema"))).hasMessageContaining("draining");
        assertThatThrownBy(() -> io.listFilesIterative(path(owner, ""), true)).hasMessageContaining("draining");
        assertThatThrownBy(() -> io.tryToWriteAtomic(path(owner, "other"), "value")).hasMessageContaining("draining");
        assertThat(owner.store.heads).isEqualTo(1);
        assertThat(owner.store.lists).isZero();
        assertThat(owner.store.createCalls).isZero();
        // The existing stream retains its original lease and version, even
        // when another bounded range must be opened after admission closes.
        read.seek(0);
        assertThat(read.readAllBytes()).containsExactly(1, 2, 3, 4, 5);
        assertThat(owner.store.ranges).containsExactly("first:0:5", "first:3:2", "first:0:5");
        read.close();
        io.close();
        io.close();
        assertThat(owner.closes).isEqualTo(1);
        assertThatThrownBy(() -> io.newInputStream(path(owner, "schema"))).hasMessageContaining("closed");
    }

    @Test
    void uncertainStreamCloseRetainsOwnershipUntilRetrySucceeds() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        owner.store.replace("schema", "first", new byte[]{1, 2});
        owner.store.failCloseOnce = true;
        var io = fileIO(owner, 8);
        var read = io.newInputStream(path(owner, "schema"));
        assertThat(read.read()).isEqualTo(1);
        assertThatThrownBy(read::close).hasMessageContaining("uncertain close");
        assertThatThrownBy(io::close).hasMessageContaining("active streams");
        assertThat(owner.closes).isZero();
        assertThatThrownBy(() -> io.newInputStream(path(owner, "schema"))).hasMessageContaining("draining");
        read.close();
        io.close();
        assertThat(owner.closes).isEqualTo(1);
    }

    @Test
    void failedExactResponseCloseCannotReleaseThePaimonLeaseOnRetry() throws Exception {
        for (var type : List.of(StorageType.S3, StorageType.OSS)) {
            var owner = new Owner(type, type == StorageType.S3);
            owner.store.replace("schema", "first", new byte[]{1});
            owner.store.useExactResponse = true;
            owner.store.failCloseOnce = true;
            var io = fileIO(owner, 8);
            var read = io.newInputStream(path(owner, "schema"));
            // Consuming the last byte attempts the actual response's graceful close.
            assertThatThrownBy(read::read).hasMessageContaining("uncertain close");
            assertThatThrownBy(io::close).hasMessageContaining("active streams");
            assertThatThrownBy(read::close).isInstanceOf(IOException.class).hasMessageContaining("release failed");
            assertThatThrownBy(io::close).hasMessageContaining("active streams");
            assertThatThrownBy(() -> io.newInputStream(path(owner, "schema"))).hasMessageContaining("draining");
            assertThat(owner.store.responseCloses).isEqualTo(1);
            assertThat(owner.store.responseAborts).isZero();
            assertThat(owner.closes).isZero();
        }
    }

    @Test
    void failedExactResponseAbortCannotReleaseThePaimonLeaseOnRetry() throws Exception {
        for (var type : List.of(StorageType.S3, StorageType.OSS)) {
            var owner = new Owner(type, type == StorageType.S3);
            owner.store.replace("schema", "first", new byte[]{1, 2});
            owner.store.useExactResponse = true;
            owner.store.failAbort = true;
            var io = fileIO(owner, 8);
            var read = io.newInputStream(path(owner, "schema"));
            assertThat(read.read()).isEqualTo(1);
            assertThatThrownBy(read::close).hasMessageContaining("uncertain abort");
            assertThatThrownBy(read::close).isInstanceOf(IOException.class).hasMessageContaining("release failed");
            assertThatThrownBy(io::close).hasMessageContaining("active streams");
            assertThat(owner.store.responseAborts).isEqualTo(1);
            assertThat(owner.store.responseCloses).isZero();
            assertThat(owner.closes).isZero();
        }
    }

    @Test
    void readFailureFollowedByConfirmedAbortCanReleaseThePaimonLease() throws Exception {
        for (var type : List.of(StorageType.S3, StorageType.OSS)) {
            var owner = new Owner(type, type == StorageType.S3);
            owner.store.replace("schema", "first", new byte[]{1, 2});
            owner.store.useExactResponse = true;
            owner.store.failReadOnce = true;
            var io = fileIO(owner, 8);
            var read = io.newInputStream(path(owner, "schema"));
            assertThatThrownBy(read::read).hasMessageContaining("ordinary read failure");
            assertThat(owner.store.responseAborts).isEqualTo(1);
            assertThatThrownBy(io::close).hasMessageContaining("active streams");
            read.close(); // Checks the actual successful terminal action, not a retry of the SDK abort.
            io.close();
            io.close();
            assertThat(owner.store.responseAborts).isEqualTo(1);
            assertThat(owner.store.responseCloses).isZero();
            assertThat(owner.closes).isEqualTo(1);
        }
    }

    @Test
    void concurrentRetirementRetriesDoNotReadmitOrCloseOwnedProviderTwice() throws Exception {
        var owner = new Owner(StorageType.OSS, false);
        owner.store.replace("schema", "original", new byte[]{3, 4});
        var io = fileIO(owner, 8);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try (var read = io.newInputStream(path(owner, "schema"))) {
            var retirement = executor.submit(() ->
                    assertThatThrownBy(io::close).hasMessageContaining("active streams"));
            retirement.get(5, java.util.concurrent.TimeUnit.SECONDS);
            var rejected = executor.submit(() ->
                    assertThatThrownBy(() -> io.newInputStream(path(owner, "schema"))).hasMessageContaining("draining"));
            rejected.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(read.readAllBytes()).containsExactly(3, 4);
            assertThat(owner.closes).isZero();
        } finally {
            executor.shutdown();
            assertThat(executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        }
        var closePool = java.util.concurrent.Executors.newFixedThreadPool(2);
        var barrier = new java.util.concurrent.CyclicBarrier(2);
        try {
            java.util.concurrent.Callable<Void> finish = () -> {
                barrier.await(5, java.util.concurrent.TimeUnit.SECONDS);
                io.close();
                return null;
            };
            var first = closePool.submit(finish);
            var second = closePool.submit(finish);
            first.get(5, java.util.concurrent.TimeUnit.SECONDS);
            second.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(owner.closes).isEqualTo(1);
            assertThatThrownBy(() -> io.newInputStream(path(owner, "schema"))).hasMessageContaining("closed");
        } finally {
            closePool.shutdownNow();
        }
    }

    @Test
    void atomicCreateAndBoundedStageNeverUseOverwriteOrPublishPartial() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        try (var io = fileIO(owner, 8)) {
            assertThat(io.tryToWriteAtomic(path(owner, "snapshot"), "abcdef")).isTrue();
            assertThat(io.tryToWriteAtomic(path(owner, "snapshot"), "other")).isFalse();
            try (var output = io.newOutputStream(path(owner, "manifest"), false)) {
                output.write(new byte[]{1, 2});
                output.write(new byte[]{3, 4});
                assertThat(output.getPos()).isEqualTo(4);
            }
            var tooLarge = io.newOutputStream(path(owner, "too-large"), false);
            tooLarge.write(new byte[]{1, 2});
            assertThatThrownBy(() -> tooLarge.write(new byte[8])).hasMessageContaining("byte limit");
            assertThatThrownBy(tooLarge::close).hasMessageContaining("draft aborted");
            assertThatThrownBy(tooLarge::close).hasMessageContaining("did not close successfully");
            assertThat(owner.store.current).containsOnlyKeys("snapshot", "manifest");
            assertThat(owner.store.createCalls).isEqualTo(3);
            assertThatThrownBy(() -> io.newOutputStream(path(owner, "snapshot"), true))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> io.rename(path(owner, "snapshot"), path(owner, "other")))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> io.delete(path(owner, "snapshot"), false))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> io.mkdirs(path(owner, "database")))
                    .isInstanceOf(UnsupportedOperationException.class);
            try (var drafts = java.nio.file.Files.list(staging)) {
                assertThat(drafts).isEmpty();
            }
        }
        assertThat(owner.closes).isEqualTo(1);
    }

    @Test
    void versionedOssReadDoesNotInventAtomicCreateOrFallback() throws Exception {
        var owner = new Owner(StorageType.OSS, false);
        owner.store.replace("schema", "oss-version", new byte[]{3, 4});
        try (var io = fileIO(owner, 8)) {
            try (var read = io.newInputStream(path(owner, "schema"))) {
                assertThat(read.readAllBytes()).containsExactly(3, 4);
            }
            assertThatThrownBy(() -> io.tryToWriteAtomic(path(owner, "new"), "x"))
                    .hasMessageContaining("authoritative external commit");
            assertThatThrownBy(() -> io.newOutputStream(path(owner, "new"), false))
                    .hasMessageContaining("authoritative external commit");
            assertThat(owner.store.createCalls).isZero();
            assertThat(owner.store.current).containsOnlyKeys("schema");
        }
    }

    @Test
    void scopePaginationAndSerializationRemainExplicit() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        owner.store.replace("db/a", "one", new byte[]{1});
        owner.store.replace("db/sub/b", "two", new byte[]{2});
        try (var io = fileIO(owner, 8)) {
            assertThat(io.listStatus(path(owner, "db"))).extracting(status -> status.getPath().toString())
                    .containsExactlyInAnyOrder("s3://bucket/root/db/a", "s3://bucket/root/db/sub");
            assertThat(io.getFileStatus(path(owner, "db/sub")).isDir()).isTrue();
            assertThat(io.getFileStatus(path(owner, "db/sub")).getModificationTime()).isEqualTo(-1);
            assertThat(io.exists(path(owner, "absent"))).isFalse();
            assertThatThrownBy(() -> io.newInputStream(new Path("oss://bucket/root/db/a")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> io.newInputStream(new Path("s3://bucket/root-other/db/a")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> io.setRuntimeContext(Map.of("token", "other")))
                    .isInstanceOf(IllegalArgumentException.class);
            try (var serialized = new ObjectOutputStream(new ByteArrayOutputStream())) {
                assertThatThrownBy(() -> serialized.writeObject(io)).isInstanceOf(NotSerializableException.class);
            }
        }
    }

    @Test
    void failedProviderRetirementIsNotReportedAsSuccess() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        owner.closeFailure = true;
        var io = fileIO(owner, 8);
        assertThatThrownBy(io::close).hasMessageContaining("retirement failed");
        assertThatThrownBy(io::close).hasMessageContaining("retirement failed");
        assertThatThrownBy(() -> io.newInputStream(path(owner, "schema"))).hasMessageContaining("retirement failed");
        assertThat(owner.closes).isEqualTo(1);
        assertThat(owner.store.heads).isZero();
    }

    @Test
    void frozenReceiptViewReadsActualHistoricalManifestsAfterSameLengthReplacements() throws Exception {
        var local = new org.apache.paimon.fs.local.LocalFileIO();
        try (var catalog = new org.apache.paimon.catalog.FileSystemCatalog(local, new Path(staging.toString()))) {
            var table = PaimonAppendManifestClosureTest.table(catalog);
            PaimonAppendManifestClosureTest.append(table, 41L);
            PaimonAppendManifestClosureTest.append(table, 42L);
            var snapshot = table.snapshotManager().latestSnapshot();
            for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
                historicalManifest(table, snapshot, local, provider);
            }
        }
    }

    @Test
    void actualSdkFilesUseReservedOriginatingVersionAcrossBothProviderRoutes() throws Exception {
        var local = new org.apache.paimon.fs.local.LocalFileIO();
        try (var catalog = new org.apache.paimon.catalog.FileSystemCatalog(local, new Path(staging.toString()))) {
            var table = PaimonAppendManifestClosureTest.table(catalog);
            PaimonAppendManifestClosureTest.append(table, 197L);
            for (var provider : List.of(StorageType.S3, StorageType.OSS)) verifyStagedSdkFiles(table, local, provider);
        }
    }

    static final class StageJournal implements PaimonAppendAuthority.Reservations {
        @Override public void requireUnissuedRows(org.pangrova.protocol.catalog.PaimonStagedObject.Plan plan) {
            java.util.Objects.requireNonNull(plan);
        }

        @Override public java.util.List<PaimonAppendAuthority.IssuedObject> adoptOriginalWorkers(
                org.pangrova.protocol.catalog.PaimonStagedObject.Plan plan) {
            throw new IllegalStateException("Stage-only fixture has no original Worker issuance");
        }

        private final Map<String, org.pangrova.protocol.catalog.PaimonStagedObject> slots = new HashMap<>();
        private final java.util.Set<java.util.UUID> started = new java.util.HashSet<>();
        private final Map<java.util.UUID, ExactObjectRevision> acknowledgements = new HashMap<>();
        private int verified;

        @Override public org.pangrova.protocol.catalog.PaimonStagedObject reserve(
                org.pangrova.protocol.catalog.PaimonStagedObject.Plan plan, String uri, long size, String hash) {
            var slot = new org.pangrova.protocol.catalog.PaimonStagedObject(java.util.UUID.randomUUID(), plan, uri, size, hash);
            if (slots.putIfAbsent(uri, slot) != null) throw new IllegalStateException("Name retained");
            return slot;
        }

        @Override public void start(org.pangrova.protocol.catalog.PaimonStagedObject slot) {
            if (!started.add(slot.reservation())) throw new IllegalStateException("No resubmit");
        }

        @Override public void acknowledge(org.pangrova.protocol.catalog.PaimonStagedObject slot, ExactObjectRevision rev) {
            acknowledgements.put(slot.reservation(), rev);
        }

        @Override public ExactObjectRevision observed(org.pangrova.protocol.catalog.PaimonStagedObject slot) {
            return Optional.ofNullable(acknowledgements.get(slot.reservation()))
                    .orElseThrow(() -> new IllegalStateException("Unknown acknowledgement"));
        }

        @Override public org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt confirm(
                org.pangrova.protocol.catalog.PaimonStagedObject slot, ExactObjectRevision rev, String digest) {
            assertThat(observed(slot)).isEqualTo(rev);
            verified++;
            return slot.verified(rev, digest);
        }
    }

    @Test
    void sameWorkerReadGrantChargesIndependentVerificationAndEveryReopenedRange() throws Exception {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var owner = new Owner(provider, false);
            String rootUri = path(owner, "events").toString();
            var profile = location(owner).profile();
            var location = ObjectLocation.forRoot(profile.name(), provider, rootUri, profile.endpoint(),
                    profile.region(), profile.credentials(), profile.options());
            String schema = "1".repeat(64);
            var head = new PaimonSnapshotCommitPolicy.Head(java.util.UUID.randomUUID(), "main", rootUri,
                    location.revisionScopeSha256(), java.util.UUID.randomUUID(), 0);
            var root = new org.pangrova.protocol.catalog.PaimonRetainedPublication.Root(
                    new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lake", "installed", 1),
                    "tenant", head.tableId(), "main", "db", "events", head.scope(), 0, schema);
            var plan = new org.pangrova.protocol.catalog.PaimonStagedObject.Plan(root, head.revision(), 0, schema);
            var parent = PaimonOriginalAppendParent.from(head, root, schema, Optional.empty());
            var meter = new PaimonStageReadBudget(16);
            var ledger = new StageJournal();
            var writer = new PaimonReservedObjectWriter(plan, ledger, owner.store, location, meter, () -> {});
            byte[] bytes = {1, 2, 3, 4};
            var slot = writer.reserve(rootUri + "/manifest/original", bytes.length,
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes));
            writer.submit(slot, new ByteArrayInputStream(bytes));
            var receipt = writer.verify(slot);
            assertThat(meter.charged()).isEqualTo(4);
            try (var staged = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(), ledger, location,
                    new Owner(provider, owner.store), staging, 1024, 1024, meter, () -> {})) {
                var exact = new org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt(
                        slot.uri(), ledger.observed(slot), receipt.sha256());
                staged.admitVerified(slot, exact);
                assertThat(meter.charged()).isEqualTo(8);
                try (var input = staged.newInputStream(new Path(slot.uri()))) {
                    assertThat(input.read()).isEqualTo(1);
                    assertThat(meter.charged()).isEqualTo(12);
                    input.seek(0);
                    assertThat(input.read()).isEqualTo(1);
                    assertThat(meter.charged()).isEqualTo(16);
                    input.seek(0);
                    int ranges = owner.store.ranges.size();
                    assertThatThrownBy(input::read).hasMessageContaining("cumulative read grant exceeded");
                    assertThat(meter.charged()).isEqualTo(16);
                    assertThat(owner.store.ranges).hasSize(ranges);
                }
            }
        }
    }

    private static void verifyStagedSdkFiles(org.apache.paimon.table.FileStoreTable table,
            org.apache.paimon.fs.local.LocalFileIO local, StorageType provider) throws Exception {
        var owner = new Owner(provider, false);
        String rootUri = path(owner, "events").toString();
        var profile = location(owner).profile();
        var location = ObjectLocation.forRoot(profile.name(), provider, rootUri, profile.endpoint(),
                profile.region(), profile.credentials(), profile.options());
        var head = new PaimonSnapshotCommitPolicy.Head(java.util.UUID.randomUUID(), "main", rootUri,
                location.revisionScopeSha256(), java.util.UUID.randomUUID(), 0);
        var schema = org.pangrova.connector.paimon.handle.PaimonTableIdentity.schemaFingerprint(table.schema());
        var root = new org.pangrova.protocol.catalog.PaimonRetainedPublication.Root(
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lake", "installed", 1),
                "tenant", head.tableId(), "main", "db", "events", head.scope(), 0, schema);
        var plan = new org.pangrova.protocol.catalog.PaimonStagedObject.Plan(root, head.revision(), 0, "1".repeat(64));
        var journal = new StageJournal();
        var writer = new PaimonReservedObjectWriter(plan, journal, owner.store, location);
        assertThatThrownBy(() -> writer.reserve(rootUri + "/snapshot/LATEST", 1, "1".repeat(64)))
                .hasMessageContaining("immutable append object");
        assertThatThrownBy(() -> new PaimonReservedObjectWriter(plan, journal, owner.store, location(owner)))
                .hasMessageContaining("exact explicitly credentialed");
        assertThat(journal.slots).isEmpty();
        var budget = new PaimonManifestClosure.Budget(16_000_000, 20, 100, 100, 100_000);
        var snapshot = table.snapshotManager().latestSnapshot();
        var selected = PaimonManifestClosure.inspectAppend(table, snapshot, local, budget);
        var parent = PaimonOriginalAppendParent.from(head, root, schema, Optional.empty());
        var originalObjects = new ArrayList<org.pangrova.protocol.catalog.PaimonStagedObject>();
        while (selected.hasNext()) {
            var sdkPath = java.nio.file.Path.of(selected.next().uri());
            String key = java.nio.file.Path.of(table.location().toString()).relativize(sdkPath).toString();
            byte[] source = java.nio.file.Files.readAllBytes(sdkPath);
            String uri = rootUri + "/" + key;
            String sha = org.pangrova.common.crypto.Sha256Digests.sha256Hex(source);
            int reserved = journal.slots.size();
            int started = journal.started.size();
            int puts = owner.store.reservedPuts;
            owner.store.reservedPutSupported = false;
            assertThatThrownBy(() -> writer.reserve(uri, source.length, sha))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThat(journal.slots).hasSize(reserved);
            owner.store.reservedPutSupported = true;
            var slot = writer.reserve(uri, source.length, sha);
            owner.store.reservedPutSupported = false;
            assertThatThrownBy(() -> writer.submit(slot, new ByteArrayInputStream(source)))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThat(journal.started).hasSize(started);
            assertThat(owner.store.reservedPuts).isEqualTo(puts);
            owner.store.reservedPutSupported = true;
            writer.submit(slot, new ByteArrayInputStream(source));
            owner.store.replace(key, java.util.UUID.randomUUID().toString(), new byte[source.length]);
            originalObjects.add(slot);
        }
        // Adopt the original SDK outputs through the same stage/ledger while the provider is read-only.
        // This fixture supplies provider receipts; it is not a production compaction publication authority.
        int originalPuts = owner.store.reservedPuts;
        owner.store.reservedPutSupported = false;
        Map<String, PaimonRetainedObjects.Member> receipts;
        try (var restarted = PaimonSharedObjectFileIO.staging(plan, parent, Optional.empty(), journal, location,
                new Owner(provider, owner.store), java.nio.file.Path.of(table.location().toString()),
                16_000_000, 16_000_000)) {
            for (var slot : originalObjects) {
                var original = new org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt(
                        slot.uri(), journal.observed(slot), slot.sha256());
                restarted.admitVerified(slot, original);
            }
            receipts = restarted.freezeStagedMembers().members();
        }
        owner.store.reservedPutSupported = true;
        assertThat(owner.store.reservedPuts).isEqualTo(originalPuts);
        assertThat(receipts.keySet()).anyMatch(key -> key.endsWith(".parquet")).anyMatch(key -> key.contains("/manifest/"));
        assertThat(journal.verified).isEqualTo(receipts.size());
        var corrupted = writer.reserve(rootUri + "/manifest/corrupt", 1,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(new byte[]{8}));
        writer.submit(corrupted, new ByteArrayInputStream(new byte[]{7}));
        assertThatThrownBy(() -> writer.verify(corrupted)).hasMessageContaining("Reserved object bytes differ");
        assertThat(journal.verified).isEqualTo(receipts.size());
        var fault = writer.reserve(rootUri + "/manifest/lost", 1,
                org.pangrova.common.crypto.Sha256Digests.sha256Hex(new byte[]{3}));
        owner.store.losePutReply = true;
        int puts = owner.store.reservedPuts;
        assertThatThrownBy(() -> writer.submit(fault, new ByteArrayInputStream(new byte[]{3}))).hasMessageContaining("reply");
        assertThatThrownBy(() -> writer.submit(fault, new ByteArrayInputStream(new byte[]{3}))).hasMessageContaining("resubmit");
        assertThatThrownBy(() -> writer.verify(fault)).hasMessageContaining("Unknown acknowledgement");
        assertThat(owner.store.reservedPuts).isEqualTo(puts + 1);
        assertThat(owner.store.heads).isZero();
        assertThat(owner.store.lists).isZero();
        assertThat(owner.store.createCalls).isZero();
        try (var input = PaimonSharedObjectFileIO.retained(rootUri, location, owner,
                new PaimonRetainedObjects(root.scope(), receipts))) {
            var closed = PaimonSnapshotCommitPolicy.appendMembership(head, schema, snapshot, input, budget);
            assertThat(closed.receipts()).hasSize(receipts.size());
        }
    }

    @Test
    void officialSnapshotManagerReadsOnlyAcceptedIdEvenWhenPhysicalSnapshotPathsHaveConflictingBytes()
            throws Exception {
        var local = new org.apache.paimon.fs.local.LocalFileIO();
        try (var catalog = new org.apache.paimon.catalog.FileSystemCatalog(local, new Path(staging.toString()))) {
            var table = PaimonAppendManifestClosureTest.table(catalog);
            var fingerprint = org.pangrova.common.crypto.Sha256Digests.sha256Hex("catalog-snapshot-writer");
            try (var writer = table.newWrite(fingerprint); var commit = table.newCommit(fingerprint)) {
                writer.write(org.apache.paimon.data.GenericRow.of(7L));
                commit.withOperation(org.apache.paimon.Snapshot.Operation.WRITE);
                commit.commit(writer.prepareCommit());
            }
            for (var provider : List.of(StorageType.S3, StorageType.OSS)) physicalSnapshot(table, local, provider);
        }
    }

    private static void physicalSnapshot(org.apache.paimon.table.FileStoreTable table,
            org.apache.paimon.fs.local.LocalFileIO local, StorageType provider) throws Exception {
        var snapshot = table.snapshotManager().latestSnapshot();
        var schema = org.pangrova.connector.paimon.handle.PaimonTableIdentity.schemaFingerprint(table.schema());
        var writer = new Owner(provider, false);
        var head = new PaimonSnapshotCommitPolicy.Head(java.util.UUID.randomUUID(), "main",
                path(writer, "events").toString(), "fenced-deployment", java.util.UUID.randomUUID(), 0);
        var budget = new PaimonManifestClosure.Budget(16_000_000, 20, 100, 100, 100_000);
        var objects = stagedObjects(table, snapshot, local, writer, head, budget);
        var inventory = new PaimonRetainedObjects(head.scope(), objects);
        var root = new org.pangrova.protocol.catalog.PaimonRetainedPublication.Root(
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lake", "installed", 1), "tenant",
                head.tableId(), "main", "db", "events", head.scope(), 0, schema);
        var planned = new PaimonSnapshotCommitPolicy.Head(head.tableId(), "main", head.tableRoot(),
                head.namespaceId(), java.util.UUID.randomUUID(), snapshot.id());
        PaimonOriginalAppendParent parent;
        try (var prepare = PaimonSharedObjectFileIO.retained(path(writer, "").toString(), location(writer), writer,
                inventory)) {
            var selected = PaimonSnapshotCommitPolicy.appendMembership(head, schema, snapshot, prepare, budget);
            var marked = PaimonSnapshotCommitPolicy.mark(snapshot, PaimonSnapshotCommitPolicy.properties(head, selected.membership()));
            var request = new org.apache.paimon.rest.requests.CommitTableRequest(head.tableId().toString(), null, marked, List.of());
            var claim = new PaimonSnapshotCommitPolicy.Claim(snapshot.commitUser(), PaimonSnapshotCommitPolicy.requestDigest(request));
            var original = PaimonSnapshotCommitPolicy.proposal(head, claim, selected.membership(), request);
            var accepted = new org.pangrova.protocol.catalog.PaimonRetainedPublication(root, planned.revision(), 1,
                    original.fingerprint(), original.requestDigest(), original.membershipDigest(), selected.receipts().size());
            parent = PaimonOriginalAppendParent.from(planned, root, schema,
                    Optional.of(new org.pangrova.protocol.catalog.PaimonAcceptedRequest(accepted, original,
                            PaimonAcceptedRequestKind.APPEND)));
        }
        var reader = new Owner(provider, false);
        var fresh = stagedObjects(table, snapshot, local, reader, head, budget);
        var exact = new PaimonRetainedObjects(head.scope(), fresh);
        requireCancelledRanges(reader, exact, parent);
        var member = fresh.entrySet().iterator().next();
        String key = member.getKey();
        var mismatched = new HashMap<>(fresh);
        var prior = member.getValue();
        mismatched.put(key, new PaimonRetainedObjects.Member(prior.namespace(), prior.revision(), "0".repeat(64)));
        assertThatThrownBy(() -> PaimonSharedObjectFileIO.published(path(reader, "").toString(), location(reader),
                reader, new PaimonRetainedObjects(head.scope(), mismatched), parent)).hasMessageContaining("membership");
        var shortSet = new HashMap<>(fresh);
        shortSet.remove(key);
        assertThatThrownBy(() -> PaimonSharedObjectFileIO.published(path(reader, "").toString(), location(reader),
                reader, new PaimonRetainedObjects(head.scope(), shortSet), parent)).hasMessageContaining("count");
        var misdirected = new HashMap<>(fresh);
        var wrongKey = location(reader).exactRevision("events/physical-sibling", prior.revision().versionId(),
                prior.revision().sizeBytes());
        misdirected.put(key, new PaimonRetainedObjects.Member(prior.namespace(), wrongKey, prior.sha256()));
        assertThatThrownBy(() -> PaimonSharedObjectFileIO.published(path(reader, "").toString(), location(reader),
                reader, new PaimonRetainedObjects(head.scope(), misdirected), parent)).hasMessageContaining("key");
        for (String fake : List.of("snapshot/snapshot-1", "snapshot/snapshot-2", "snapshot/LATEST", "tag/tag-1",
                "branch/branch-other/snapshot/snapshot-1")) {
            reader.store.replace("events/" + fake, fake, new byte[]{9});
        }
        try (var history = PaimonSharedObjectFileIO.published(path(reader, "").toString(), location(reader),
                reader, exact, parent)) {
            var sdk = new org.apache.paimon.utils.SnapshotManager(history, new Path(head.tableRoot()), "main", parent, null);
            assertThat(sdk.snapshotExists(1)).isTrue();
            assertThat(sdk.tryGetSnapshot(1).commitUser()).isEqualTo(snapshot.commitUser());
            assertThat(sdk.tryGetSnapshot(1).properties()).containsKey("pangrova.snapshot-cas.v1.members");
            assertThat(sdk.latestSnapshotId()).isOne();
            assertThat(sdk.snapshotExists(2)).isFalse();
            assertThatThrownBy(() -> sdk.tryGetSnapshot(2)).isInstanceOf(java.io.FileNotFoundException.class);
            for (String forbidden : List.of("snapshot/LATEST", "tag/tag-1", "branch/branch-other/snapshot/snapshot-1")) {
                assertThat(history.exists(path(reader, "events/" + forbidden))).isFalse();
            }
            try (var stream = history.newInputStream(sdk.snapshotPath(1))) {
                assertThatThrownBy(() -> stream.seek(1L << 33)).isInstanceOf(IOException.class);
                assertThat(stream.getPos()).isZero();
                assertThat(stream.read()).isEqualTo('{');
            }
            assertThatThrownBy(() -> history.listStatus(sdk.snapshotDirectory())).isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> history.tryToWriteAtomic(sdk.snapshotPath(1), "{}")).isInstanceOf(UnsupportedOperationException.class);
            assertThat(reader.store.heads).isZero();
            assertThat(reader.store.lists).isZero();
            assertThat(reader.store.exactStats).isZero();
            assertThat(reader.store.ranges).isEmpty();
            assertThat(reader.store.createCalls).isZero();
            var parquet = fresh.keySet().stream().filter(uri -> uri.endsWith(".parquet")).findFirst().orElseThrow();
            try (var data = history.newInputStream(new Path(parquet))) {
                assertThat(data.readNBytes(4)).containsExactly((byte) 'P', (byte) 'A', (byte) 'R', (byte) '1');
            }
            assertThat(reader.store.ranges).hasSize(1);
            assertThat(reader.store.heads).isZero();
        }
    }

    private enum CancellationPoint {
        BEFORE_CHARGE, AFTER_CHARGE, AFTER_OPEN, BETWEEN_READS, DURING_READ, FINAL_CLOSE, FAILED_ABORT
    }

    private static void requireCancelledRanges(Owner source, PaimonRetainedObjects inventory,
            PaimonOriginalAppendParent parent) throws Exception {
        var parquet = inventory.members().entrySet().stream()
                .filter(entry -> entry.getKey().endsWith(".parquet")).findFirst().orElseThrow();
        var revision = parquet.getValue().revision();
        int length = Math.toIntExact(revision.sizeBytes());
        assertThat(length).isBetween(2, 64 * 1024);
        for (var point : CancellationPoint.values()) {
            var owner = new Owner(source.type, false);
            var store = owner.store;
            String key = location(owner).requireRevisionPath(source.type, revision);
            store.replace(key, revision.versionId(), source.store.versions.get(revision.versionId()));
            store.useExactResponse = true;
            store.failAbort = point == CancellationPoint.FAILED_ABORT;
            var meter = new PaimonStageReadBudget(length);
            var cancelled = new AtomicBoolean();
            var failure = new CancellationException("original reader cancelled");
            Runnable checkpoint = () -> {
                boolean stop = switch (point) {
                    case BEFORE_CHARGE, BETWEEN_READS, FAILED_ABORT -> cancelled.get();
                    case AFTER_CHARGE -> meter.charged() != 0;
                    case AFTER_OPEN -> !store.ranges.isEmpty();
                    case DURING_READ -> store.responseReads > 0;
                    case FINAL_CLOSE -> store.responseCloses > 0;
                };
                if (stop) throw failure;
            };
            var io = PaimonSharedObjectFileIO.published(path(owner, "").toString(), location(owner),
                    owner, inventory, parent, meter, new PaimonCompactionCheckpoint(checkpoint, () -> {}));
            var input = io.newInputStream(new Path(parquet.getKey()));
            boolean partial = point == CancellationPoint.BETWEEN_READS || point == CancellationPoint.FAILED_ABORT;
            if (partial) assertThat(input.read()).isEqualTo('P');
            cancelled.set(true);
            byte[] bytes = new byte[point == CancellationPoint.FINAL_CLOSE ? length : 1];
            assertThatThrownBy(() -> input.read(bytes, 0, bytes.length)).isSameAs(failure);
            assertThat(input.getPos()).isEqualTo(partial ? 1L : 0L);
            assertThatThrownBy(input::read).isInstanceOf(IOException.class).hasMessageContaining("closed");
            assertThatThrownBy(() -> input.seek(0)).isInstanceOf(IOException.class).hasMessageContaining("closed");
            assertThat(meter.charged()).isEqualTo(point == CancellationPoint.BEFORE_CHARGE ? 0L : length);
            boolean opened = point != CancellationPoint.BEFORE_CHARGE && point != CancellationPoint.AFTER_CHARGE;
            assertThat(store.ranges).hasSize(opened ? 1 : 0);
            assertThat(store.responseReads).isEqualTo(opened && point != CancellationPoint.AFTER_OPEN ? 1 : 0);
            assertThat(store.responseCloses).isEqualTo(point == CancellationPoint.FINAL_CLOSE ? 1 : 0);
            int aborts = opened && point != CancellationPoint.FINAL_CLOSE ? 1 : 0;
            assertThat(store.responseAborts).isEqualTo(aborts);
            assertThatThrownBy(io::close).hasMessageContaining("active streams");
            if (store.failAbort) {
                assertThat(failure.getSuppressed()).singleElement().satisfies(
                        cleanup -> assertThat(cleanup).hasMessageContaining("uncertain abort"));
                assertThatThrownBy(input::close).hasMessageContaining("release failed");
                assertThatThrownBy(io::close).hasMessageContaining("active streams");
                assertThat(owner.closes).isZero();
            } else {
                assertThat(failure.getSuppressed()).isEmpty();
                input.close();
                io.close();
                assertThat(owner.closes).isOne();
            }
            assertThat(store.responseAborts).isEqualTo(aborts);
        }
    }

    private void historicalManifest(org.apache.paimon.table.FileStoreTable table, org.apache.paimon.Snapshot snapshot,
            org.apache.paimon.fs.local.LocalFileIO local, StorageType provider) throws Exception {
        var owner = new Owner(provider, false);
        var location = location(owner);
        var head = new PaimonSnapshotCommitPolicy.Head(java.util.UUID.randomUUID(), "main", path(owner, "events").toString(),
                "catalog-pin", java.util.UUID.randomUUID(), 1);
        var budget = new PaimonManifestClosure.Budget(16_000_000, 20, 100, 100, 100_000);
        var source = stagedObjects(table, snapshot, local, owner, head, budget);
        var frozen = new PaimonRetainedObjects(head.scope(), source);
        int expected = source.size();
        source.clear();
        try (var io = PaimonSharedObjectFileIO.retained(path(owner, "").toString(), location, owner, frozen)) {
            String schema = org.pangrova.connector.paimon.handle.PaimonTableIdentity.schemaFingerprint(table.schema());
            assertThatThrownBy(() -> PaimonSnapshotCommitPolicy.appendMembership(head, "0".repeat(64), snapshot, io, budget))
                    .hasMessageContaining("catalog authority");
            var resolved = PaimonSnapshotCommitPolicy.appendMembership(head, schema, snapshot, io, budget);
            assertThat(resolved.receipts()).hasSize(expected).allMatch(r -> r.version().startsWith("old-"));
            assertThat(resolved.receipts().stream().filter(r -> r.uri().endsWith(".parquet"))).hasSize(2);
            assertThatThrownBy(() -> io.exists(path(owner, "events/missing"))).hasMessageContaining("No retained");
            assertThatThrownBy(() -> io.listStatus(path(owner, "events"))).isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> io.listFilesIterative(path(owner, ""), true)).isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> io.tryToWriteAtomic(path(owner, "events/x"), "x")).isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> io.newOutputStream(path(owner, "events/x"), false)).isInstanceOf(UnsupportedOperationException.class);
            assertThat(owner.store.heads).isZero();
            assertThat(owner.store.lists).isZero();
            assertThat(owner.store.createCalls).isZero();
            assertThat(owner.store.exactStats).isGreaterThanOrEqualTo(expected);
            assertThat(owner.store.ranges).isNotEmpty().allMatch(r -> r.startsWith("old-"));
            requireHistoricalDrain(io, owner, resolved.receipts().stream()
                    .filter(r -> r.uri().endsWith(".parquet")).findFirst().orElseThrow().uri());
        }
        assertThat(owner.closes).isEqualTo(1);
    }

    private static void requireHistoricalDrain(PaimonSharedObjectFileIO io, Owner owner, String parquet)
            throws Exception {
        // A real official Paimon SDK-produced Parquet file, whose current key
        // already contains different same-length bytes. Its retained reader
        // may finish; no new exact receipt or provider scope can be admitted.
        var path = new Path(parquet);
        try (var existing = io.newInputStream(path)) {
            assertThat(existing.readNBytes(4)).containsExactly((byte) 'P', (byte) 'A', (byte) 'R', (byte) '1');
            assertThatThrownBy(io::close).hasMessageContaining("active streams");
            int stats = owner.store.exactStats;
            assertThatThrownBy(() -> io.newInputStream(path)).hasMessageContaining("draining");
            assertThatThrownBy(() -> io.getFileStatus(path)).hasMessageContaining("draining");
            assertThat(owner.store.exactStats).isEqualTo(stats);
            existing.seek(0);
            assertThat(existing.readNBytes(4)).containsExactly((byte) 'P', (byte) 'A', (byte) 'R', (byte) '1');
            assertThat(owner.store.ranges).allMatch(range -> range.startsWith("old-"));
            assertThat(owner.closes).isZero();
        }
    }

    static PaimonSharedObjectFileIO stagedInput(org.apache.paimon.table.FileStoreTable table,
            org.apache.paimon.Snapshot snapshot, org.apache.paimon.fs.local.LocalFileIO local,
            PaimonSnapshotCommitPolicy.Head head, PaimonManifestClosure.Budget budget) throws IOException {
        var owner = new Owner(StorageType.S3, false);
        var objects = stagedObjects(table, snapshot, local, owner, head, budget);
        return PaimonSharedObjectFileIO.retained(path(owner, "").toString(), location(owner), owner,
                new PaimonRetainedObjects(head.scope(), objects));
    }

    /** Normal exact-version fixture for a locally SDK-authored COMPACT closure, not a real cloud provider. */
    static PaimonSharedObjectFileIO compactionInput(org.apache.paimon.table.FileStoreTable table,
            org.apache.paimon.Snapshot snapshot, org.apache.paimon.fs.local.LocalFileIO local,
            PaimonSnapshotCommitPolicy.Head head, PaimonManifestClosure.Budget budget) throws IOException {
        var selected = PaimonManifestClosure.inspectCompactionSelection(table, snapshot, local, budget, () -> {});
        return snapshotInput(table, head, selected);
    }

    static PaimonSharedObjectFileIO appendCompactedInput(org.apache.paimon.table.FileStoreTable table,
            org.apache.paimon.Snapshot snapshot, org.apache.paimon.fs.local.LocalFileIO local,
            PaimonSnapshotCommitPolicy.Head head, PaimonManifestClosure.Budget budget) throws IOException {
        var selected = PaimonManifestClosure.inspectAppendCompactedBase(table, snapshot, local, budget, () -> {});
        return snapshotInput(table, head, selected);
    }

    static PaimonSharedObjectFileIO snapshotInput(org.apache.paimon.table.FileStoreTable table,
            PaimonSnapshotCommitPolicy.Head head, PaimonManifestClosure.Selection selected) throws IOException {
        return snapshotInput(table, head, selected, (key, ordinal) -> "compacted-" + ordinal);
    }

    static PaimonSharedObjectFileIO snapshotInput(org.apache.paimon.table.FileStoreTable table,
            PaimonSnapshotCommitPolicy.Head head, PaimonManifestClosure.Selection selected,
            java.util.function.BiFunction<String, Integer, String> versionId) throws IOException {
        var owner = new Owner(StorageType.S3, false);
        var route = location(owner);
        var objects = new HashMap<String, PaimonRetainedObjects.Member>();
        for (var file : selected.objects()) {
            var localFile = java.nio.file.Path.of(file.uri());
            String key = "events/" + java.nio.file.Path.of(table.location().toString()).relativize(localFile);
            byte[] bytes = java.nio.file.Files.readAllBytes(localFile);
            String version = versionId.apply(key, objects.size());
            owner.store.replace(key, version, bytes);
            objects.put(path(owner, key).toString(), new PaimonRetainedObjects.Member(head.namespaceId(),
                    route.exactRevision(key, version, bytes.length),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes)));
        }
        return PaimonSharedObjectFileIO.retained(path(owner, "").toString(), route, owner,
                new PaimonRetainedObjects(head.scope(), objects));
    }

    private static Map<String, PaimonRetainedObjects.Member> stagedObjects(org.apache.paimon.table.FileStoreTable table,
            org.apache.paimon.Snapshot snapshot, org.apache.paimon.fs.local.LocalFileIO local, Owner owner,
            PaimonSnapshotCommitPolicy.Head head, PaimonManifestClosure.Budget budget) throws IOException {
        var location = location(owner);
        var selected = PaimonManifestClosure.inspectAppend(table, snapshot, local, budget);
        var source = new HashMap<String, PaimonRetainedObjects.Member>();
        while (selected.hasNext()) {
            var file = selected.next();
            var localFile = java.nio.file.Path.of(file.uri());
            String key = "events/" + java.nio.file.Path.of(table.location().toString()).relativize(localFile);
            byte[] old = java.nio.file.Files.readAllBytes(localFile);
            String v = "old-" + source.size();
            owner.store.replace(key, v, old);
            source.put(path(owner, key).toString(), new PaimonRetainedObjects.Member(head.namespaceId(),
                    location.exactRevision(key, v, old.length), org.pangrova.common.crypto.Sha256Digests.sha256Hex(old)));
            // Every current key now has different bytes but the same immutable object length.
            owner.store.replace(key, "new-" + source.size(), new byte[old.length]);
        }
        return source;
    }

    @Test
    void staleMisdirectedOrUnconfirmedHistoricalReceiptsCannotFallBackToCurrentKeys() throws Exception {
        var owner = new Owner(StorageType.OSS, false);
        var loc = location(owner);
        var scope = new org.pangrova.protocol.catalog.CatalogObjectMembership.Scope("pin", path(owner, "t").toString());
        owner.store.replace("t/data", "v1", new byte[]{9, 9, 9});
        var target = path(owner, "t/data");
        for (var receipt : List.of(loc.exactRevision("t/sibling", "v1", 3), loc.exactRevision("t/data", "v1", 4),
                loc.exactRevision("t/data", "expired", 3))) {
            var witness = new PaimonRetainedObjects.Member("pin", receipt, "a".repeat(64));
            var inventory = new PaimonRetainedObjects(scope, Map.of(target.toString(), witness));
            try (var io = PaimonSharedObjectFileIO.retained(path(owner, "").toString(), loc, owner, inventory)) {
                assertThatThrownBy(() -> io.newInputStream(target)).isInstanceOf(IOException.class);
            }
        }
        assertThat(owner.store.heads).isZero();
        assertThat(owner.store.lists).isZero();
        assertThat(owner.store.ranges).isEmpty();
        var wrong = new PaimonRetainedObjects.Member("other", loc.exactRevision("t/data", "v1", 3), "0".repeat(64));
        assertThatThrownBy(() -> new PaimonRetainedObjects(scope, Map.of(target.toString(), wrong)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    static ObjectLocation location(Owner owner) {
        var profile = new StorageProfile("metadata", owner.type, "bucket", "root",
                "https://storage.example", "region", Map.of("access-key-id", "fixture", "secret-access-key", "secret"),
                Map.of("path-style-access", "false"));
        return new ObjectLocation(profile, "root");
    }

    private PaimonSharedObjectFileIO fileIO(Owner owner, long limit) {
        return new PaimonSharedObjectFileIO(path(owner, "").toString(), location(owner),
                owner, staging.toAbsolutePath(), limit);
    }

    private static Path path(Owner owner, String relative) {
        return new Path((owner.type == StorageType.S3 ? "s3" : "oss") + "://bucket/root"
                + (relative.isEmpty() ? "" : "/" + relative));
    }

    static final class Owner implements ObjectStoreAccessorProvider {
        private final StorageType type;
        final Store store;
        private int closes;
        private boolean closeFailure;

        Owner(StorageType type, boolean conditional) {
            this.type = type;
            store = new Store(type, conditional);
        }

        Owner(StorageType type, Store existing) {
            this.type = type;
            store = existing;
        }

        @Override public StorageType storageType() { return type; }
        @Override public ObjectStoreAccessor accessor(StorageProfile profile) { return store; }
        int closes() { return closes; }
        @Override public void close() {
            closes++;
            if (closeFailure) throw new IllegalStateException("fixture retirement failure");
        }
    }

    static final class Store implements ObjectStoreAccessor {
        private final StorageType type;
        private final boolean conditional;
        final Map<String, FileStat> current = new HashMap<>();
        final Map<String, byte[]> versions = new HashMap<>();
        final Map<String, FileStat> receipts = new HashMap<>();
        private int exactStats;
        int lists;
        final List<String> ranges = new ArrayList<>();
        int heads;
        int createCalls;
        int reservedPuts;
        boolean exactReads = true;
        boolean reservedPutSupported = true;
        boolean losePutReply;
        private boolean failCloseOnce;
        private boolean useExactResponse;
        private boolean failAbort;
        private boolean failReadOnce;
        private int responseReads;
        private int responseCloses;
        private int responseAborts;

        private Store(StorageType type, boolean conditional) {
            this.type = type;
            this.conditional = conditional;
        }

        int exactStats() { return exactStats; }

        FileStat replace(String path, String version, byte[] bytes) {
            var stat = new FileStat(path, bytes.length, Instant.EPOCH, "etag", null, version, null, version);
            current.put(path, stat);
            versions.put(version, bytes.clone());
            receipts.put(version, stat);
            return stat;
        }

        @Override public ExactObjectRevision putReservedRevision(ObjectLocation location, String path,
                InputStream input, long size, String contentType) throws IOException {
            reservedPuts++;
            byte[] data = input.readAllBytes();
            assertThat(data.length).isEqualTo(size);
            String version = java.util.UUID.randomUUID().toString();
            replace(path, version, data);
            if (losePutReply) {
                losePutReply = false;
                throw new IOException("Lost provider PUT reply");
            }
            return location.exactRevision(path, version, size);
        }

        @Override public StorageType storageType() { return type; }
        @Override public FileStat head(ObjectLocation location, String path) {
            heads++;
            if (!current.containsKey(path)) {
                throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND, "missing");
            }
            return current.get(path);
        }
        @Override public InputStream openRange(ObjectLocation location, String path, long offset,
                long length, String expectedVersion) {
            throw new AssertionError("Mutable range path must not be used");
        }
        @Override public boolean supportsExactVersionReads() { return exactReads; }
        @Override public boolean supportsReservedPut(ObjectLocation location) {
            return reservedPutSupported && location.profile().type() == type;
        }
        @Override public ExactObjectRevision.Target requireReservedPutTarget(ObjectLocation location, String path,
                long size) {
            if (!supportsReservedPut(location)) throw new UnsupportedOperationException();
            return location.exactTarget(path, size);
        }
        @Override public FileStat statRevision(ObjectLocation location, ExactObjectRevision admitted) {
            String requested = location.requireRevisionPath(storageType(), admitted);
            exactStats++;
            FileStat prior = receipts.get(admitted.versionId());
            if (prior == null || !prior.path().equals(requested)) {
                throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND, "missing retained version");
            }
            return prior;
        }
        @Override public FileStat statReservedRevision(ObjectLocation location, ExactObjectRevision admitted) {
            return statRevision(location, admitted);
        }
        @Override public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision admitted,
                long offset, long length) {
            location.requireRevisionPath(storageType(), admitted);
            String version = admitted.versionId();
            ranges.add(version + ":" + offset + ":" + length);
            var body = new ByteArrayInputStream(
                    versions.get(version), Math.toIntExact(offset), Math.toIntExact(length)) {
                @Override public void close() throws IOException {
                    responseCloses++;
                    if (failCloseOnce) {
                        failCloseOnce = false;
                        throw new IOException("uncertain close");
                    }
                    super.close();
                }
            };
            if (!useExactResponse) return body;
            // Both real providers supply this exact shared wrapper. Only the transport action is simulated.
            var response = new FilterInputStream(body) {
                @Override public int read(byte[] buffer, int offset, int length) throws IOException {
                    if (failReadOnce) {
                        failReadOnce = false;
                        throw new IOException("ordinary read failure");
                    }
                    responseReads++;
                    return super.read(buffer, offset, length);
                }
            };
            return new ExactObjectReadStream(response, () -> {
                responseAborts++;
                if (failAbort) throw new IllegalStateException("uncertain abort");
            }, length);
        }
        @Override public boolean supportsExactConditionalCreate(ObjectLocation location) { return conditional; }
        @Override public Optional<FileStat> createIfAbsent(ObjectLocation location, String path, InputStream data,
                long size, String contentType) throws IOException {
            createCalls++;
            if (current.containsKey(path)) return Optional.empty();
            byte[] bytes = data.readAllBytes();
            if (bytes.length != size) throw new AssertionError("Invalid fixture input size");
            return Optional.of(replace(path, "created-" + createCalls, bytes));
        }
        @Override public FileStat put(ObjectLocation location, String path, InputStream data, long size,
                String contentType) { throw new AssertionError("Mutable PUT must never be used"); }
        @Override public MultipartUpload beginMultipart(ObjectLocation location, String path, String contentType) {
            throw new AssertionError("Multipart unqualified");
        }
        @Override public UploadedPart uploadPart(MultipartUpload upload, int partNumber, InputStream data, long size) {
            throw new AssertionError("Multipart unqualified");
        }
        @Override public FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts) {
            throw new AssertionError("Multipart unqualified");
        }
        @Override public void abortMultipart(MultipartUpload upload) { throw new AssertionError("Multipart unqualified"); }
        @Override public FileListing list(ObjectLocation location, String prefix, String token, int pageSize) {
            String directory = prefix.isEmpty() ? "" : prefix + "/";
            lists++;
            var result = current.values().stream().filter(stat -> stat.path().startsWith(directory))
                    .sorted(java.util.Comparator.comparing(FileStat::path)).toList();
            // A real provider may return an empty nonterminal page; caller must continue.
            if (token == null && !result.isEmpty()) return new FileListing(List.of(), "next");
            return new FileListing(result, null);
        }
        @Override public void delete(ObjectLocation location, String path, String expectedVersion) {
            throw new AssertionError("Unqualified physical deletion");
        }
    }
}
