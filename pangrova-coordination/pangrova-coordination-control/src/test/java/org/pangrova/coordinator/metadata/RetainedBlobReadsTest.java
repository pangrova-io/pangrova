package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.coordinator.exception.RetainedBlobAbsentException;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobPage;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedBlobReadsTest {
    @Test
    void retainedWindowUsesOneExactQueryPinBeforeWorkerAndReleasesItAfterJoin() {
        var fixture = new Fixture(false);
        assertThat(fixture.read()).contains(new BlobPage(5, ByteString.copyFromUtf8("ab")));
        assertThat(fixture.calls).containsExactly("pinRetainedSnapshot", "worker", "unpinRetainedSnapshot");
    }

    @Test
    void originalDirectLegacyS3StillUsesOneOrdinaryPinAndReleasesAfterJoin() {
        var fixture = new Fixture(false);
        assertThat(fixture.read(true)).contains(new BlobPage(5, ByteString.copyFromUtf8("ab")));
        assertThat(fixture.calls).containsExactly("profile", "pinRetainedSnapshot", "worker", "unpinRetainedSnapshot");
    }

    @Test
    void pendingWorkerOutcomeKeepsOriginalPinUntilIndependentDrain() {
        var fixture = new Fixture(true);
        assertThatThrownBy(fixture::read).isInstanceOf(IllegalStateException.class)
                .hasMessage("Worker response pending");
        assertThat(fixture.calls).containsExactly("pinRetainedSnapshot", "worker");
    }

    @Test
    void rowOutsideThePinnedVersionReleasesThePinWithoutWaitingForWorkerDrain() {
        var fixture = new Fixture(new RetainedBlobAbsentException(), Optional.empty());
        assertThatThrownBy(fixture::read).isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unknown stable Blob row");
        assertThat(fixture.calls).containsExactly("pinRetainedSnapshot", "worker", "unpinRetainedSnapshot");
    }

    @Test
    void unknownFailureDuringWorkerReadDoesNotReleaseThePinnedVersion() {
        var fixture = new Fixture(new IllegalArgumentException("Worker rejected request"), Optional.empty());
        assertThatThrownBy(fixture::read).hasMessage("Worker rejected request");
        assertThat(fixture.calls).containsExactly("pinRetainedSnapshot", "worker");
    }

    @Test
    void qualifiedDatasetPassesTheAdmittedIncarnationToTheOriginalReadPort() {
        var target = new RetainedReadWorker("worker", "domain", "process", "c".repeat(64));
        var fixture = new Fixture(false, Optional.of(target));
        assertThat(fixture.read()).contains(new BlobPage(5, ByteString.copyFromUtf8("ab")));
        assertThat(fixture.calls).containsExactly("pinRetainedSnapshot", "worker", "unpinRetainedSnapshot");
    }

    @Test
    void joinedNullBlobIsNotAnUnconfirmedReadAndReleasesOnlyItsOwnHold() {
        var released = new ArrayList<String>();
        assertThat(RetainedBlobReads.joinedWindow(Optional::empty, () -> released.add("window"))).isEmpty();
        assertThat(released).containsExactly("window");
    }

    @Test
    void rowAbsentRemainsThePrimaryFailureIfItsProvenUnusedHoldCannotBeReleased() {
        var releaseFailure = new IllegalStateException("hold cleanup not confirmed");
        assertThatThrownBy(() -> RetainedBlobReads.joinedWindow(() -> {
            throw new RetainedBlobAbsentException();
        }, () -> {
            throw releaseFailure;
        })).isExactlyInstanceOf(IllegalArgumentException.class).hasMessage("Unknown stable Blob row")
                .satisfies(failure -> assertThat(failure.getSuppressed()).containsExactly(releaseFailure));
    }

    @Test
    void emptyCellAndExactEofBothRejoinTheWorkerCarrier() {
        var calls = new ArrayList<Long>();
        RetainedBlobTransfer.RangeReader read = (offset, length) -> {
            calls.add(offset);
            assertThat(length).isZero();
            return org.pangrova.protocol.v2.LanceBlobReadResult.newBuilder().setSdkJoined(true)
                    .setBlobSize(offset).setRangeOffset(offset).setEof(true).build();
        };
        for (long size : List.of(0L, 5L)) {
            var window = new BlobWindow("blob", 4, size, 0);
            var result = RetainedBlobReads.readPlannedWindow(size, window, read);
            assertThat(result).isEqualTo(new BlobPage(size, ByteString.EMPTY));
            window.requireJoined(Optional.of(result));
        }
        assertThat(calls).containsExactly(0L, 5L);
    }

    @Test
    void interiorZeroLengthAndInvalidRangeDoNotReadTheCarrier() {
        RetainedBlobTransfer.RangeReader read = (offset, length) -> {
            throw new AssertionError("Expected descriptor-only result");
        };
        var inside = new BlobWindow("blob", 4, 1, 0);
        inside.requireJoined(Optional.of(RetainedBlobReads.readPlannedWindow(5, inside, read)));
        var invalid = new BlobWindow("blob", 4, 4, 2);
        var descriptorOnly = RetainedBlobReads.readPlannedWindow(5, invalid, read);
        assertThatThrownBy(() -> invalid.requireJoined(Optional.of(descriptorOnly)))
                .hasMessage("Requested range exceeds the selected Blob");
    }

    private static final class Fixture {
        private final List<String> calls = new ArrayList<>();
        private final RuntimeException workerFailure;
        private final Optional<RetainedReadWorker> admittedWorker;

        private Fixture(boolean workerPending) {
            this(workerPending, Optional.empty());
        }

        private Fixture(boolean workerPending, Optional<RetainedReadWorker> admittedWorker) {
            this(workerPending ? new IllegalStateException("Worker response pending") : null, admittedWorker);
        }

        private Fixture(RuntimeException workerFailure, Optional<RetainedReadWorker> admittedWorker) {
            this.workerFailure = workerFailure;
            this.admittedWorker = admittedWorker;
        }

        private Optional<BlobPage> read() { return read(false); }

        private Optional<BlobPage> read(boolean direct) {
            String query = UUID.randomUUID().toString();
            var owner = SnapshotPinOwner.forBlobRead(query);
            var accepted = selectedSnapshot();
            var identity = new TableIdentity("lance", accepted.tableId(), accepted.datasetUri(), "0".repeat(64));
            var window = new BlobWindow("blob", 4, 1, 2);
            var pinProvider = stub(SnapshotPinProvider.class, (self, method, args) -> {
                assertThat(method.getName()).isIn("pinRetainedSnapshot", "unpinRetainedSnapshot");
                assertThat(args).containsExactly("lake", "raw", "media", "7", owner, identity);
                calls.add(method.getName());
                return null;
            });
            var metadata = stub(ConnectorMetadata.class, (self, method, args) -> {
                assertThat(method.getName()).isEqualTo("getRetainedSnapshotPinProvider");
                return Optional.of(pinProvider);
            });
            var authority = stub(ConnectorQueryAuthority.class, (self, method, args) -> {
                assertThat(method.getName()).isEqualTo("queryId");
                return query;
            });
            var session = stub(ConnectorSession.class, (self, method, args) -> {
                assertThat(method.getName()).isEqualTo("getQueryAuthority");
                return Optional.of(authority);
            });
            var target = new SourceTableKey("tenant", new SchemaTableName("raw", "media"));
            var port = stub(NativeDatasetReadReceiptPort.class, (self, method, args) -> {
                if ("originalRetainedBlobProfile".equals(method.getName())) {
                    assertThat(args[0]).isSameAs(session);
                    assertThat(java.util.Arrays.copyOfRange(args, 1, args.length))
                            .containsExactly(target, accepted, identity);
                    calls.add("profile");
                    return org.pangrova.protocol.catalog.AcceptedSourceClosure.Profile.LEGACY;
                }
                assertThat(method.getName()).isEqualTo("readBlobWindow");
                assertThat(args[0]).isSameAs(session);
                assertThat(java.util.Arrays.copyOfRange(args, 1, args.length))
                        .containsExactly(target, owner, accepted, window, admittedWorker);
                calls.add("worker");
                if (workerFailure != null) throw workerFailure;
                return Optional.of(new BlobPage(5, ByteString.copyFromUtf8("ab")));
            });
            var name = new QualifiedTableName("lake", "raw", "media");
            return direct ? RetainedBlobReads.readOriginalSelected(port, metadata, session, name, target,
                    accepted, window, identity, false) : RetainedBlobReads.readPinnedS3(port, metadata, session,
                    name, target, accepted, window, identity, admittedWorker);
        }
    }

    private static AcceptedSourceSnapshot selectedSnapshot() {
        String membership = "a".repeat(64);
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 1), "tenant", "table", 1,
                "s3://bucket/managed/media.lance", 7, "_pangrova/prepared/" + membership + ".manifest", new byte[32],
                new byte[32], 32, "V2", membership, 1, "b".repeat(64));
    }

    private static <T> T stub(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
