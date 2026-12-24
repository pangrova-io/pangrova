package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobPage;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedBlobProfileRoutingTest {
    @Test
    void typedWindowUsesOnlyTheExplicitOriginalExtentPortWithoutSecondPin() {
        for (String scheme : List.of("s3", "oss")) {
            var fixture = new ProfileRoute(scheme, AcceptedSourceClosure.Profile.EXTENT_PACK, false);
            assertThat(fixture.read()).contains(new BlobPage(5, ByteString.copyFromUtf8("ab")));
            assertThat(fixture.calls).containsExactly("retainedBlobProfile",
                    "retainedExtentDeclarationWorker", "readRetainedExtentBlobWindow");
        }
    }

    @Test
    void typedFailureNeverFallsBackToLegacyOrAcquiresOtherPin() {
        var fixture = new ProfileRoute("s3", AcceptedSourceClosure.Profile.EXTENT_PACK, true);
        assertThatThrownBy(fixture::read).hasMessage("Original signed extent Worker unavailable");
        assertThat(fixture.calls).containsExactly("retainedBlobProfile",
                    "retainedExtentDeclarationWorker", "readRetainedExtentBlobWindow");
    }

    @Test
    void independentlySelectedProviderWorkerCannotBeReplacedByAnotherExtentWorker() {
        var fixture = new ProfileRoute("s3", AcceptedSourceClosure.Profile.EXTENT_PACK, false);
        fixture.foreignWorker = true;
        assertThatThrownBy(fixture::read).hasMessage("Original signed extent and provider Worker differ");
        assertThat(fixture.calls).containsExactly("retainedBlobProfile", "retainedExtentDeclarationWorker");
    }

    @Test
    void originalLegacyOssWindowStillUsesItsExistingProviderPort() {
        var fixture = new ProfileRoute("oss", AcceptedSourceClosure.Profile.LEGACY, false);
        assertThat(fixture.read()).contains(new BlobPage(5, ByteString.copyFromUtf8("ab")));
        assertThat(fixture.calls).containsExactly("retainedBlobProfile", "readPublicOssBlobWindow");
    }

    @Test
    void absentProfileCannotBecomeAnOrdinaryOrTypedReader() {
        var fixture = new ProfileRoute("s3", null, false);
        assertThatThrownBy(fixture::read).hasMessage("Exact retained profile unavailable");
        assertThat(fixture.calls).containsExactly("retainedBlobProfile");
    }

    @Test
    void typedDirectResultUsesTheSameHeldOwnerAndNeverFallsBackWhenWorkerIsUnqualified() {
        for (String scheme : List.of("s3", "oss")) {
            var fixture = new ProfileRoute(scheme, AcceptedSourceClosure.Profile.EXTENT_PACK, true);
            assertThatThrownBy(fixture::plan).hasMessage("Original signed extent Worker unavailable");
            assertThat(fixture.calls).containsExactly("retainedBlobProfile",
                    "retainedExtentDeclarationWorker", "planRetainedExtentBlobResult");
        }
    }

    @Test
    void directTypedReadsRequireOriginalDeclarationAndNeverUseLegacyProviderOrGenericPin() {
        for (String scheme : List.of("s3", "oss")) {
            var typed = new ProfileRoute(scheme, AcceptedSourceClosure.Profile.EXTENT_PACK, false);
            assertThat(typed.direct(true)).contains(new BlobPage(5, ByteString.copyFromUtf8("ab")));
            assertThat(typed.calls).containsExactly("originalRetainedBlobProfile", "readOriginalExtentBlobWindow");
            var missing = new ProfileRoute(scheme, AcceptedSourceClosure.Profile.EXTENT_PACK, false);
            assertThatThrownBy(() -> missing.direct(false)).hasMessageContaining("original source declaration");
            assertThat(missing.calls).containsExactly("originalRetainedBlobProfile");
        }
        var legacy = new ProfileRoute("oss", AcceptedSourceClosure.Profile.LEGACY, false);
        assertThat(legacy.direct(true)).contains(new BlobPage(5, ByteString.copyFromUtf8("ab")));
        assertThat(legacy.calls).containsExactly("originalRetainedBlobProfile", "readOriginalBlobWindow");
    }

    private static final class ProfileRoute {
        private final List<String> calls = new ArrayList<>();
        private final AcceptedSourceClosure.Profile profile;
        private final boolean unavailable;
        private boolean foreignWorker;
        private final AcceptedSourceSnapshot snapshot;
        private final TableIdentity identity;
        private final SnapshotPinOwner held = SnapshotPinOwner.forTrainingDataset("f".repeat(64));
        private final ConnectorMetadata metadata = stub(ConnectorMetadata.class, (self, method, args) -> {
            throw new AssertionError("The typed/OSS route must never acquire a generic connector pin");
        });
        private final ConnectorSession session = stub(ConnectorSession.class, (self, method, args) -> {
            throw new AssertionError("The original port validates the current session");
        });
        private final QualifiedTableName name = new QualifiedTableName("lake", "raw", "media");
        private final SourceTableKey key = new SourceTableKey("tenant", new SchemaTableName("raw", "media"));
        private final BlobWindow window = new BlobWindow("blob", 4, 1, 2);
        private final RetainedReadWorker worker = new RetainedReadWorker("worker", "domain", "process", "c".repeat(64));
        private final ByteString manifest = ByteString.copyFrom(new byte[32]);

        private ProfileRoute(String scheme, AcceptedSourceClosure.Profile profile, boolean unavailable) {
            this.profile = profile;
            this.unavailable = unavailable;
            String membership = "a".repeat(64);
            snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 1),
                    "tenant", "table", 1, scheme + "://bucket/managed/media.lance", 7,
                    "_pangrova/prepared/" + membership + ".manifest", new byte[32], new byte[32],
                    32, "V2", membership, 1, "b".repeat(64));
            identity = new TableIdentity("lance", snapshot.tableId(), snapshot.datasetUri(), "0".repeat(64));
        }

        private NativeDatasetReadReceiptPort port() {
            return stub(NativeDatasetReadReceiptPort.class, (self, method, args) -> {
                calls.add(method.getName());
                assertThat(args[0]).isSameAs(session);
                switch (method.getName()) {
                    case "originalRetainedBlobProfile" -> {
                        assertThat(java.util.Arrays.copyOfRange(args, 1, args.length))
                                .containsExactly(key, snapshot, identity);
                        if (profile == null) throw new IllegalStateException("Exact retained profile unavailable");
                        return profile;
                    }
                    case "readOriginalExtentBlobWindow", "readOriginalBlobWindow" -> {
                        assertThat(java.util.Arrays.copyOfRange(args, 1, args.length))
                                .containsExactly(key, snapshot, window, identity);
                    }
                    case "retainedBlobProfile" -> {
                        assertThat(java.util.Arrays.copyOfRange(args, 1, args.length))
                                .containsExactly(key, snapshot, identity, held);
                        if (profile == null) throw new IllegalStateException("Exact retained profile unavailable");
                        return profile;
                    }
                    case "retainedExtentDeclarationWorker" -> {
                        assertThat(java.util.Arrays.copyOfRange(args, 1, args.length))
                                .containsExactly(key, snapshot, identity, Optional.of(worker));
                        return Optional.of(foreignWorker
                                ? new RetainedReadWorker("different", "domain", "process", "c".repeat(64)) : worker);
                    }
                    case "readRetainedExtentBlobWindow" -> {
                        assertThat(java.util.Arrays.copyOfRange(args, 1, args.length))
                                .containsExactly(key, snapshot, window, identity, worker, held);
                    }
                    case "planRetainedExtentBlobResult" -> {
                        assertThat(java.util.Arrays.copyOfRange(args, 1, args.length))
                                .containsExactly(key, snapshot, window, identity, worker, manifest, held);
                    }
                    case "readPublicOssBlobWindow" -> {
                        assertThat(java.util.Arrays.copyOfRange(args, 1, args.length))
                                .containsExactly(key, snapshot, window, identity, worker);
                    }
                    default -> throw new AssertionError("Unexpected retained profile route: " + method.getName());
                }
                if (unavailable) throw new IllegalStateException("Original signed extent Worker unavailable");
                return Optional.of(new BlobPage(5, ByteString.copyFromUtf8("ab")));
            });
        }

        private Optional<BlobPage> direct(boolean originalDefinition) {
            return RetainedBlobReads.readOriginalSelected(port(), metadata, session, name, key, snapshot, window,
                    identity, originalDefinition);
        }

        private Optional<BlobPage> read() {
            return RetainedBlobReads.readHeldDataset(port(), metadata, session, name, key, snapshot, window, identity,
                    worker, held);
        }

        private org.pangrova.protocol.v2.RetainedBlobReadDetail plan() {
            return RetainedBlobReads.planHeldDataset(port(), metadata, session, name, key, snapshot, window, identity,
                    worker, manifest, held);
        }
    }

    private static <T> T stub(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
