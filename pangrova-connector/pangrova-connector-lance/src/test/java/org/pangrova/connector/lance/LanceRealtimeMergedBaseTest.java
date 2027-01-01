package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.enums.RealtimeCdcWriteQualification;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RetainedEventDataset;
import org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.HistoryPin;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.LanceSourceDefinitions;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.v2.GeneratedColumnSet;

import java.lang.reflect.Proxy;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Connector decisions over exact catalog replies. The catalog independently verifies the merge operation. */
class LanceRealtimeMergedBaseTest {
    private static final String SCOPE = Sha256Digests.sha256Hex("original provider");
    private final ConnectorSession session = LanceTestSessions.session("tenant");
    private final LanceCatalogStore.Snapshot initial = LanceRealtimeMergeTargetTest.selected(true, SCOPE);
    private final SourceTableState target = LanceMetadata.realtimeSuccessor(initial, initial.reference(), 7).target();
    private final LanceTableHandle merged = LanceCatalogStore.decode(target);
    private final SourceSnapshot original = new SourceSnapshot(target, reference("merge"));
    private SourceTableState current = target;
    private Optional<SourceSnapshot> proof = Optional.of(original);
    private Optional<AcceptedSourceClosure> closure = Optional.of(closure(1, SCOPE));
    private SourceSnapshot observed = original;
    private boolean available = true;
    private int observations;

    @Test
    void onlyTheVerifiedSuccessorStartsNewEventsAndBothGenerationsRetainTheirOwnManifest() {
        var metadata = metadata();
        assertThat(metadata.realtimeCdcWriteQualification(session, merged)).isEqualTo(RealtimeCdcWriteQualification.READY);
        var allocation = metadata.beginRealtimeCdcEvents(session, merged, authorization()).eventAllocation();
        assertThat(observations).isOne();
        assertThat(allocation.matchesAcceptedBase(original.reference())).isTrue();
        assertThat(allocation.eventStoreIncarnation()).isEqualTo("original-event-store");
        var latest = metadata.retainedRealtimeHistoryBase(session, merged).orElseThrow();
        assertThat(latest.selection().snapshotId()).hasValue(3);
        assertThat(latest.selection().statistics()).isEqualTo(TableStatistics.UNKNOWN);
        assertThat(latest.publication().membershipId()).isEqualTo(original.reference().membershipId());

        proof = Optional.empty();
        var previous = metadata.retainedRealtimeHistoryBase(session, merged.withTimeTravelSnapshot("2")).orElseThrow();
        assertThat(previous.selection().snapshotId()).hasValue(2);
        assertThat(previous.selection().handle()).isEqualTo(initial.table());
        assertThat(previous.publication().membershipId()).isEqualTo(initial.reference().membershipId());
        assertThat(observations).isOne();
    }

    @Test
    void onlyVerifiedCurrentTargetsCanWaitForWorkers() {
        var metadata = metadata();
        available = false;
        assertThat(metadata.realtimeCdcWriteQualification(session, merged))
                .isEqualTo(RealtimeCdcWriteQualification.RUNTIME_UNAVAILABLE);
        current = LanceCatalogStore.state(initial.table());
        assertThat(metadata.realtimeCdcWriteQualification(session, merged))
                .isEqualTo(RealtimeCdcWriteQualification.UNSUPPORTED_TARGET);
        current = target;
        proof = Optional.empty();
        assertThat(metadata.realtimeCdcWriteQualification(session, merged))
                .isEqualTo(RealtimeCdcWriteQualification.UNSUPPORTED_TARGET);
        available = true;
        assertThat(metadata.retainedRealtimeHistoryBase(session, merged)).isEmpty();
        assertThatThrownBy(() -> metadata.beginRealtimeCdcEvents(session, merged, authorization()))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(observations).isZero();
    }

    @Test
    void missingDataSubstitutedProviderAndSwappedSourceCannotAllocateOrExposeHistory() {
        var metadata = metadata();
        closure = Optional.empty();
        assertThatThrownBy(() -> metadata.beginRealtimeCdcEvents(session, merged, authorization()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("object closure");
        closure = Optional.of(closure(0, SCOPE));
        assertThatThrownBy(() -> metadata.retainedRealtimeHistoryBase(session, merged))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("single DATA");
        closure = Optional.of(closure(1, Sha256Digests.sha256Hex("different route")));
        assertThatThrownBy(() -> metadata.beginRealtimeCdcEvents(session, merged, authorization()))
                .isInstanceOf(IllegalArgumentException.class);
        closure = Optional.of(closure(1, SCOPE));
        proof = Optional.of(new SourceSnapshot(LanceCatalogStore.state(initial.table()), original.reference()));
        assertThatThrownBy(() -> metadata.realtimeCdcWriteQualification(session, merged))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("selected table");
        proof = Optional.of(original);
        observed = new SourceSnapshot(target, reference("other"));
        assertThatThrownBy(() -> metadata.retainedRealtimeHistoryBase(session, merged))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("merged publication");
        assertThat(observations).isZero();
    }

    @Test
    void historyReopensTheOriginalDatasetWithoutANameLookupAfterMerge() {
        var caller = new HistorySession();
        var dataset = new RetainedEventDataset("tenant", "lake", "ml", "orders", 7,
                Optional.of(Sha256Digests.sha256Hex("original Dataset manifest")));
        var source = new SourceSnapshot(LanceCatalogStore.state(initial.table()), initial.reference());
        var key = source.table().key();
        var loader = getClass().getClassLoader();
        var catalog = (ManagedSourceCatalog) Proxy.newProxyInstance(loader, new Class<?>[] {
                ManagedSourceCatalog.class, RealtimeEventHistoryAuthority.class}, (proxy, method, args) -> {
                    return switch (method.getName()) {
                        case "deployment" -> initial.reference().deployment();
                        case "historyBase" -> {
                            assertThat(args).containsExactly(caller, key, dataset);
                            assertThat(caller.active).isTrue();
                            observations++;
                            var selected = observed;
                            yield new RealtimeEventHistoryAuthority.AdmittedBase(selected, binding -> {
                                var base = selected.reference();
                                var name = selected.table().key().table();
                                var uri = base.datasetUri() + "/" + base.manifestRelativePath();
                                var revision = new ExactObjectRevision(StorageType.S3, SCOPE,
                                        URI.create(uri).getPath().substring(1), "held-version", base.manifestSize());
                                var receipt = new MetadataReceipt(uri, revision,
                                        java.util.HexFormat.of().formatHex(base.manifestSha256()));
                                var pin = new HistoryPin() {
                                    @Override public String queryId() { return caller.queryId(); }
                                    @Override public void verify(ConnectorQueryAuthority owner,
                                            ConnectorReadSelection selection, SelectedTableRead read) {
                                        if (owner != caller || selection != binding) throw new SecurityException();
                                    }
                                };
                                return new SelectedTableRead(base.tenant(), available ? caller.getUser() : "other",
                                        4, base.deployment(), new QualifiedTableName(base.deployment().catalog(),
                                                name.schema(), name.table()), binding.handle().tableIdentity().orElseThrow(),
                                        base.generation(), base.version(), base.membershipId(), receipt, Optional.of(pin));
                            });
                        }
                        default -> throw new AssertionError("Unexpected catalog call: " + method);
                    };
                });
        var metadata = metadata(catalog);
        var anonymous = LanceTestSessions.session("tenant", "events", "default");
        assertThatThrownBy(() -> metadata.retainedRealtimeHistoryBase(anonymous, key, dataset))
                .isInstanceOf(SecurityException.class);
        assertThat(observations).isZero();
        // The newer published v3 must not replace the v2 requested through the original Dataset.
        assertThatThrownBy(() -> metadata.retainedRealtimeHistoryBase(caller, key, dataset))
                .isInstanceOf(SecurityException.class);
        assertThat(caller.active).isFalse();
        observed = source;
        var result = metadata.retainedRealtimeHistoryBase(caller, key, dataset).orElseThrow();
        assertThat(result.publication()).isSameAs(initial.reference());
        assertThat(result.selection().statistics()).isEqualTo(TableStatistics.UNKNOWN);
        assertThat(result.selection().snapshotId()).hasValue(2);
        assertThat(caller.active).isFalse();
        assertThat(result.requireAdmission().principal()).isEqualTo(caller.getUser());
        available = false;
        assertThatThrownBy(() -> metadata.retainedRealtimeHistoryBase(caller, key, dataset))
                .isInstanceOf(SecurityException.class);
        assertThat(caller.active).isFalse();
        assertThat(observations).isEqualTo(3);
    }

    private static final class HistorySession implements ConnectorSession, ConnectorQueryAuthority {
        private boolean active;

        @Override public String getUser() { return "owner"; }
        @Override public Optional<String> getCatalog() { return Optional.of("events"); }
        @Override public Optional<String> getSchema() { return Optional.of("default"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
        @Override public String queryId() { return "history"; }
        @Override public boolean isClosed() { return false; }
        @Override public void requireDrained() { assertThat(active).isFalse(); }

        @Override
        public ConnectorQueryOperation enterOperation() {
            assertThat(active).isFalse();
            active = true;
            return () -> active = false;
        }
    }

    private LanceMetadata metadata() {
        var loader = getClass().getClassLoader();
        var catalog = (ManagedSourceCatalog) Proxy.newProxyInstance(loader, new Class<?>[] {ManagedSourceCatalog.class,
                LanceSourceDefinitions.RealtimeMergedBase.class, AcceptedSourceClosure.Lookup.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "deployment" -> original.reference().deployment();
                    case "load" -> Optional.of(current);
                    case "reopenRealtimeMergedBase" -> {
                        assertThat(LanceCatalogStore.decode((SourceTableState) args[0])).isEqualTo(merged);
                        yield proof;
                    }
                    case "acceptedExactClosure" -> closure;
                    case "snapshot" -> ((SourceTableState) args[0]).version() == 2
                            ? new SourceSnapshot(LanceCatalogStore.state(initial.table()), initial.reference()) : observed;
                    default -> throw new AssertionError("Unexpected catalog call: " + method);
                });
        return metadata(catalog);
    }

    private LanceMetadata metadata(ManagedSourceCatalog catalog) {
        var loader = getClass().getClassLoader();
        var control = (NativeDatasetControlPlane) Proxy.newProxyInstance(loader,
                new Class<?>[] {NativeDatasetControlPlane.class, RealtimeCdcPublicationControl.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "realtimeEventsQualified" -> available;
                    case "observeRealtimeEventStore" -> {
                        assertThat(args[1]).isSameAs(original.reference());
                        assertThat(args[2]).isEqualTo(authorization());
                        observations++;
                        yield "original-event-store";
                    }
                    case "scanPartitions" -> page((AcceptedSourceSnapshot) args[1]);
                    default -> throw new AssertionError("Unexpected Native call: " + method);
                });
        return new LanceMetadata("events", "s3://bucket/warehouse",
                () -> new LanceCatalogStore(catalog), Optional.of(control));
    }

    private NativeDatasetScanPage page(AcceptedSourceSnapshot reference) {
        var partitions = reference.version() == 2 ? List.<NativeDatasetScanPage.Partition>of()
                : List.of(new NativeDatasetScanPage.Partition(0, target.rows()));
        return new NativeDatasetScanPage(reference.version(), reference.manifestSha256(), target.schemaSha256(),
                new byte[]{1}, partitions.size(), partitions, OptionalLong.empty());
    }

    private AcceptedSourceSnapshot reference(String label) {
        String id = Sha256Digests.sha256Hex(label);
        return new AcceptedSourceSnapshot(initial.reference().deployment(), merged.tenantId(), target.tableId(),
                target.generation(), target.datasetUri(), target.version(), "_pangrova/prepared/" + id + ".manifest",
                new byte[32], target.schemaSha256(), 123L, "V2", id, 1, SCOPE);
    }

    private AcceptedSourceClosure closure(long data, String scope) {
        String uri = target.datasetUri() + "/" + original.reference().manifestRelativePath();
        var revision = new ExactObjectRevision(StorageType.S3, scope, URI.create(uri).getRawPath().substring(1),
                "manifest-version", original.reference().manifestSize());
        return new AcceptedSourceClosure(SourceRetentionIdentity.from(original.reference()),
                new CatalogObjectMembership.ExactReceipt(uri, revision, "0".repeat(64)),
                data, Sha256Digests.sha256Hex("single data"));
    }

    private WriteAuthorizationReceipt authorization() {
        var declaration = WriteDeclarationSnapshot.capture(new QualifiedTableName("events", "default", "events"),
                LanceReadSelection.declaration(merged),
                GeneratedColumnSet.newBuilder().setSchemaVersion(1).build().toByteArray(), false);
        return new WriteAuthorizationReceipt(new byte[]{1}, declaration);
    }
}
