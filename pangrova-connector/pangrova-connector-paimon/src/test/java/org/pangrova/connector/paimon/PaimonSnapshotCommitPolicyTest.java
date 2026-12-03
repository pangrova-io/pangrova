package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicy.membership;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicy.properties;
import static org.pangrova.connector.paimon.PaimonSnapshotCommitPolicy.requireApplicable;

class PaimonSnapshotCommitPolicyTest {
    static final String WRITE = Sha256Digests.sha256Hex("journaled-write");
    static final String SHA = Sha256Digests.sha256Hex("data");

    @Test
    void pinnedSdkCarriesExactSnapshotAndBootstrapBaseUuidForBothBackends() {
        for (String provider : List.of("s3", "oss")) {
            var head = head(provider);
            var members = verified(head, "provider-generation");
            var request = request(head, members, WRITE);
            String json = JsonSerdeUtil.toJson(request);
            assertThat(json).contains("tableId", "properties", "pangrova.snapshot-cas.v1.parent",
                    "uuid", "writerVersion", "operation");
            var decoded = JsonSerdeUtil.fromJson(json, CommitTableRequest.class);
            requireApplicable(head, claim(request), members, decoded);
            assertThat(decoded.getBaseSnapshotUuid()).isNull();
            assertThat(decoded.getSnapshot()).isEqualTo(request.getSnapshot());
            assertThat(decoded.getSnapshot().uuid()).isEqualTo(request.getSnapshot().uuid());
        }
    }

    @Test
    void sdkBaseUuidMustBeTheExactOriginalParentAndMarkPreservesSdkFields() {
        var empty = head("oss");
        var parent = snapshot(1, Map.of(), WRITE);
        var next = new PaimonSnapshotCommitPolicy.Head(empty.tableId(), empty.branch(), empty.tableRoot(),
                empty.namespaceId(), UUID.randomUUID(), parent.id());
        var sdk = snapshot(2, Map.of("ordinary", "yes"), WRITE);
        var marked = PaimonSnapshotCommitPolicy.mark(sdk, Map.of("pangrova.snapshot-cas.v1.parent", SHA));
        assertThat(PaimonSnapshotCommitPolicy.unmarked(marked)).isEqualTo(sdk);
        assertThat(marked.uuid()).isEqualTo(sdk.uuid());
        assertThat(marked.writerVersion()).isEqualTo(sdk.writerVersion());
        assertThat(marked.operation()).isEqualTo(Snapshot.Operation.WRITE);
        PaimonSnapshotCommitPolicy.requireSdkBase(next, parent.uuid(), parent.uuid(), sdk);
        assertThatThrownBy(() -> PaimonSnapshotCommitPolicy.requireSdkBase(next, parent.uuid(),
                snapshot(1, Map.of(), WRITE).uuid(), sdk)).hasMessageContaining("base UUID");
        assertThatThrownBy(() -> PaimonSnapshotCommitPolicy.requireSdkBase(next, parent.uuid(), null, sdk))
                .hasMessageContaining("base UUID");
    }

    @Test
    void rejectsRecreatedTableRollbackAbaBranchAndWrongJournalIdentity() {
        var head = head("oss");
        var members = verified(head, "v1");
        var request = request(head, members, WRITE);
        for (var changed : List.of(
                new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), head.branch(), head.tableRoot(),
                        head.namespaceId(), head.revision(), head.snapshotId()),
                new PaimonSnapshotCommitPolicy.Head(head.tableId(), "dev", head.tableRoot(),
                        head.namespaceId(), head.revision(), head.snapshotId()),
                new PaimonSnapshotCommitPolicy.Head(head.tableId(), head.branch(), head.tableRoot(),
                        head.namespaceId(), UUID.randomUUID(), head.snapshotId()),
                new PaimonSnapshotCommitPolicy.Head(head.tableId(), head.branch(), head.tableRoot(),
                        head.namespaceId(), head.revision(), 1))) {
            assertThatThrownBy(() -> requireApplicable(changed, claim(request), members, request))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> requireApplicable(head, new PaimonSnapshotCommitPolicy.Claim(SHA, SHA), members, request))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> requireApplicable(head, claim(request), verified(head, "replaced"), request))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> requireApplicable(head, claim(request), verified(head("s3"), "v1"), request))
                .isInstanceOf(IllegalArgumentException.class);
        var stripped = new CommitTableRequest(head.tableId().toString(), null, snapshot(1, Map.of(), WRITE), List.of());
        assertThatThrownBy(() -> requireApplicable(head, claim(request), members, stripped))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void requiresExactOrderedClosureNotMerelyACollectionOfReceipts() {
        var h = head("s3");
        var a = member(h, "a", "v1");
        var b = member(h, "b", "v2");
        var ab = List.of(a.uri(), b.uri());
        assertThatThrownBy(() -> membership(h, snapshot(1, Map.of(), WRITE), ab.iterator(), List.of(a).iterator()))
                .hasMessageContaining("Missing");
        assertThatThrownBy(() -> membership(h, snapshot(1, Map.of(), WRITE), List.of(a.uri()).iterator(), List.of(a, b).iterator()))
                .hasMessageContaining("Unselected");
        assertThatThrownBy(() -> membership(h, snapshot(1, Map.of(), WRITE), ab.iterator(), List.of(b, a).iterator()))
                .hasMessageContaining("does not match");
        assertThatThrownBy(() -> membership(h, snapshot(1, Map.of(), WRITE), List.of(a.uri(), a.uri()).iterator(), List.of(a, a).iterator()))
                .hasMessageContaining("unique ordered");
        assertThatThrownBy(() -> membership(h, snapshot(1, Map.of(), WRITE), List.of(b.uri(), a.uri()).iterator(), List.of(b, a).iterator()))
                .hasMessageContaining("unique ordered");
        assertThatThrownBy(() -> membership(h, snapshot(1, Map.of(), WRITE), List.of("oss://bucket/db/t/a").iterator(), List.of(a).iterator()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> member(h, "a", "null")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> member(h, "a", "\ud800")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void authenticatedPrepareBindsTheWholeSdkRequestIncludingPartitionStatistics() {
        var h = head("s3");
        var members = verified(h, "v1");
        var original = request(h, members, WRITE);
        var stats = new org.apache.paimon.partition.PartitionStatistics(Map.of("p", "q"), 1, 4, 1, 10, 1);
        var changed = new CommitTableRequest(h.tableId().toString(), original.getBaseSnapshotUuid(), original.getSnapshot(), List.of(stats));
        assertThatThrownBy(() -> requireApplicable(h, claim(original), members, changed))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsIncompleteSchemaAndManifestClosureAndWrongDeclaredSize() {
        var h = head("oss");
        var snapshot = snapshot(1, Map.of(), WRITE);
        var selected = objects(h, "v").stream().filter(m -> !m.uri().contains("/schema/")).toList();
        assertThatThrownBy(() -> membership(h, snapshot, selected.stream()
                .map(CatalogObjectMembership.Receipt::uri).iterator(), selected.iterator()))
                .hasMessageContaining("Missing snapshot metadata roots");
        var changed = objects(h, "v").stream().map(m -> m.uri().endsWith("manifest-base")
                ? new CatalogObjectMembership.Receipt(h.namespaceId(), m.uri(), m.version(), 5, m.sha256()) : m)
                .toList();
        assertThatThrownBy(() -> membership(h, snapshot, changed.stream()
                .map(CatalogObjectMembership.Receipt::uri).iterator(), changed.iterator()))
                .hasMessageContaining("does not match");
    }

    @Test
    void formatDataLengthsCannotBeReplacedByProviderAcknowledgments() {
        var head = head("oss");
        var all = objects(head, "rev");
        var selected = all.stream().map(x -> new CatalogObjectMembership.Required(x.uri(),
                x.uri().endsWith("/data") ? x.bytes() + 1 : x.bytes())).iterator();
        assertThatThrownBy(() -> PaimonSnapshotCommitPolicy.verifySelection(head, snapshot(1, Map.of(), WRITE),
                selected, all.iterator())).hasMessageContaining("does not match");
    }

    static PaimonSnapshotCommitPolicy.Claim claim(CommitTableRequest request) {
        return new PaimonSnapshotCommitPolicy.Claim(request.getSnapshot().commitUser(),
                PaimonSnapshotCommitPolicy.requestDigest(request));
    }

    static PaimonSnapshotCommitPolicy.Head head(String provider) {
        return new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", provider + "://bucket/db/t",
                "immutable-route-id", UUID.randomUUID(), 0);
    }

    static CatalogObjectMembership.Receipt member(PaimonSnapshotCommitPolicy.Head h, String name, String version) {
        return new CatalogObjectMembership.Receipt(h.namespaceId(), h.tableRoot() + "/" + name, version, 4, SHA);
    }

    static PaimonSnapshotCommitPolicy.Membership verified(PaimonSnapshotCommitPolicy.Head head, String version) {
        var objects = objects(head, version);
        return membership(head, snapshot(1, Map.of(), WRITE),
                objects.stream().map(CatalogObjectMembership.Receipt::uri).iterator(), objects.iterator());
    }

    static List<CatalogObjectMembership.Receipt> objects(PaimonSnapshotCommitPolicy.Head head, String version) {
        return List.of(member(head, "data", version), member(head, "manifest/manifest-base", "mb"),
                member(head, "manifest/manifest-delta", "md"), member(head, "schema/schema-0", "s0"));
    }

    static CommitTableRequest request(PaimonSnapshotCommitPolicy.Head h, PaimonSnapshotCommitPolicy.Membership m,
            String write) {
        return new CommitTableRequest(h.tableId().toString(), null, snapshot(h.snapshotId() + 1, properties(h, m), write),
                List.of());
    }

    private static Snapshot snapshot(long id, Map<String, String> props, String write) {
        return new Snapshot(id, 0, "manifest-base", 4L, "manifest-delta", 4L, null, null, null,
                write, "2.1.1-fixture", 1, Snapshot.CommitKind.APPEND, 100, 1, 1, null, null, null, props, null,
                Snapshot.Operation.WRITE);
    }
}
