package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.fs.Path;
import org.apache.paimon.utils.SnapshotManager;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.table.Instant;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.SnapshotLoader;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Root;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

/**
 * Writer-only latest view of an already authorized original append parent, not a table history API. The SDK
 * silently falls back to the filesystem when its SnapshotLoader throws UnsupportedOperationException. Neither
 * absence nor denial may cause that fallback. Serialized state contains no pool, credential or provider client.
 */
final class PaimonOriginalAppendParent implements SnapshotLoader {
    private static final long serialVersionUID = 1L;
    private final String wire;
    private final String namespace;
    private final String tableRoot;
    private final java.util.UUID tableUuid;
    private final String tenant;
    private final String catalogName;
    private final String catalogIncarnation;
    private final long catalogRevision;
    private final String database;
    private final String table;
    private final long schemaId;
    private final String schemaFingerprint;
    private final java.util.UUID revision;
    private final long id;
    private final long committedAt;
    private final long count;
    private final String membership;
    private final PaimonAcceptedRequestKind kind;
    private final boolean compactHistory;

    private PaimonOriginalAppendParent(PaimonSnapshotCommitPolicy.Head planned, String wire,
            Root root, PaimonRetainedPublication accepted, long committedAt, PaimonAcceptedRequestKind kind,
            boolean compactHistory) {
        this.wire = wire;
        this.kind = kind;
        this.compactHistory = compactHistory;
        namespace = planned.namespaceId();
        tableRoot = planned.tableRoot();
        tableUuid = planned.tableId();
        tenant = root.tenant();
        catalogName = root.deployment().catalog();
        catalogIncarnation = root.deployment().incarnation();
        catalogRevision = root.deployment().revision();
        database = root.schema();
        table = root.table();
        schemaId = root.schemaId();
        schemaFingerprint = root.schemaFingerprint();
        revision = planned.revision();
        id = planned.snapshotId();
        this.committedAt = committedAt;
        count = accepted == null ? 0 : accepted.memberCount();
        membership = accepted == null ? null : accepted.membershipSha256();
    }

    /** The owning service supplies the original execution-gated DB result, never caller-provided REST bytes. */
    static PaimonOriginalAppendParent from(PaimonSnapshotCommitPolicy.Head planned, Root expected,
            String schemaFingerprint, Optional<PaimonAcceptedRequest> known) {
        Objects.requireNonNull(known);
        if (!"main".equals(planned.branch()) || !planned.tableId().equals(expected.tableUuid())
                || !planned.scope().equals(expected.scope()) || !expected.branch().equals(planned.branch())
                || !Sha256Digests.equalSha256(expected.schemaFingerprint(), schemaFingerprint)) {
            throw new IllegalArgumentException("Paimon append head differs from its original catalog root");
        }
        if (planned.snapshotId() == 0 && known.isEmpty()) {
            return new PaimonOriginalAppendParent(planned, null, expected, null, 0,
                    PaimonAcceptedRequestKind.APPEND, false);
        }
        var receipt = known.orElseThrow(() -> new IllegalArgumentException("Missing nonempty Paimon original parent"));
        var accepted = receipt.accepted();
        if (!expected.equals(accepted.root()) || planned.snapshotId() != accepted.snapshot()
                || !planned.revision().equals(accepted.revision())) {
            throw new IllegalArgumentException("Paimon accepted reference is not the originally planned parent");
        }
        String json = new String(receipt.original().requestWire(), StandardCharsets.UTF_8);
        var request = decode(json);
        if (!matchesSnapshot(planned, accepted, request, receipt.kind()) || !PaimonSnapshotCommitPolicy.attests(
                PaimonSnapshotCommitPolicy.originalParent(receipt.original()), receipt.original(),
                request.getSnapshot())) {
            throw new IllegalArgumentException("Paimon SDK parent disagrees with the exact accepted catalog decision");
        }
        boolean markedHistory = PaimonSnapshotCommitPolicy.markedCompactionHistory(request.getSnapshot());
        return new PaimonOriginalAppendParent(planned, json, expected, accepted,
                request.getSnapshot().timeMillis(), receipt.kind(),
                receipt.kind() == PaimonAcceptedRequestKind.COMPACT || markedHistory);
    }

    private static boolean matchesSnapshot(PaimonSnapshotCommitPolicy.Head planned, PaimonRetainedPublication accepted,
            CommitTableRequest request, PaimonAcceptedRequestKind kind) {
        var snapshot = request.getSnapshot();
        if (snapshot == null) return false;
        PaimonSnapshotCommitPolicy.requireAcceptedSdkIdentity(snapshot, kind);
        return planned.tableId().toString().equals(request.getTableId())
                && Sha256Digests.equalSha256(PaimonSnapshotCommitPolicy.requestDigest(request),
                        accepted.requestSha256())
                && snapshot.id() == planned.snapshotId()
                && snapshot.schemaId() == accepted.root().schemaId()
                && accepted.fingerprint().equals(snapshot.commitUser());
    }

    private static CommitTableRequest decode(String json) {
        return JsonSerdeUtil.fromJson(json, CommitTableRequest.class);
    }

    boolean requirePlan(org.pangrova.protocol.catalog.PaimonStagedObject.Plan plan) {
        if (!tableUuid.equals(plan.root().tableUuid()) || !revision.equals(plan.parentRevision())
                || id != plan.parentSnapshot() || !namespace.equals(plan.root().scope().namespaceId())
                || !tableRoot.equals(plan.root().scope().tableRoot()) || !sameDeclaration(plan.root())) {
            throw new IllegalArgumentException("Paimon staging differs from its original accepted parent");
        }
        return id != 0;
    }

    private boolean sameDeclaration(Root root) {
        return tenant.equals(root.tenant()) && catalogName.equals(root.deployment().catalog())
                && catalogIncarnation.equals(root.deployment().incarnation())
                && catalogRevision == root.deployment().revision()
                && database.equals(root.schema()) && table.equals(root.table())
                && schemaId == root.schemaId() && schemaFingerprint.equals(root.schemaFingerprint());
    }

    /** Bind the SDK's path-based reader to precisely the same catalog evidence and storage deployment. */
    PaimonCatalogSnapshotFile history(PaimonRetainedObjects retained, ObjectLocation location, String warehouse)
            throws IOException {
        if (wire == null) throw new IOException("An empty Paimon parent has no historical snapshot file");
        var scope = new CatalogObjectMembership.Scope(namespace, tableRoot);
        retained.requirePublication(scope, count, membership, location, warehouse);
        var paths = new SnapshotManager(null, new Path(tableRoot), "main", null, null);
        var json = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.readTree(wire).required("snapshot");
        byte[] payload = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.writeValueAsBytes(json);
        return new PaimonCatalogSnapshotFile(paths.snapshotPath(id), paths.snapshotDirectory(),
                tableRoot, payload, committedAt);
    }

    /** The SDK's actual base UUID (not our catalog revision); absence is allowed only for the empty head. */
    String snapshotUuid() {
        return wire == null ? null : PaimonSnapshotCommitPolicy.requireAcceptedSdkIdentity(
                decode(wire).getSnapshot(), kind);
    }

    boolean compactionHistory() { return compactHistory; }

    @Override public Optional<Snapshot> load() throws IOException {
        if (wire == null) return Optional.empty();
        try {
            // A caller must not mutate an SDK map returned by a previous load to change the original parent.
            return Optional.of(decode(wire).getSnapshot());
        } catch (RuntimeException invalid) {
            throw new IOException("Cannot decode original Paimon parent; filesystem fallback is forbidden", invalid);
        }
    }

    @Override public SnapshotLoader copyWithBranch(String branch) {
        if (!"main".equals(branch)) throw new IllegalArgumentException("Paimon append parent cannot switch branches");
        return this;
    }

    @Override public void rollback(Instant instant) throws IOException {
        throw new IOException("Append plan cannot roll back its catalog parent");
    }
}
