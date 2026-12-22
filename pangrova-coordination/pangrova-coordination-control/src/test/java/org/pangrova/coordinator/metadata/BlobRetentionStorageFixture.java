package org.pangrova.coordinator.metadata;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.catalog.LanceBlobRetention;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Storage-only E2 harness. The ledger is local, all provider IO uses the production implementation. */
public final class BlobRetentionStorageFixture implements LanceBlobRetention.Ledger {
    public static final String PREFIX = "warehouse/retention-probe/";
    private static final String ROOT = "s3://fixture-bucket/warehouse/retention-probe";
    private final OrdinaryPublicationStorage storage = new OrdinaryPublicationStorage(reference -> {
        throw new AssertionError("Test catalog uses literal fixture credentials");
    });
    private final CatalogDescriptor catalog;
    private final SourceSnapshot current;
    private final LanceBlobRetention.Claim roster;
    private final UUID tableId = UUID.randomUUID();
    private boolean pinned = true;
    private boolean retired;
    private long epoch;
    private List<ExactObjectReclaimEvidence> absence = List.of();

    public record ObjectReceipt(String path, String version, String original) {}

    public BlobRetentionStorageFixture(URI endpoint, List<ObjectReceipt> receipts) {
        String host = endpoint.toString();
        catalog = new CatalogDescriptor("probe", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://fixture-bucket/warehouse", "native.storage.s3.endpoint", host,
                        "native.storage.s3.region", "us-east-1", "native.storage.s3.path-style-access", "true",
                        "native.storage.s3.tls-enabled", "false", "native.storage.s3.access-key", "minioadmin",
                        "native.storage.s3.secret-key", "minioadmin"), "", Set.of("tenant"));
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3, ROOT,
                host, "us-east-1", Map.of("access-key-id", "minioadmin", "secret-access-key", "minioadmin"),
                Map.of("path-style-access", "true"));
        var deployment = new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision());
        var key = new SourceTableKey("tenant", new SchemaTableName("default", "retention_probe"));
        var table = new SourceTableState(key, "probe", ROOT, 1, 3, 2, 2, new byte[32], new byte[]{1});
        var membership = "cf".repeat(32);
        var source = new AcceptedSourceSnapshot(deployment, key.tenant(), table.tableId(), table.generation(), ROOT,
                table.version(), "_pangrova/prepared/" + membership + ".manifest", new byte[32],
                table.schemaSha256(), 1, "V2", membership, 1, location.revisionScopeSha256());
        current = new SourceSnapshot(table, source);
        roster = new LanceBlobRetention.Claim("ab".repeat(32), receipts.stream().map(receipt -> {
            var bytes = receipt.original().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            return new LanceBlobRetention.Member(receipt.path(),
                    location.exactRevision(receipt.path(), receipt.version(), bytes.length),
                    Sha256Digests.sha256Hex(bytes));
        }).toList());
    }

    public void releasePin() { pinned = false; }
    public List<ExactObjectReclaimEvidence> absence() { return absence; }

    public LanceBlobRetention.Outcome expire(boolean dryRun, Runnable requireAuthority) throws IOException {
        var table = current.table();
        var version = LanceCompactionAuthority.version(table.tableId(), table.version(), table.revision());
        var run = new ConnectorMaintenanceRun(tableId, UUID.randomUUID(), "probe", ++epoch, version.token());
        return storage.expireBlobs(catalog, new LanceBlobRetention.Request(current, run, "owner", 1, 1, dryRun),
                this, requireAuthority);
    }

    @Override
    public Optional<LanceBlobRetention.Claim> reserveBlobRetirement(LanceBlobRetention.Request request) {
        if (pinned || !absence.isEmpty()) return Optional.empty();
        if (!request.dryRun()) retired = true;
        return Optional.of(roster);
    }

    @Override
    public void requireBlobRetirement(LanceBlobRetention.Request request, LanceBlobRetention.Claim original) {
        if (pinned || !retired || !roster.equals(original) || request.run().epoch() != epoch || request.dryRun()) {
            throw new AssertionError("Storage crossed an invalid reclaim fence");
        }
    }

    @Override
    public void confirmBlobRetirement(LanceBlobRetention.Request request, LanceBlobRetention.Claim original,
            List<ExactObjectReclaimEvidence> evidence) {
        requireBlobRetirement(request, original);
        if (evidence.size() != original.members().size()) throw new AssertionError("Partial absence receipt");
        for (int i = 0; i < evidence.size(); i++) original.members().get(i).requireEvidence(evidence.get(i));
        absence = List.copyOf(evidence);
    }
}
