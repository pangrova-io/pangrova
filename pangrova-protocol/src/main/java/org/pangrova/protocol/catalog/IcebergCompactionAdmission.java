package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Original input for a private Iceberg compaction candidate, not a physical slot or publication authority.
 * The host must acquire it under the current maintenance lease and separately authorize every future transition.
 */
@Internal
public record IcebergCompactionAdmission(String principal, ConnectorMaintenanceRun run,
        IcebergCatalogPublication.Retained parent) {
    private static final int MAX_IDENTITY_BYTES = 8192;

    /** The accepted parent and maintenance run must describe the same controlled table. */
    public IcebergCompactionAdmission {
        Objects.requireNonNull(run);
        Objects.requireNonNull(parent);
        if (!run.tableId().equals(parent.plan().controlTableId())) {
            throw new IllegalArgumentException("Compaction run belongs to another retained table");
        }
        requireText(principal);
        requireText(run.holder());
        requireText(run.versionBefore());
    }

    /** Domain-separated, repeatable stage identity derived from the complete original input. */
    public CatalogWriteObjectReservation.Plan plan() {
        var original = parent.plan();
        var deployment = original.deployment();
        var scope = original.scope();
        var digest = Sha256Digests.sha256();
        for (String field : List.of("pangrova-iceberg-compaction-admission-v1",
                run.runId().toString(), run.tableId().toString(), principal, run.holder(),
                Long.toString(run.epoch()), run.versionBefore(),
                original.executionId(), original.fingerprint(), deployment.catalog(), deployment.incarnation(),
                Long.toString(deployment.revision()), original.tenant(), original.schema(), original.table(),
                original.tableUuid().toString(), Long.toString(original.baseSnapshot()),
                original.provider().name(), scope.namespaceId(), scope.tableRoot(),
                parent.metadataUri(), Long.toString(parent.snapshot()), Long.toString(parent.sequence()),
                parent.digest())) {
            field(digest, field);
        }
        return new CatalogWriteObjectReservation.Plan(run.runId().toString(),
                HexFormat.of().formatHex(digest.digest()), deployment, original.tenant(), original.schema(),
                original.table(), run.tableId(), original.tableUuid(), parent.snapshot(), original.provider(), scope);
    }

    private static byte[] requireText(String value) {
        if (value == null || value.isBlank() || value.length() > MAX_IDENTITY_BYTES || value.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("Invalid original compaction input identity");
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_IDENTITY_BYTES) {
            throw new IllegalArgumentException("Invalid original compaction input identity");
        }
        return bytes;
    }

    private static void field(MessageDigest digest, String value) {
        byte[] bytes = requireText(value);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    /** The exact original input that was durably recorded; still not authority to issue object writes. */
    public record Recorded(IcebergCompactionAdmission admission, Instant admittedAt) {
        /** A recorded admission always identifies an original input and its durable catalog timestamp. */
        public Recorded {
            Objects.requireNonNull(admission);
            Objects.requireNonNull(admittedAt);
        }
    }

    /** The catalog host's maintenance input port; neither method opens a provider or physical write slot. */
    public interface Provider {
        /** Read-only preview; an empty result means the table is not enrolled in the retained cohort. */
        Optional<IcebergCompactionAdmission> prepareIcebergCompaction(
                SourceTableKey key, String principal, ConnectorMaintenanceRun run);

        /** Record the same original input once under the current lease and accepted catalog parent. */
        Optional<Recorded> admitIcebergCompaction(SourceTableKey key, String principal, ConnectorMaintenanceRun run);
    }
}
