package org.pangrova.protocol.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.catalog.enums.LanceCompactionStageOperation;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Bounded maintenance frames over the existing authenticated stage channel; messages do not grant authority. */
@Internal
public final class LanceCompactionStageExchange {
    public static final String PATH = "/v1/internal/lance-ordinary-compaction-stage";
    private static final int MAX_SOURCE_WIRE_BYTES = 2 * 1024 * 1024;

    public record Call(CompactionStageLocator ref, LanceCompactionStageOperation operation, JsonNode value) {
        public Call {
            Objects.requireNonNull(ref);
            Objects.requireNonNull(operation);
            Objects.requireNonNull(value);
        }
    }

    public record SlotState(MaintenanceStageObjectAuthority.Slot slot,
            org.pangrova.protocol.catalog.enums.CatalogWriteObjectState state, ExactObjectRevision revision) {
        public static SlotState of(MaintenanceStageObjectAuthority.Recorded original) {
            return new SlotState(original.slot(), original.state(), original.revision().orElse(null));
        }

        public MaintenanceStageObjectAuthority.Recorded recorded() {
            return new MaintenanceStageObjectAuthority.Recorded(slot, state, java.util.Optional.ofNullable(revision));
        }
    }

    public record Acknowledged(MaintenanceStageObjectAuthority.Slot slot, ExactObjectRevision revision) {}

    public record Confirmed(MaintenanceStageObjectAuthority.Slot slot, ExactObjectRevision revision, String sha256) {}

    private LanceCompactionStageExchange() {}

    /** The host serializes its independently reopened canonical issuance and full immutable source inventory. */
    public record Source(CompactionStageLocator original, byte[] accepted, List<byte[]> receipts,
            String completeMembershipSha256) {
        public Source {
            Objects.requireNonNull(original);
            Objects.requireNonNull(accepted);
            receipts = List.copyOf(receipts);
            Sha256Digests.requireSha256(completeMembershipSha256, "original rewrite source");
            if (receipts.size() < 2 || receipts.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS + 1
                    || accepted.length == 0 || accepted.length > MAX_SOURCE_WIRE_BYTES) {
                throw new IllegalArgumentException("Original rewrite source exceeds its wire bound");
            }
            long remaining = MAX_SOURCE_WIRE_BYTES;
            for (var receipt : receipts) {
                if (receipt.length == 0 || receipt.length > remaining) {
                    throw new IllegalArgumentException("Original rewrite receipts exceed their wire bound");
                }
                remaining -= receipt.length;
            }
            accepted = accepted.clone();
            receipts = cloneReceipts(receipts);
        }

        /** Serializes the Coordinator-owned source without carrying a provider credential. */
        public static Source from(CompactionStageLocator original, LanceCompactionAuthority.StageSource source) {
            return new Source(original, source.accepted().toByteArray(),
                    source.orderedReceipts().stream().map(LanceReadObjectReceipt::toByteArray).toList(),
                    source.completeMembershipSha256());
        }

        @Override public byte[] accepted() { return accepted.clone(); }
        @Override public List<byte[]> receipts() { return cloneReceipts(receipts); }

        private static List<byte[]> cloneReceipts(List<byte[]> values) {
            return values.stream().map(byte[]::clone).toList();
        }

        /** Rebinds to the caller's actual issued stage, never to a catalog, tenant or attempt chosen by the reply. */
        public LanceCompactionAuthority.StageSource open(CompactionStageRequest issued) {
            var decoded = decode(issued.locator(), issued.catalogBinding(), issued.key(),
                    issued.attempt().plan().table());
            var group = LanceOrdinaryRewriteGroup.fromRecordedAttempt(issued.attempt());
            if (!group.sourceManifestSha256().equals(
                    HexFormat.of().formatHex(decoded.reference().manifestSha256()))) {
                throw new IllegalArgumentException("Original rewrite receipt differs from its issued group manifest");
            }
            var source = LanceCompactionAuthority.StageSource.complete(decoded.reference(), issued, decoded.closure(),
                    decoded.members());
            var btree = group.btreeContributor();
            return btree == null ? source : source.reopenOriginalBTree(btree);
        }

        Decoded decode(CompactionStageLocator expected, CatalogExecutionBinding catalog, SourceTableKey key,
                TableIdentity table) {
            if (!original.equals(expected)) {
                throw new IllegalArgumentException("Original rewrite receipt differs from its issued attempt");
            }
            try {
                var wire = AcceptedSourceSnapshotRef.parseFrom(accepted);
                if (!Arrays.equals(accepted, wire.toByteArray())) {
                    throw new IllegalArgumentException("Original rewrite requires a canonical source descriptor");
                }
                var snapshot = SourceSnapshotCodec.decode(wire, catalog);
                requireSource(key, table, snapshot);
                var result = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>(receipts.size());
                for (byte[] bytes : receipts) {
                    var value = LanceReadObjectReceipt.parseFrom(bytes);
                    if (!Arrays.equals(bytes, value.toByteArray())) {
                        throw new IllegalArgumentException("Noncanonical original rewrite object receipt");
                    }
                    result.add(NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), value));
                }
                var manifest = result.get(0);
                var members = List.copyOf(result.subList(1, result.size()));
                return new Decoded(snapshot, new AcceptedSourceClosure(SourceRetentionIdentity.from(snapshot),
                        manifest, members.size(), completeMembershipSha256), members);
            } catch (InvalidProtocolBufferException invalid) {
                throw new IllegalArgumentException("Invalid original rewrite source wire data", invalid);
            }
        }

        private static void requireSource(SourceTableKey key, TableIdentity table,
                AcceptedSourceSnapshot snapshot) {
            if (!key.tenant().equals(snapshot.tenant()) || !"LANCE".equals(table.format())
                    || !table.formatTableUuid().equals(snapshot.tableId())
                    || !table.location().equals(snapshot.datasetUri())
                    || !table.schemaFingerprint().equals(HexFormat.of().formatHex(snapshot.schemaSha256()))) {
                throw new IllegalArgumentException("Original rewrite source differs from the issued table");
            }
        }
    }

    record Decoded(AcceptedSourceSnapshot reference, AcceptedSourceClosure closure,
            List<CatalogObjectMembership.ExactReceipt> members) {}
}
