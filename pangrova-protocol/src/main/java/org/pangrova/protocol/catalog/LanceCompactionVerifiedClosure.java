package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Reconcile independent native observation with original immutable receipts, before the catalog transaction. */
@Internal
public final class LanceCompactionVerifiedClosure {
    private LanceCompactionVerifiedClosure() {}

    /** Native SDK semantic result; generated and retained paths are separate roles, not provider proof. */
    public record Observed(long version, long rows, int settledGroups, String parentManifestSha256, String schemaSha256,
            String manifestSha256, String transactionSha256, List<Required> retained, List<Required> generated) {
        public Observed {
            Sha256Digests.requireSha256(parentManifestSha256, "original accepted manifest");
            Sha256Digests.requireSha256(schemaSha256, "original schema");
            Sha256Digests.requireSha256(manifestSha256, "original final manifest");
            Sha256Digests.requireSha256(transactionSha256, "original final transaction");
            retained = List.copyOf(retained);
            generated = List.copyOf(generated);
            if (version <= 0 || rows < 0 || settledGroups <= 0
                    || settledGroups > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS || generated.isEmpty()
                    || Math.addExact(retained.size(), generated.size()) > SourceExactClosureAck.MAX_DATA_OBJECTS) {
                throw new IllegalArgumentException("Invalid observed Lance rewrite membership");
            }
        }
    }

    /** A complete ordered data-object closure, not a catalogue commit or a slot acknowledgment. */
    public static final class Result {
        private final Observed observation;
        private final LanceCompactionAuthority.FinalMetadataReceipts finalMetadata;
        private final List<ExactReceipt> members;
        private final String membershipSha256;

        private Result(Observed observation, LanceCompactionAuthority.FinalMetadataReceipts finalMetadata,
                List<ExactReceipt> members, String membershipSha256) {
            this.observation = observation;
            this.finalMetadata = finalMetadata;
            this.members = List.copyOf(members);
            this.membershipSha256 = membershipSha256;
        }

        public Observed observation() { return observation; }
        public LanceCompactionAuthority.FinalMetadataReceipts finalMetadata() { return finalMetadata; }
        public List<ExactReceipt> members() { return members; }
        public String membershipSha256() { return membershipSha256; }
    }

    /**
     * The original owner supplies authenticated observer output and independently reopened settlement
     * receipts. A current provider listing, digest-only comparison, or byte-identical different version
     * cannot substitute for an exact original receipt.
     */
    public static Result reconcile(LanceCompactionAuthority.Admission admission,
            LanceCompactionAuthority.FinalMetadataReceipts metadata,
            LanceCompactionAuthority.StageSource original, List<MaintenanceStageObjectAuthority.Settled> settlements,
            Observed observed) {
        Objects.requireNonNull(admission);
        Objects.requireNonNull(metadata);
        Objects.requireNonNull(original);
        Objects.requireNonNull(observed);
        var base = admission.source().reference();
        var identity = metadata.identity();
        requireFinalIdentity(admission, metadata, observed);
        settlements = List.copyOf(settlements);
        if (settlements.size() != observed.settledGroups()) {
            throw new IllegalArgumentException("Final SDK observation requires all original settled groups");
        }
        var retained = new HashMap<String, ExactReceipt>();
        var accepted = original.accepted();
        if (!accepted.getDatasetUri().equals(base.datasetUri()) || accepted.getVersion() != base.version()
                || !accepted.getMembershipId().equals(base.membershipId())
                || !accepted.getTableId().equals(base.tableId()) || !accepted.getTenantId().equals(base.tenant())
                || !HexFormat.of().formatHex(accepted.getExactRevisionScopeSha256().toByteArray())
                        .equals(base.exactRevisionScopeSha256())
                || !accepted.getManifestSha256().getDigest()
                        .equals(com.google.protobuf.ByteString.copyFrom(base.manifestSha256()))
                || !accepted.getPhysicalSchemaSha256().getDigest()
                        .equals(com.google.protobuf.ByteString.copyFrom(base.schemaSha256()))) {
            throw new IllegalArgumentException("Retained memberships differ from the original admitted source");
        }
        var scope = new CatalogObjectMembership.Scope(identity.scopeSha256(), identity.root());
        for (var wire : original.orderedReceipts().subList(1, original.orderedReceipts().size())) {
            put(retained, NativeDatasetReadReceiptCodec.decodeObject(base.datasetUri(), wire), scope);
        }
        var generated = new HashMap<String, ExactReceipt>();
        var attempts = new HashSet<java.util.UUID>();
        long ordinal = 0;
        for (var settled : settlements) {
            var stage = settled.receipt().identity();
            if (!stage.plan().equals(admission.plan().identity()) || stage.ordinal() != ordinal++
                    || !attempts.add(stage.attemptId())
                    || !settled.result().uri().equals(LanceCompactionAuthority.stageResultUri(
                            base.datasetUri(), stage.attemptId())) || settled.data().isEmpty()) {
                throw new IllegalArgumentException("Observed rewrite lacks the exact ordered original settled groups");
            }
            for (var object : settled.data()) {
                if (retained.containsKey(object.uri())) {
                    throw new IllegalArgumentException("Generated rewrite data aliases the source closure");
                }
                put(generated, object, scope);
            }
        }
        var result = new ArrayList<ExactReceipt>();
        match(observed.retained(), retained, result);
        match(observed.generated(), generated, result);
        if (!generated.isEmpty()) {
            throw new IllegalArgumentException("Final SDK closure omitted original settled data files");
        }
        result.sort((left, right) -> Utf8Order.compareUnsigned(left.uri(), right.uri()));
        var expected = result.stream().map(r -> new Required(r.uri(), r.revision().sizeBytes()));
        var membership = CatalogObjectMembership.verifyExact(scope, expected.iterator(), result.iterator());
        return new Result(observed, metadata, result, membership.digest(scope));
    }

    private static void requireFinalIdentity(LanceCompactionAuthority.Admission admission,
            LanceCompactionAuthority.FinalMetadataReceipts metadata, Observed observed) {
        var base = admission.source().reference();
        var identity = metadata.identity();
        if (!identity.transactionId().equals(admission.plan().run().runId())
                || !identity.root().equals(base.datasetUri())
                || !identity.scopeSha256().equals(base.exactRevisionScopeSha256())
                || observed.version() != Math.addExact(base.version(), 1)
                || observed.rows() != admission.source().table().rows()
                || !Sha256Digests.equalSha256(observed.parentManifestSha256(),
                        HexFormat.of().formatHex(base.manifestSha256()))
                || !Sha256Digests.equalSha256(observed.schemaSha256(), HexFormat.of().formatHex(base.schemaSha256()))
                || !metadata.manifest().uri().equals(identity.manifestUri())
                || !metadata.transaction().uri().equals(identity.transactionUri())
                || !Sha256Digests.equalSha256(observed.manifestSha256(), metadata.manifest().sha256())
                || !Sha256Digests.equalSha256(observed.transactionSha256(), metadata.transaction().sha256())) {
            throw new IllegalArgumentException("Final SDK observation differs from the original rewrite and receipts");
        }
        var scope = new CatalogObjectMembership.Scope(identity.scopeSha256(), identity.root());
        requireMetadataExtent(metadata.manifest().toMembershipReceipt(scope).bytes());
        requireMetadataExtent(metadata.transaction().toMembershipReceipt(scope).bytes());
    }

    private static void requireMetadataExtent(long bytes) {
        if (bytes <= 0 || bytes > LanceCompactionAuthority.MAX_FINAL_METADATA_BYTES) {
            throw new IllegalArgumentException("Final SDK metadata exceeds its original reservation");
        }
    }

    private static void match(List<Required> observed, Map<String, ExactReceipt> original, List<ExactReceipt> result) {
        for (var member : observed) {
            var receipt = original.remove(member.uri());
            if (receipt == null || receipt.revision().sizeBytes() != member.expectedBytes()) {
                throw new IllegalArgumentException("Final SDK member differs from the exact original receipt");
            }
            result.add(receipt);
        }
    }

    private static void put(Map<String, ExactReceipt> inventory, ExactReceipt receipt,
            CatalogObjectMembership.Scope scope) {
        if (!receipt.uri().startsWith(scope.tableRoot() + "/data/") || receipt.revision().sizeBytes() <= 0
                || inventory.putIfAbsent(receipt.uri(), receipt) != null) {
            throw new IllegalArgumentException("Duplicate or invalid original rewrite data receipt");
        }
        receipt.toMembershipReceipt(scope);
    }
}
