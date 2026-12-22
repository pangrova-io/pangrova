package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;

/** The indexed members of one joined original SDK compaction candidate, not a placement or publication grant. */
@Internal
public final class LanceCompactionIndexCandidate {
    public static final int MAX_FILES = 64;
    private static final UUID NIL = new UUID(0, 0);

    private final CatalogObjectMembership.Scope scope;
    private final LanceCompactionAuthority.FinalIdentity finalIdentity;
    private final LanceCompactionAuthority.StageSource.BTreeContributor original;
    private final UUID successor;
    private final List<Output> members;

    private LanceCompactionIndexCandidate(CatalogObjectMembership.Scope scope,
            LanceCompactionAuthority.FinalIdentity finalIdentity,
            LanceCompactionAuthority.StageSource.BTreeContributor original, UUID successor, List<Output> members) {
        this.scope = scope;
        this.finalIdentity = finalIdentity;
        this.original = original;
        this.successor = successor;
        this.members = List.copyOf(members);
    }

    /** Call only on the joined exact planner's original SDK output, before granting any upload. */
    public static LanceCompactionIndexCandidate freeze(LanceCompactionAuthority.StageSource source,
            LanceCompactionAuthority.FinalIdentity identity, UUID successor, int fieldId, List<Output> outputs) {
        var original = source.btreeContributor().orElseThrow(() ->
                new IllegalArgumentException("Indexed result has no original BTree contributor"));
        var retained = source.accepted();
        var scopeSha = HexFormat.of().formatHex(retained.getExactRevisionScopeSha256().toByteArray());
        if (successor == null || successor.equals(NIL) || source.ownsOriginalSegment(successor)
                || fieldId != original.fieldId() || !retained.getDatasetUri().equals(identity.root())
                || !Sha256Digests.equalSha256(scopeSha, identity.scopeSha256()) || !identity.root().startsWith("s3://")
                || outputs.isEmpty() || outputs.size() > MAX_FILES) {
            throw new IllegalArgumentException("Indexed output differs from its original publication and BTree field");
        }
        var members = orderedMembers(identity.root(), successor, outputs);
        return new LanceCompactionIndexCandidate(new CatalogObjectMembership.Scope(scopeSha, identity.root()),
                identity, original, successor, members);
    }

    static List<Output> orderedMembers(String root, UUID successor, List<Output> outputs) {
        var members = outputs.stream().sorted(Comparator.comparing(Output::uri)).toList();
        String prefix = root + "/_indices/" + successor + "/";
        long bytes = 0;
        String prior = "";
        for (var member : members) {
            String uri = member.uri();
            if (!uri.startsWith(prefix)
                    || !uri.substring(prefix.length()).matches("[A-Za-z0-9][A-Za-z0-9._-]*[.]lance")
                    || uri.equals(prior) || member.bytes() <= 0
                    || member.bytes() > LanceScalarIndexProposal.MAX_INDEX_BYTES - bytes) {
                throw new IllegalArgumentException("Indexed output exceeds its exact successor directory or bound");
            }
            AcceptedSourceSnapshot.requireRelativePath(uri.substring(root.length() + 1));
            bytes += member.bytes();
            prior = uri;
        }
        return members;
    }

    /** Recover only an already frozen original roster from its live publication ledger. */
    public static CompleteInventory reopen(LanceCompactionAuthority.StageSource source,
            LanceCompactionAuthority.FinalIdentity identity, List<Output> recorded) {
        var original = source.btreeContributor().orElseThrow(() ->
                new IllegalArgumentException("Indexed final inventory has no original BTree input"));
        int metadataFiles = 2;
        if (recorded.size() <= metadataFiles || recorded.size() > MAX_FILES + metadataFiles) {
            throw new IllegalArgumentException("Indexed final inventory exceeds its original output count");
        }
        var byUri = new TreeMap<String, Output>();
        for (var output : recorded) {
            if (byUri.putIfAbsent(output.uri(), output) != null) {
                throw new IllegalArgumentException("Indexed final inventory repeats an original output");
            }
        }
        var manifest = metadata(byUri.remove(identity.manifestUri()));
        var transaction = metadata(byUri.remove(identity.transactionUri()));
        var index = List.copyOf(byUri.values());
        var successor = successor(identity.root(), index.get(0).uri());
        return freeze(source, identity, successor, original.fieldId(), index).complete(manifest, transaction);
    }

    private static LanceCompactionFinalJoin.Metadata metadata(Output output) {
        if (output == null) {
            throw new IllegalArgumentException("Indexed final inventory lacks the original metadata pair");
        }
        return new LanceCompactionFinalJoin.Metadata(output.uri(), output.bytes(), output.sha256());
    }

    private static UUID successor(String root, String uri) {
        String prefix = root + "/_indices/";
        if (!uri.startsWith(prefix)) {
            throw new IllegalArgumentException("Expected one original successor index directory");
        }
        int end = uri.indexOf('/', prefix.length());
        if (end < 0) throw new IllegalArgumentException("Expected one original successor index directory");
        String segment = uri.substring(prefix.length(), end);
        var successor = UUID.fromString(segment);
        if (!successor.toString().equals(segment)) {
            throw new IllegalArgumentException("Expected a canonical successor BTree contributor");
        }
        return successor;
    }

    public LanceCompactionAuthority.FinalIdentity finalIdentity() { return finalIdentity; }
    public LanceCompactionAuthority.StageSource.BTreeContributor original() { return original; }
    public UUID successor() { return successor; }
    public List<Output> members() { return List.copyOf(members); }

    /** Bind INDEX, MANIFEST and TRANSACTION in the one original publication inventory. */
    public CompleteInventory complete(LanceCompactionFinalJoin.Metadata manifest,
            LanceCompactionFinalJoin.Metadata transaction) {
        if (!finalIdentity.manifestUri().equals(manifest.uri())
                || !finalIdentity.transactionUri().equals(transaction.uri())) {
            throw new IllegalArgumentException("Indexed final inventory changed its exact reserved metadata pair");
        }
        var complete = new ArrayList<>(members);
        complete.add(new Output(manifest.uri(), manifest.bytes(), manifest.sha256()));
        complete.add(new Output(transaction.uri(), transaction.bytes(), transaction.sha256()));
        return new CompleteInventory(this, complete.stream().sorted(Comparator.comparing(Output::uri)).toList());
    }

    /** A complete typed output roster, not permission to reserve, write, or publish the contents. */
    public static final class CompleteInventory {
        private final LanceCompactionIndexCandidate index;
        private final List<Output> outputs;

        private CompleteInventory(LanceCompactionIndexCandidate index, List<Output> outputs) {
            this.index = index;
            this.outputs = outputs;
        }

        public LanceCompactionIndexCandidate index() { return index; }
        public List<Output> outputs() { return outputs; }

        /** Recreate the immutable proposal for recovery; this does not prove a Native join. */
        public LanceCompactionFinalJoin.Frozen frozen() {
            var identity = index.finalIdentity;
            var manifest = outputs.stream().filter(output -> output.uri().equals(identity.manifestUri()))
                    .findFirst().orElseThrow();
            var transaction = outputs.stream().filter(output -> output.uri().equals(identity.transactionUri()))
                    .findFirst().orElseThrow();
            var remap = new LanceCompactionFinalJoin.RemappedIndex(index.successor, index.original.fieldId(),
                    index.members);
            return new LanceCompactionFinalJoin.Frozen(metadata(manifest), metadata(transaction), remap);
        }

        /** Rebuild receipt evidence from the original slots, not from the producer reply. */
        public List<ExactReceipt> requireVerifiedSlots(List<MaintenanceStageObjectAuthority.Recorded> slots) {
            if (slots.size() != outputs.size()) {
                throw new IllegalArgumentException("Indexed publication lacks its original slot roster");
            }
            var ordered = slots.stream().sorted(Comparator.comparing(row -> row.slot().output().uri())).toList();
            var receipts = new ArrayList<ExactReceipt>(outputs.size());
            for (int i = 0; i < outputs.size(); i++) {
                var row = ordered.get(i);
                var output = outputs.get(i);
                if (!Sha256Digests.equalSha256(row.slot().originalAttemptSha256(), index.finalIdentity.intentSha256())
                        || !row.slot().output().equals(output)
                        || row.state() != CatalogWriteObjectState.VERIFIED) {
                    throw new IllegalArgumentException("Indexed publication differs from its original verified slots");
                }
                var receipt = new ExactReceipt(output.uri(), row.revision().orElseThrow(), output.sha256());
                receipt.toMembershipReceipt(index.scope);
                receipts.add(receipt);
            }
            return List.copyOf(receipts);
        }

        /** Requires the same immutable provider receipts for every generated object, including the metadata pair. */
        public String verifyJoined(List<ExactReceipt> ledger, List<ExactReceipt> observer) {
            return verify(index.scope, outputs, ledger, observer);
        }
    }

    /** Reconcile versioned receipts from the original physical ledger and an independently joined observer. */
    public String verifyJoinedMembers(List<ExactReceipt> ledger, List<ExactReceipt> observer) {
        return verify(scope, members, ledger, observer);
    }

    private static String verify(CatalogObjectMembership.Scope scope, List<Output> members,
            List<ExactReceipt> ledger, List<ExactReceipt> observer) {
        if (ledger.size() != members.size() || observer.size() != members.size()) {
            throw new IllegalArgumentException("Indexed result lacks bounded ledger and observer receipts");
        }
        var settled = List.copyOf(ledger).stream().sorted(Comparator.comparing(ExactReceipt::uri)).toList();
        var readBack = List.copyOf(observer).stream().sorted(Comparator.comparing(ExactReceipt::uri)).toList();
        if (!settled.equals(readBack)) {
            throw new IllegalArgumentException("Indexed observer differs from the original object versions");
        }
        for (int i = 0; i < members.size(); i++) {
            var expected = members.get(i);
            var actual = settled.get(i);
            if (!expected.uri().equals(actual.uri()) || expected.bytes() != actual.revision().sizeBytes()
                    || !Sha256Digests.equalSha256(expected.sha256(), actual.sha256())) {
                throw new IllegalArgumentException("Indexed ledger differs from the joined SDK output");
            }
        }
        var required = members.stream().map(member -> new Required(member.uri(), member.bytes()));
        return CatalogObjectMembership.verifyExact(scope, required.iterator(), settled.iterator()).digest(scope);
    }
}
