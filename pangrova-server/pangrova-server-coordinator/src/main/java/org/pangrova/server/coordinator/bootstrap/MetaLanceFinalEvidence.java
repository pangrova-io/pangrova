package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.metastore.client.LanceCompactionJournal.Closure;
import org.pangrova.metastore.client.LanceCompactionJournal.Join;
import org.pangrova.metastore.client.LanceCompactionJournal.Role;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.Admission;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalMetadataReceipts;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDrain;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.StageSource;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin.Frozen;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin.Metadata;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin.Observation;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin.PhysicalReads;
import org.pangrova.protocol.catalog.LanceCompactionObservationProof;
import org.pangrova.protocol.catalog.LanceCompactionObservationProof.ObservationFacts;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Settled;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

/** Compact witness over immutable original receipts. No provider path, version, or DATA is copied to the journal. */
record MetaLanceFinalEvidence(Admission admission, FinalMetadataReceipts metadata, StageSource source,
                              List<Settled> stages) {
    private static final HexFormat HEX = HexFormat.of();

    Join verify(Role role, SourcePrepareInvocation invocation, LanceCompactionFinalJoin joined,
            FinalizationDrain drain) {
        var lease = role.lease();
        String digest;
        drain.requireOriginal(invocation, lease);
        if (!drain.seal().equals(role.command().seal(lease))) throw mismatch();
        Optional<Closure> closure = Optional.empty();
        if (lease.role() == LanceFinalizationRole.PRODUCER) {
            if (!joined.outcome().equals(frozen())) throw mismatch();
            digest = HEX.formatHex(joined.verifyOriginal(invocation, lease, metadata.identity(), lease.target()));
        } else {
            var proof = LanceCompactionObservationProof.freeze(joined, invocation, lease, metadata.identity(),
                    lease.target(), originals());
            var observed = ((Observation) joined.outcome()).observed();
            var verified = LanceCompactionVerifiedClosure.reconcile(admission, metadata, source, stages, observed);
            if (verified.members().size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS
                    || !observed.generated().equals(generated())) throw mismatch();
            digest = proof.responseSha256();
            var bits = BitSet.valueOf(HEX.parseHex(proof.retainedBitmap()));
            closure = Optional.of(new Closure(ByteString.copyFrom(bits.toByteArray()), verified.membershipSha256()));
        }
        return new Join(digest, Sha256Digests.sha256Hex(drain.releaseBytes()),
                encode(joined.reads(), drain), closure);
    }

    /** Rebuild from the currently fenced original membership and reject any mismatch with the signed join. */
    LanceCompactionFinalJoin reopen(Role role, SourcePrepareInvocation invocation) {
        var expected = role.joined().orElseThrow();
        try (var input = new DataInputStream(expected.evidence().newInput())) {
            if (input.readUnsignedByte() != 1) throw mismatch();
            var reads = new PhysicalReads(input.readLong(), input.readLong(), input.readLong(),
                    input.readLong(), input.readLong());
            var drain = FinalizationDrain.fromJournal(bytes(input), bytes(input), role.command(), role.lease());
            LanceCompactionFinalJoin joined;
            if (role.lease().role() == LanceFinalizationRole.PRODUCER) {
                joined = new LanceCompactionFinalJoin(invocation.invocationId(), HEX.formatHex(invocation.requestSha256()),
                        role.lease().target(), reads, frozen());
            } else {
                var retained = expected.closure().orElseThrow().retained();
                int length = SourceExactClosureAuthority.MAX_SELECTED_MEMBERS / Byte.SIZE;
                if (retained.size() > length) throw mismatch();
                var bitmap = HEX.formatHex(Arrays.copyOf(retained.toByteArray(), length));
                var proof = new LanceCompactionObservationProof(bitmap, reads, expected.digest());
                var original = admission.source();
                var facts = new ObservationFacts(Math.incrementExact(original.table().version()),
                        original.table().rows(), stages.size(), HEX.formatHex(original.reference().manifestSha256()),
                        HEX.formatHex(original.reference().schemaSha256()), metadata.manifest().sha256(),
                        metadata.transaction().sha256(), generated());
                joined = proof.reopen(invocation, role.lease(), metadata.identity(), originals(), facts);
            }
            if (input.read() != -1) throw mismatch();
            if (!expected.equals(verify(role, invocation, joined, drain))) throw mismatch();
            return joined;
        } catch (IOException invalid) {
            throw new IllegalStateException("Invalid Lance observation record", invalid);
        }
    }

    private List<Required> generated() {
        return stages.stream().flatMap(stage -> stage.data().stream())
                .map(MetaLanceFinalEvidence::required)
                .sorted((a, b) -> Utf8Order.compareUnsigned(a.uri(), b.uri())).toList();
    }

    private List<Required> originals() {
        var root = admission.source().reference().datasetUri();
        return source.orderedReceipts().stream().skip(1)
                .map(wire -> new Required(root + "/" + wire.getRelativePath(), wire.getRevision().getSizeBytes()))
                .sorted((a, b) -> Utf8Order.compareUnsigned(a.uri(), b.uri())).toList();
    }

    private Frozen frozen() {
        return new Frozen(metadata(metadata.manifest()), metadata(metadata.transaction()));
    }

    private static Required required(ExactReceipt value) {
        return new Required(value.uri(), value.revision().sizeBytes());
    }

    private static Metadata metadata(ExactReceipt value) {
        return new Metadata(value.uri(), value.revision().sizeBytes(), value.sha256());
    }

    private static ByteString encode(PhysicalReads reads, FinalizationDrain drain) {
        try (var buffer = new ByteArrayOutputStream(); var out = new DataOutputStream(buffer)) {
            out.writeByte(1);
            out.writeLong(reads.requested());
            out.writeLong(reads.returned());
            out.writeLong(reads.payloadCalls());
            out.writeLong(reads.metadataCalls());
            out.writeLong(reads.failed());
            bytes(out, drain.seal().toByteArray());
            bytes(out, drain.releaseBytes());
            return ByteString.copyFrom(buffer.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot encode Lance final proof", impossible);
        }
    }

    private static void bytes(DataOutputStream out, byte[] value) throws IOException {
        if (value.length == 0 || value.length > 0xffff) throw mismatch();
        out.writeShort(value.length);
        out.write(value);
    }

    private static byte[] bytes(DataInputStream in) throws IOException {
        int size = in.readUnsignedShort();
        var bytes = in.readNBytes(size);
        if (size == 0 || bytes.length != size) throw mismatch();
        return bytes;
    }

    private static SecurityException mismatch() {
        return new SecurityException("Lance finalization does not match the original sealed objects and role");
    }
}
