package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.CompactionObjectLedger.Successor;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonStagedObject.Plan;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.pangrova.metastore.client.CompactionPageCodec.digest;
import static org.pangrova.metastore.client.CompactionPageCodec.id;
import static org.pangrova.metastore.client.PaimonPublicationClient.CHUNK_BYTES;
import static org.pangrova.metastore.client.PaimonPublicationClient.MAX_MEMBERS;
import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** A sealed SDK proposal can be completed from the same lease or an independently verified successor. */
@Internal
public record PaimonCompactionPublication(CompactionPageClient client, CompactionObjectLedger header, DdlOwner owner,
        Optional<Successor> successor, Instant deadline, MetaCallDeadline workflow) {
    private static final String INVALID = "Invalid Paimon compaction proposal";
    private static final byte[] DOMAIN = ascii("PANGROVA-META-PAIMON-COMPACTION-V17\0");
    private static final int ACTION = 9;
    private static final int CHUNK = 1;
    private static final int SEAL = 2;
    private static final int PUBLISH = 3;
    private static final int SKIP = 4;

    public PaimonCompactionPublication {
        if (header.group().isPresent() || header.phase() == CompactionObjectLedger.Phase.ICEBERG) {
            throw invalid(INVALID);
        }
    }

    private void prefix(DataOutputStream out, int kind) throws IOException {
        CompactionPageCodec.writeKey(out, header.key());
        out.write(digestBytes(header.fingerprint()));
        out.writeLong(header.input().snapshotId());
        out.writeByte(kind);
    }

    private void commit(int kind, SourceCatalogIntentCodec.Writer payload) {
        client.commit(owner, header.key(), encode(out -> {
            out.writeByte(ACTION);
            prefix(out, kind);
            payload.write(out);
            CompactionObjectLedger.claim(out, successor);
        }), deadline, workflow);
    }

    public void seal(PaimonCatalogProposal proposal, List<Receipt> members) {
        var ordered = List.copyOf(members);
        if (!proposal.tableUuid().equals(header.key().table()) || !proposal.fingerprint().equals(header.fingerprint())
                || proposal.parentSnapshot() != header.input().snapshotId()
                || !header.root().equals(proposal.scope().tableRoot())
                || !header.scope().equals(proposal.scope().namespaceId()) || ordered.size() > MAX_MEMBERS
                || ordered.isEmpty() || !CatalogObjectMembership.retained(proposal.scope(), ordered.iterator())
                        .digest(proposal.scope()).equals(proposal.membershipDigest())) throw invalid(INVALID);
        byte[] raw = proposal.requestWire();
        for (int offset = 0; offset < raw.length; offset += CHUNK_BYTES) {
            int pos = offset;
            int length = Math.min(raw.length - offset, CHUNK_BYTES);
            commit(CHUNK, out -> {
                out.writeInt(1 + pos / CHUNK_BYTES);
                out.writeShort(length);
                out.write(raw, pos, length);
            });
        }
        commit(SEAL, out -> {
            id(proposal.parentRevision()).writeTo(out);
            out.write(digestBytes(proposal.requestDigest()));
            out.writeInt(raw.length);
            out.write(digestBytes(proposal.membershipDigest()));
            out.writeShort(ordered.size());
            for (var member : ordered) {
                var key = URI.create(member.uri()).getRawPath().substring(1);
                out.write(hash(digestBytes(header.scope()), key.getBytes(StandardCharsets.UTF_8)));
            }
        });
    }

    public void retireUnsubmitted() {
        if (successor.isEmpty()) throw invalid("Original writer cannot retire its own unsubmitted metadata");
        commit(7, out -> {});
    }

    public void publish(Optional<String> proof) {
        commit(proof.isPresent() ? PUBLISH : SKIP, out -> {
            if (proof.isPresent()) out.write(digestBytes(proof.orElseThrow()));
        });
    }

    private DataInputStream part(int number, int kind, Optional<String> proof) throws IOException {
        var raw = client.read(header.key(), null, false, number, deadline, workflow).orElseThrow().toByteArray();
        if (raw.length < 2 || raw[0] != 8 || proof.isPresent() && !Arrays.equals(digestBytes(proof.orElseThrow()),
                hash(DOMAIN, Arrays.copyOfRange(raw, 1, raw.length)))) throw invalid(INVALID);
        var input = new DataInputStream(new java.io.ByteArrayInputStream(raw, 1, raw.length - 1));
        var expected = encode(out -> prefix(out, kind));
        if (!Arrays.equals(input.readNBytes(expected.length), expected)) throw invalid(INVALID);
        return input;
    }

    public PaimonCatalogProposal restore(Plan plan, String proof) {
        try (var seal = part(0, SEAL, Optional.of(proof))) {
            if (!plan.root().tableUuid().equals(header.key().table()) || !plan.fingerprint().equals(header.fingerprint())
                    || plan.parentSnapshot() != header.input().snapshotId()
                    || !plan.parentRevision().equals(CompactionPageCodec.uuid(seal))) throw invalid(INVALID);
            String request = digest(seal);
            int length = seal.readInt();
            String membership = digest(seal);
            int count = seal.readUnsignedShort();
            if (count < 1 || count > MAX_MEMBERS || length <= 0 || length > PaimonCatalogProposal.MAX_WIRE_BYTES
                    || seal.readNBytes(count * 32).length != count * 32 || seal.read() != -1) throw invalid(INVALID);
            var bytes = new ByteArrayOutputStream(length);
            for (int n = 1; bytes.size() < length; n++) {
                try (var chunk = part(n, CHUNK, Optional.empty())) {
                    int size = Math.min(length - bytes.size(), CHUNK_BYTES);
                    if (chunk.readInt() != n || chunk.readUnsignedShort() != size) throw invalid(INVALID);
                    byte[] raw = chunk.readNBytes(size);
                    if (raw.length != size || chunk.read() != -1) throw invalid(INVALID);
                    bytes.writeBytes(raw);
                }
            }
            return new PaimonCatalogProposal(plan.root().tableUuid(), plan.root().branch(), plan.root().scope(),
                    plan.parentRevision(), plan.parentSnapshot(), plan.fingerprint(), request,
                    bytes.toByteArray(), membership);
        } catch (IOException malformed) {
            throw new IllegalStateException(INVALID, malformed);
        }
    }
}
