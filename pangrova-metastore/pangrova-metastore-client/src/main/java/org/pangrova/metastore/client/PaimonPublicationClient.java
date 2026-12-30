package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.client.SourcePublicationIntentCodec.EncodedIntent;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonEmptyAppendReceipt;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.function.Consumer;

import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** One original append. Only a fresh START grants permission to create an SDK object. */
@Internal
public final class PaimonPublicationClient {
    private static final byte[] DOMAIN = ascii("PANGROVA-META-PAIMON-PUBLICATION-V17\0");
    static final int CHUNK_BYTES = 48 * 1024;
    static final int MAX_MEMBERS = 512;
    private static final int RESERVE = 1;
    private static final int START = 2;
    private static final int ACK = 3;
    private static final int VERIFY = 4;
    private static final int ADOPT = 5;
    private static final int CHUNK = 6;
    private static final int COMMIT = 7;
    private static final int EMPTY = 8;
    private final Channel channel;
    private final ReadRoute route;
    private final WriteQualityRules.Permit permit;
    private final PaimonCatalogClient.Schema parent;
    private final Instant deadline;
    private final MetaCallDeadline workflow;
    private final ByteString mutationFragment;

    PaimonPublicationClient(Channel channel, ReadRoute route, PaimonCatalogClient.Schema parent,
            WriteQualityRules.Permit permit, Instant deadline,
            MetaCallDeadline workflow) {
        this(channel,route,parent,permit,deadline,workflow,null);
    }

    private PaimonPublicationClient(Channel channel,ReadRoute route,PaimonCatalogClient.Schema parent,
            WriteQualityRules.Permit permit,Instant deadline,MetaCallDeadline workflow,ByteString mutationFragment) {
        this.mutationFragment=mutationFragment;
        this.channel = channel;
        this.route = route;
        this.permit = permit;
        this.parent = parent;
        this.deadline = deadline;
        this.workflow = workflow;
    }

    public PaimonPublicationClient forOriginalMutation(org.pangrova.protocol.catalog.PaimonMutationActions actions,byte[] fragment) {
        if (mutationFragment!=null || parent.parentSnapshot()<=0) throw new IllegalStateException("Missing original positive Paimon parent");
        var fixed=org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt.decode(fragment);
        if (fixed.mode()!=actions.mode()
                || !fixed.seedSha256().equals(parent.schemaSha256())) throw new SecurityException("Foreign original Paimon DELETE output");
        return new PaimonPublicationClient(channel,route,parent,permit,deadline,workflow,
                WorkerRegistryIntentCodec.sha256(ByteString.copyFrom(fragment)));
    }

    public void reserve(PaimonStagedObject slot) {
        transfer(RESERVE, slot, null);
    }

    public void start(PaimonStagedObject slot) {
        transfer(START, slot, null);
    }

    public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
        transfer(ACK, slot, revision);
    }

    public void verify(PaimonStagedObject slot, ExactObjectRevision revision) {
        transfer(VERIFY, slot, revision);
    }

    private void transfer(int action, PaimonStagedObject slot, ExactObjectRevision revision) {
        slot.requireOrdinary();
        if (!slot.plan().fingerprint().equals(permit.original().commitFingerprint())
                || !slot.plan().root().tableUuid().equals(permit.original().scope().tableUuid())) {
            throw new SecurityException("Paimon slot differs from original write");
        }
        SourceCatalogIntentCodec.Writer target = out -> {
            out.writeByte(ImmutableRootRefCodec.provider(slot.provider()));
            out.write(digestBytes(slot.scope()));
            SourceCatalogIntentCodec.text(out, slot.objectKey(), 1024);
            out.writeLong(slot.bytes());
            out.write(digestBytes(slot.sha256()));
        };
        var command = original(action, out -> {
            target.write(out);
            if (action == ACK || action == VERIFY) {
                slot.requireRevision(revision);
                original(START, target).intentSha256().writeTo(out);
                ImmutableRootRefCodec.writeObject(out, new ObjectRef(revision, slot.sha256()));
            }
        });
        send(command, action == START);
    }

    public void adopt(ExactReceipt receipt) {
        send(original(ADOPT, out -> ImmutableRootRefCodec.writeObject(out,
                new ObjectRef(receipt.revision(), receipt.sha256()))), false);
    }

    public void retain(PaimonCatalogProposal candidate) {
        retain(candidate.requestWire());
    }

    /** Keep the elected zero-output receipt; no SDK object or snapshot is authored. */
    public void completeEmpty(List<byte[]> originals, Consumer<EncodedIntent> beforeCommit) {
        var parent = this.parent.currentReference();
        byte[] bytes;
        if (mutationFragment==null) bytes=PaimonEmptyAppendReceipt.cohort(originals,parent);
        else {
            if (originals.size()!=1) throw new SecurityException("DELETE does not admit a writer cohort");
            byte[] fixed=originals.get(0);
            var receipt=org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt.decode(fixed);
            if(!receipt.emptyMutation()
                    || !mutationFragment.equals(WorkerRegistryIntentCodec.sha256(ByteString.copyFrom(fixed))))
                throw new SecurityException("Expected the exact elected zero-output DELETE");
            bytes=encode(out->{out.writeBytes(receipt.mode()==org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode.PRIMARY_KEY_MERGE?"PMZ1":"PDZ1");out.writeLong(parent.getMostSignificantBits());
                out.writeLong(parent.getLeastSignificantBits());out.write(fixed);});
        }
        retain(bytes);
        var command = original(EMPTY, out -> {
            out.writeLong(parent.getMostSignificantBits());
            out.writeLong(parent.getLeastSignificantBits());
            out.write(hash(ascii("PANGROVA-META-PAIMON-EMPTY-V17\0"), bytes));
            out.writeInt(bytes.length);
        });
        beforeCommit.accept(command);
        send(command, false);
    }

    private void retain(byte[] bytes) {
        for (int pos = 0; pos < bytes.length; pos += CHUNK_BYTES) {
            int offset = pos;
            int size = Math.min(CHUNK_BYTES, bytes.length - pos);
            send(original(CHUNK, out -> {
                out.writeInt(offset / CHUNK_BYTES);
                out.writeShort(size);
                out.write(bytes, offset, size);
            }), false);
        }
    }

    public void publish(PaimonCatalogProposal proposal, List<ExactObjectRevision> members,
            Consumer<EncodedIntent> beforeCommit) {
        if (members.isEmpty() || members.size() > MAX_MEMBERS || proposal.parentSnapshot() != parent.parentSnapshot()
                || !proposal.parentRevision().equals(parent.currentReference())
                || !proposal.tableUuid().equals(permit.original().scope().tableUuid())
                || !proposal.fingerprint().equals(permit.original().commitFingerprint())) {
            throw new IllegalArgumentException("Invalid Paimon publication");
        }
        var command = original(COMMIT, out -> {
            out.writeLong(proposal.parentRevision().getMostSignificantBits());
            out.writeLong(proposal.parentRevision().getLeastSignificantBits());

            out.write(digestBytes(proposal.requestDigest()));
            out.writeInt(proposal.requestWire().length);
            out.write(digestBytes(proposal.membershipDigest()));
            out.writeShort(members.size());
            for (var member : members) {
                out.write(hash(digestBytes(member.scopeSha256()), member.objectKey().getBytes(StandardCharsets.UTF_8)));
            }
        });
        beforeCommit.accept(command);
        send(command, false);
    }

    private EncodedIntent original(int action, SourceCatalogIntentCodec.Writer fields) {
        var source = permit.original();
        var bytes = encode(out -> {
            QualityRuleIntentCodec.writeScope(out, source.owner(), source.acceptanceSha256(), source.scope());
            out.writeLong(source.catalogRevision());
            out.writeLong(source.expectedHeadRevision());
            out.write(digestBytes(source.commitFingerprint()));
            out.writeLong(permit.ruleRevision());
            out.writeLong(parent.parentSnapshot());
            if(permit.proof().isPresent()) {
                var proof=permit.proof().orElseThrow();
                out.writeByte(0); // distinct optional measured original gate, legacy bytes unchanged
                out.write(digestBytes(proof.eventSha256()));
                out.writeLong(proof.appliedRevision());
                out.write(digestBytes(proof.contentSha256()));
                out.write(digestBytes(proof.sourceSha256()));
            }
            if (mutationFragment!=null) {out.writeByte(0xff);mutationFragment.writeTo(out);}
            out.writeByte(action);
            fields.write(out);
        });
        return SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_PAIMON_PUBLICATION_VALUE,
                ByteString.copyFrom(hash(DOMAIN, bytes)), bytes, deadline);
    }

    private void send(EncodedIntent command, boolean start) {
        var request = SourceAuthorityChecks.original(route, command.operationId(), command.intentSha256(), deadline)
                .setPaimonPublication(command.envelope()).build();
        var call = new SourceMutationCall<Boolean>(channel, request, receipt -> {
            SourceAuthorityChecks.requireReceipt(request, receipt);
            if (!receipt.getPaimonPublicationSha256().equals(command.operationId())) {
                throw SourceAuthorityChecks.invalid("Paimon publication receipt changed");
            }
            return true;
        }, reason -> { throw new SourceMutation.Declined(reason); }, false);
        if (start) {
            SourceEffectPermit.enter(call, SourceAuthorityEntered.Kind.PAIMON_PUBLICATION, deadline, workflow);
        } else if (!call.mutate(deadline, workflow)) {
            throw new IllegalStateException("Paimon publication remains unconfirmed");
        }
    }
}
