package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Intent;
import org.pangrova.metastore.client.MaterializationDefinitionClient.Seed;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** Four phases on the original Coordinator. A replayed START never permits an object write. */
@Internal
public final class MaterializationSeedClient extends SourceObjectTransfer<Intent, SourceObjectTransfer.Phase> {
    MaterializationSeedClient(Channel channel, MetaRoute route, String leaf) {
        super(channel, route, leaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                SourceAuthorityEntered.Kind.MATERIALIZATION);
    }

    /** Reserve one canonical metadata destination before issuing any object I/O. */
    public MutationResult reserve(Intent intent, Instant deadline, MetaCallDeadline workflow) {
        return mutateOrResolve(intent, new Reserve(), deadline, workflow);
    }

    /** Only the direct Entered response can be claimed once by this workflow. */
    public MutationResult start(Intent intent, Instant deadline, MetaCallDeadline workflow) {
        return mutate(intent, new Start(), deadline, workflow);
    }

    /** Record the exact provider version acknowledged by the sole write. */
    public MutationResult ack(Intent intent, String start, ExactObjectRevision revision,
            Instant deadline, MetaCallDeadline workflow) {
        return mutateOrResolve(intent, new Ack(start, revision), deadline, workflow);
    }

    /** Confirm the original object after independently checking the acknowledged bytes. */
    public MutationResult verify(Intent intent, String start, ExactObjectRevision revision,
            Instant deadline, MetaCallDeadline workflow) {
        return mutateOrResolve(intent, new Verify(start, revision), deadline, workflow);
    }

    @Override
    SourceAuthorityMutationRequest encode(ReadRoute route, Intent intent, Phase phase, Instant deadline) {
        return request(route, intent, phase, deadline);
    }

    static SourceAuthorityMutationRequest request(ReadRoute route, Intent intent, Phase phase, Instant deadline) {
        if (!(intent.operation() instanceof Seed seed) || phase instanceof Commit) {
            throw invalid("Expected a private materialization seed phase");
        }
        var id = ByteString.copyFrom(hash(ascii("PANGROVA-META-MATERIALIZATION-SEED-OP-V17\0"),
                SourceCatalogIntentCodec.encode(out -> {
                    out.write(digestBytes(intent.statementSha256()));
                    out.writeByte(phase.tag());
                })));
        var body = SourceCatalogIntentCodec.encode(out -> {
            out.write(intent.seedBody());
            out.writeByte(phase.tag());
            if (phase instanceof Transferred transfer) {
                var original = new TransferObject(transfer.original(), seed.digest());
                seed.requireOriginal(original);
                out.write(digestBytes(transfer.startSha256()));
                original.encodeTo(out);
            }
        });
        var command = SourcePublicationIntentCodec.command(
                SourceIntentKind.SOURCE_INTENT_KIND_MATERIALIZATION_SEED_VALUE, id, body, deadline);
        return SourceAuthorityChecks.original(route, id, command.intentSha256(), deadline)
                .setMaterializationSeed(command.envelope()).build();
    }

    @Override
    SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent,
            Phase phase, SourceAuthorityMutationReceipt receipt) {
        return MaterializationDefinitionClient.requireOutcome(request, intent, phase, receipt);
    }
}
