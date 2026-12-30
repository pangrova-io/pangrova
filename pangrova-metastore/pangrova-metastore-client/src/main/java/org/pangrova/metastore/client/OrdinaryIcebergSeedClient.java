package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityEntered;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Locale;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** Exact original foreground CREATE upload; only a new committed START permits provider I/O. */
@Internal
public final class OrdinaryIcebergSeedClient extends SourceObjectTransfer<OrdinaryIcebergSeedClient.Intent,
        SourceObjectTransfer.Phase> {
    private static final long LIMIT = 64L * 1024 * 1024;

    public OrdinaryIcebergSeedClient(Channel channel, MetaRoute route, String leaf) {
        super(channel, route, leaf, RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_COORDINATOR,
                SourceAuthorityEntered.Kind.ICEBERG_CREATE_SEED);
    }

    public record Intent(ManagedIcebergCatalogIntentCodec.Intent prepared, TransferTarget target, java.util.Map<Integer,String> fields) implements Original {
        public Intent {
            if (!(prepared.action() instanceof ManagedIcebergCatalogIntentCodec.CreateTable create)
                    || create.permit().isEmpty() || create.permit().orElseThrow().ordinary().isPresent()
                    || create.permit().orElseThrow().generated().isPresent() || create.formatVersion() != 2) {
                throw invalid("Missing original empty ordinary Iceberg CREATE");
            }
            String scheme = target.provider().name().toLowerCase(Locale.ROOT);
            StorageObjectScope.object(scheme, create.location() + "/metadata", create.metadataLocation());
            if (!target.target().matchesUri(StorageObjectScope.canonical(scheme, create.metadataLocation()))
                    || target.scopeSha256().equals("00".repeat(32)) || target.contentSha256().equals("00".repeat(32))) {
                throw invalid("Ordinary Iceberg seed differs from its original target");
            }
            target.requireLimit(LIMIT);
            fields = ManagedIcebergCatalogIntentCodec.OrdinaryInitial.checkedFields(fields);
        }

        @Override public SourceCatalogIntentCodec.DdlOwner owner() {
            return ManagedIcebergCatalogIntentCodec.ddlPermit(prepared).owner();
        }
        @Override public ProviderActor provider() {
            return new ProviderActor(owner().coordinatorCertificate(), owner().enrollmentRevision());
        }

        byte[] body() {
            return SourceCatalogIntentCodec.encode(out -> {
                ManagedIcebergCatalogIntentCodec.write(out, prepared);
                out.write(target.canonicalBytes(LIMIT));
                out.write(hash(ascii("PANGROVA-META-ORDINARY-ICEBERG-FIELDS-V17\0"),
                        SourceCatalogIntentCodec.encode(fieldOut ->
                                ManagedIcebergCatalogIntentCodec.OrdinaryInitial.writeFields(fieldOut, fields))));
            });
        }
        public String statementSha256() {
            return HexFormat.of().formatHex(hash(ascii("PANGROVA-META-ORDINARY-ICEBERG-CREATE-SEED-V17\0"), body()));
        }
    }

    public MutationResult reserve(Intent intent, Instant deadline, MetaCallDeadline workflow) {
        return mutateOrResolve(intent, new Reserve(), deadline, workflow);
    }

    @Override
    SourceAuthorityMutationRequest encode(ReadRoute route, Intent intent, Phase action, Instant deadline) {
        if (action instanceof Commit) throw invalid("Ordinary Iceberg seed is consumed only by catalog CREATE");
        var id = ByteString.copyFrom(hash(ascii("PANGROVA-META-ORDINARY-ICEBERG-SEED-OP-V17\0"),
                SourceCatalogIntentCodec.encode(out -> {
                    out.write(digestBytes(intent.statementSha256()));
                    out.writeByte(action.tag());
                })));
        var body = SourceCatalogIntentCodec.encode(out -> {
            out.write(intent.body());
            out.writeByte(action.tag());
            if (action instanceof Transferred p) {
                var exact = new TransferObject(p.original(), intent.target().contentSha256());
                intent.target().requireMatches(exact, LIMIT);
                out.write(digestBytes(p.startSha256()));
                exact.encodeTo(out);
            }
        });
        var cmd = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_ICEBERG_CREATE_SEED_VALUE,
                id, body, deadline);
        return SourceAuthorityChecks.original(route, id, cmd.intentSha256(), deadline)
                .setIcebergCreateSeed(cmd.envelope()).build();
    }

    @Override
    SourceAuthorityMutationReceipt checked(SourceAuthorityMutationRequest request, Intent intent,
            Phase action, SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        if (!receipt.hasIcebergCreateSeedSha256() || !receipt.getIcebergCreateSeedSha256().equals(request.getOperationId())) {
            throw invalid("Mismatched original Iceberg seed receipt");
        }
        return receipt;
    }
}
