package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Applied;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Missing;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.MutationOutcome;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.ReadResult;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadFileRegistryRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;
import org.pangrova.protocol.meta.v1.StageImportQuery;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.frame;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;

/** Request journal on the FILE route. Provider work requires separate execution ownership. */
@Internal
public final class StageImportAuthorityClient {
    public static final int MAX_SUBMISSION = 48 * 1024;
    private static final byte[] DOMAIN = ascii("PANGROVA-STAGE-IMPORT-V17\0");
    private final FileRegistryAuthorityClient authority;
    private final ReadRoute route;

    StageImportAuthorityClient(FileRegistryAuthorityClient authority, ReadRoute route) {
        this.authority = authority;
        this.route = route;
    }

    /** Cancellation compares this row revision, never the unrelated current read cut. */
    public record Stored(ByteString original, long revision, boolean cancelRequested) {
        public Stored {
            if (revision <= 0) throw invalid("Missing Stage import revision");
            original = checked(original);
        }
    }

    private static ByteString checked(ByteString original) {
        if (original.isEmpty() || original.size() > MAX_SUBMISSION) throw invalid("Invalid Stage request size");
        return MetaWireCodec.snapshot(original);
    }

    /** Resolve a missing acknowledgement only by its original command, with no redispatch. */
    public MutationOutcome<Long> submit(SourceCoordinatorActor actor, ByteString original,
            Instant deadline, MetaCallDeadline workflow) {
        return commit(actor, checked(original), 0, deadline, workflow);
    }

    public MutationOutcome<Long> cancel(SourceCoordinatorActor actor, Stored current,
            Instant deadline, MetaCallDeadline workflow) {
        if (current.cancelRequested()) throw invalid("Stage cancellation already recorded");
        return commit(actor, current.original(), current.revision(), deadline, workflow);
    }

    private MutationOutcome<Long> commit(SourceCoordinatorActor actor, ByteString original,
            long expected, Instant deadline, MetaCallDeadline workflow) {
        byte[] body = encode(out -> {
            actor.write(out);
            out.writeLong(expected);
            frame(out, original.toByteArray());
        });
        var encoded = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_STAGE_IMPORT_VALUE,
                SourceFileRegistryIntentCodec.newOperationId(), body, deadline);
        var request = SourceAuthorityChecks.original(route, encoded.operationId(), encoded.intentSha256(), deadline)
                .setStageImport(encoded.envelope()).build();
        return authority.mutate(request, workflow, receipt -> {
            if (!receipt.getStageImportSha256().equals(ByteString.copyFrom(hash(DOMAIN, body)))
                    || receipt.getAppliedRevision() <= expected) {
                throw invalid("Stage import receipt differs from the original change");
            }
            return new Applied<>(receipt.getAppliedRevision(), true);
        });
    }

    /** Read the original under current tenant, FILE, profile, table and ACL authority. */
    public ReadResult<Stored> find(UUID id, String tenant, String principal, Instant deadline,
            MetaCallDeadline workflow) {
        var bytes = ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
        var query = StageImportQuery.newBuilder().setTenant(tenant).setPrincipal(principal)
                .setImportId(ByteString.copyFrom(bytes.array()));
        var request = ReadFileRegistryRequest.newBuilder().setRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setStageImport(query).build();
        var response = authority.read(request, deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        if (response.hasMissing()) {
            authority.requireCut(response.getMissing().getCut(), deadline);
            return new Missing<>();
        }
        if (!response.hasStageImport()) throw invalid("Wrong Stage import result");
        var value = response.getStageImport();
        authority.requireCut(value.getCut(), deadline);
        if (!value.hasCancelRequested() || value.getRevision() > value.getCut().getApplied().getIndex()) {
            throw invalid("Incomplete Stage import observation");
        }
        return new Found<>(new Stored(value.getCanonicalSubmission(), value.getRevision(), value.getCancelRequested()));
    }
}
