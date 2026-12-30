package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetadataPage;
import org.pangrova.metastore.client.GeneratedPublicationClient.Manifest;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.GeneratedPublication;
import org.pangrova.protocol.meta.v1.GeneratedWorkEntry;
import org.pangrova.protocol.meta.v1.GeneratedWorkPage;
import org.pangrova.protocol.meta.v1.ReadGeneratedWorkRequest;
import org.pangrova.protocol.meta.v1.ReadGeneratedWorkResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;

/** Current maintenance work, rooted at the original query and one immutable table head. */
@Internal
public final class GeneratedWorkReader {
    private static final int MAX_RESPONSE = 512 * 1024;
    private static final int PAGE = 4;
    private static final int UUID_SIZE = 16;
    private static final int CURSOR = UUID_SIZE + Long.BYTES;
    private static final String INVALID = "Invalid generated work observation";
    private static final MethodDescriptor<ReadGeneratedWorkRequest, ReadGeneratedWorkResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadGeneratedWorkMethod(),
                    ReadGeneratedWorkResponse.parser(), MAX_RESPONSE);
    private final Channel channel;
    private final ReadRoute route;

    GeneratedWorkReader(Channel channel, ReadRoute route) {
        this.channel = channel;
        this.route = route;
    }

    public enum State { RESERVED, STARTED, ACKNOWLEDGED, VERIFIED, PUBLISHED }

    public record Publication(Manifest manifest, State state, long revision, Optional<String> start,
                              Optional<ExactObjectRevision> original) {}

    public record Source(String catalog, String incarnation, long revision, String schema, String table,
                         UUID uuid, long head, long snapshot, String metadataSha256) {}

    public record Work(String tenant, String principal, long revision, String query, Source source,
                       String proposal, String fingerprint, String declaration,
                       Optional<Publication> publication) {
        ByteString cursor() {
            return ByteString.copyFrom(ByteBuffer.allocate(CURSOR).putLong(source.uuid().getMostSignificantBits())
                    .putLong(source.uuid().getLeastSignificantBits()).putLong(source.head()).array());
        }
    }

    public record Scope(CoordinatorProcessFence holder, long epoch, String tenant) {
        public Scope {
            CoordinatorMembershipIntentCodec.requireFence(holder);
            if (epoch <= 0 || tenant.isBlank()) throw new IllegalArgumentException("Invalid maintenance scope");
        }
    }

    public MetadataPage<Work, ByteString> discover(Scope scope, Optional<ByteString> after,
            Instant deadline, MetaCallDeadline workflow) throws IOException {
        var request = request(scope, deadline);
        after.ifPresent(cursor -> request.setAfter(requireCursor(cursor)));
        return read(request.build(), deadline, workflow);
    }

    public Work original(Scope scope, String query, Instant deadline, MetaCallDeadline workflow) throws IOException {
        if (query.isBlank()) throw new IllegalArgumentException("Missing original query");
        var exact = request(scope, deadline).setQuery(query).build();
        return read(exact, deadline, workflow).rows().get(0);
    }

    private ReadGeneratedWorkRequest.Builder request(Scope scope, Instant deadline) {
        return ReadGeneratedWorkRequest.newBuilder().setRoute(route).setHolder(scope.holder())
                .setEpoch(scope.epoch()).setTenant(scope.tenant())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
    }

    private MetadataPage<Work, ByteString> read(ReadGeneratedWorkRequest request, Instant deadline,
            MetaCallDeadline workflow) throws IOException {
        var selected = checkedPage(request, deadline, workflow);
        return decode(selected.page(), selected.expires());
    }

    private record Checked(GeneratedWorkPage page, Instant expires) {}

    private Checked checkedPage(ReadGeneratedWorkRequest request, Instant deadline, MetaCallDeadline workflow) throws IOException {
        workflow.limit(deadline);
        var reply = MetaClient.unary(channel, READ, request, MAX_RESPONSE, workflow);
        if (reply.hasUnavailable()) {
            throw new IOException("Generated work selection refused " +
                    SourceAuthorityChecks.requireReason(reply.getUnavailable()));
        }
        var page = reply.getPage();
        if (!reply.hasPage() || !page.getSelection().equals(request)) throw invalid(INVALID);
        var observed = ReadObservationChecks.requireReadCut(route, page.getSelection().getRoute(),
                page.getApplied(), page.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(observed, page.getObservationExpiresAt(), deadline, INVALID);
        workflow.limit(expires);
        return new Checked(page, expires);
    }

    /** Names only pending, currently authorized original generated work; this is not a tenant directory. */
    public MetadataPage<String, ByteString> activeTenants(CoordinatorProcessFence holder, long epoch,
            Optional<ByteString> after, Instant deadline, MetaCallDeadline workflow) throws IOException {
        CoordinatorMembershipIntentCodec.requireFence(holder);
        if (epoch <= 0) throw invalid(INVALID);
        var scan = org.pangrova.protocol.meta.v1.GeneratedTenantSelection.newBuilder();
        after.ifPresent(value -> scan.setAfter(tenantCursor(value)));
        var request = ReadGeneratedWorkRequest.newBuilder().setRoute(route).setHolder(holder).setEpoch(epoch)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setActiveTenants(scan).build();
        var selected = checkedPage(request, deadline, workflow);
        var page = selected.page();
        if (page.getEntriesCount() != 0 || page.hasNext() || page.getActiveTenantsCount() > PAGE
                || page.getAuthorizationRevision() <= 0) throw invalid(INVALID);
        var names = new java.util.LinkedHashSet<String>();
        for (String name : page.getActiveTenantsList()) {
            if (name.isBlank() || name.length() > 1024 || !names.add(name)) throw invalid(INVALID);
        }
        return new MetadataPage<>(java.util.List.copyOf(names), page.hasNextTenants()
                ? Optional.of(tenantCursor(page.getNextTenants())) : Optional.empty(), selected.expires());
    }

    private static ByteString tenantCursor(ByteString value) {
        if (value.size() != 32 || value.equals(ByteString.copyFrom(new byte[32]))) throw invalid(INVALID);
        return value;
    }

    static MetadataPage<Work, ByteString> decode(GeneratedWorkPage page, Instant expires) {
        var request = page.getSelection();
        var order = ByteString.unsignedLexicographicalComparator();
        if (page.getActiveTenantsCount() != 0 || page.hasNextTenants() || page.getSelection().hasActiveTenants()
                || page.getEntriesCount() > PAGE || page.getAuthorizationRevision() <= 0 || request.getTenant().isBlank()
                || request.hasQuery() && (request.hasAfter() || page.hasNext() || page.getEntriesCount() != 1)) {
            throw invalid(INVALID);
        }
        var previous = request.hasAfter() ? requireCursor(request.getAfter()) : ByteString.EMPTY;
        var rows = new ArrayList<Work>();
        for (var row : page.getEntriesList()) {
            var work = decode(page, row);
            var cursor = requireCursor(work.cursor());
            if (order.compare(previous, cursor) >= 0
                    || request.hasQuery() && !request.getQuery().equals(work.query())) throw invalid(INVALID);
            previous = cursor;
            rows.add(work);
        }
        if (page.hasNext() && (order.compare(request.getAfter(), requireCursor(page.getNext())) >= 0
                || order.compare(previous, page.getNext()) > 0)) throw invalid(INVALID);
        return new MetadataPage<>(rows, page.hasNext() ? Optional.of(page.getNext()) : Optional.empty(), expires);
    }

    private static Work decode(GeneratedWorkPage page, GeneratedWorkEntry row) {
        if (row.getQuery().isBlank() || row.getPrincipal().isBlank() || row.getCatalog().isBlank()
                || row.getCatalogIncarnation().isBlank() || row.getSchema().isBlank() || row.getTable().isBlank()
                || row.getTableUuid().size() != UUID_SIZE || row.getCatalogRevision() <= 0 || row.getSnapshotId() <= 0) {
            throw invalid(INVALID);
        }
        var id = row.getTableUuid().asReadOnlyByteBuffer();
        var source = new Source(row.getCatalog(), row.getCatalogIncarnation(), row.getCatalogRevision(),
                row.getSchema(), row.getTable(), new UUID(id.getLong(), id.getLong()), row.getHeadRevision(),
                row.getSnapshotId(), digest(row.getMetadataSha256()));
        var proposal = digest(row.getProposalSha256());
        var slot = row.hasPublication() ? Optional.of(publication(row.getQuery(), proposal, row.getPublication(),
                page.getApplied().getIndex())) : Optional.<Publication>empty();
        return new Work(page.getSelection().getTenant(), row.getPrincipal(), page.getAuthorizationRevision(),
                row.getQuery(), source, proposal, digest(row.getFingerprint()), digest(row.getDeclarationSha256()), slot);
    }

    private static Publication publication(String query, String proposal, GeneratedPublication row, long applied) {
        int phase = row.getPhase();
        if (phase < 1 || phase > State.values().length || row.getRevision() <= 0 || row.getRevision() > applied
                || row.hasStartSha256() != (phase >= 2) || row.hasVersion() != (phase >= 3)) throw invalid(INVALID);
        var provider = switch (row.getProvider()) {
            case 1 -> StorageType.S3;
            case 2 -> StorageType.OSS;
            default -> throw invalid(INVALID);
        };
        var target = new ExactObjectRevision.Target(provider, digest(row.getScopeSha256()), row.getObjectKey(),
                row.getSizeBytes());
        var manifest = new Manifest(query, proposal, digest(row.getBuildSha256()), target, digest(row.getContentSha256()));
        return new Publication(manifest, State.values()[phase - 1], row.getRevision(),
                row.hasStartSha256() ? Optional.of(digest(row.getStartSha256())) : Optional.empty(),
                row.hasVersion() ? Optional.of(target.acknowledged(row.getVersion())) : Optional.empty());
    }

    private static String digest(ByteString value) {
        SourceAuthorityChecks.requireNonzeroDigest(value.toByteArray(), INVALID);
        return HexFormat.of().formatHex(value.toByteArray());
    }

    private static ByteString requireCursor(ByteString cursor) {
        if (cursor.size() != CURSOR || cursor.substring(0, UUID_SIZE).equals(ByteString.copyFrom(new byte[UUID_SIZE]))
                || cursor.asReadOnlyByteBuffer().getLong(UUID_SIZE) < 2) throw invalid(INVALID);
        return cursor;
    }
}
