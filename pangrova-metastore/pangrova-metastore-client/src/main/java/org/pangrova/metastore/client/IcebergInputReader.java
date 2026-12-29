package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient.Table;
import org.pangrova.metastore.client.SourceBootstrapCodec.ReadMember;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.IcebergInputObservation;
import org.pangrova.protocol.meta.v1.IcebergInputSnapshot;
import org.pangrova.protocol.meta.v1.IcebergMetadataSelection;
import org.pangrova.protocol.meta.v1.IcebergQualitySelection;
import org.pangrova.protocol.meta.v1.ReadIcebergInputRequest;
import org.pangrova.protocol.meta.v1.ReadIcebergInputResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

/** One cut for table identity, native metadata and access policy. Never an execution grant. */
@Internal
public final class IcebergInputReader {
    private static final int MAX_LOCATION_BYTES = 4096;
    private static final int MAX_COLUMNS = 1024;
    private static final int REQUEST_LIMIT = 16 * 1024;
    private static final int RESPONSE_LIMIT = 1024 * 1024;
    private final Channel channel;
    private final ReadRoute route;
    private final String certificate;

    IcebergInputReader(Channel channel, ReadRoute route, String certificate) {
        this.channel = channel;
        this.route = route;
        this.certificate = certificate;
    }

    public record Target(String tenant, String principal, long authorizationRevision, String catalog,
            String incarnation, long catalogRevision, String schema, String table) {
        public Target {
            for (var name : List.of(tenant, catalog, incarnation, schema, table)) {
                QualityRuleIntentCodec.identifier(name, 256);
            }
            QualityRuleIntentCodec.identifier(principal, 1024);
            if (principal.length() > 512) throw new IllegalArgumentException("Oversized SQL principal");
            if (authorizationRevision <= 0 || catalogRevision <= 0) {
                throw new IllegalArgumentException("Missing table read revisions");
            }
        }
    }

    public record Snapshot(long headRevision, long snapshotId, String headSha256) {
        public Snapshot {
            digestBytes(headSha256);
            if (headRevision <= 0 || snapshotId <= 0) throw new IllegalArgumentException("Invalid snapshot");
        }

        IcebergInputSnapshot wire() {
            return IcebergInputSnapshot.newBuilder().setHeadRevision(headRevision).setSnapshotId(snapshotId)
                    .setHeadSha256(ByteString.copyFrom(digestBytes(headSha256))).build();
        }
    }

    public record Child(SourceCatalogIntentCodec.DdlOwner parent, String acceptanceSha256, String executionId,
            long token, long ruleId, long ruleRevision, Optional<String> writeCommitFingerprint) {
        public Child {
            writeCommitFingerprint.ifPresent(SourceCatalogIntentCodec::digestBytes);
            digestBytes(acceptanceSha256);
            AnchorIdentity.requireOrdinaryExecution(executionId);
            if (token <= parent.anchor().fencingToken() || parent.anchor().executionId().equals(executionId)
                    || ruleId <= 0 || ruleRevision < ruleId) {
                throw new IllegalArgumentException("Invalid quality read owner");
            }
        }

        IcebergQualitySelection wire() {
            var grant = parent.anchor();
            var wire = IcebergQualitySelection.newBuilder().setParentExecutionId(grant.executionId())
                    .setOwnerId(grant.ownerId()).setOwnerIncarnation(grant.ownerIncarnation())
                    .setFence(grant.fencingToken()).setCoordinatorEnrollmentRevision(parent.enrollmentRevision())
                    .setCoordinatorCertificateSha256(ByteString.copyFrom(digestBytes(parent.coordinatorCertificate())))
                    .setAcceptanceSha256(ByteString.copyFrom(digestBytes(acceptanceSha256)))
                    .setChildExecutionId(executionId).setChildToken(token).setRuleId(ruleId)
                    .setRuleRevision(ruleRevision);
            writeCommitFingerprint.ifPresent(fp ->
                    wire.setWriteCommitFingerprint(ByteString.copyFrom(digestBytes(fp))));
            return wire.build();
        }
    }

    public sealed interface Result permits Input, Unavailable {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason) implements Result {}

    public record Column(int id, String name, boolean readable, Optional<String> mask, Map<String, String> tags) {
        public Column {
            tags = Map.copyOf(tags);
        }

        public boolean requiresMask() {
            return mask.isPresent() || tags.containsKey("pii_type");
        }
    }

    /** Native membership, a signed SDK roster and metadata-only observations remain distinct. */
    public record Input(UUID uuid, Table table, Snapshot snapshot, ExactObjectRevision metadata, String metadataSha256,
            Optional<String> membershipSha256, Optional<String> signedRosterSha256, List<ReadMember> members,
            Optional<String> rowFilter, List<Column> columns, long tagRevision, Instant expiresAt)
            implements Result {
        public Input {
            columns = List.copyOf(columns);
            members = List.copyOf(members);
        }
    }

    /** Read the current declaration or recheck the exact snapshot using the original deadline. */
    public Result read(Target target, Optional<UUID> uuid, Optional<Snapshot> snapshot, Optional<Child> child,
            Instant deadline, MetaCallDeadline workflow) {
        workflow.limit(deadline);
        var request = ReadIcebergInputRequest.newBuilder().setRoute(route).setTenant(target.tenant())
                .setPrincipal(target.principal()).setAuthorizationRevision(target.authorizationRevision())
                .setCatalog(target.catalog()).setCatalogIncarnation(target.incarnation())
                .setCatalogRevision(target.catalogRevision()).setSchema(target.schema()).setTable(target.table())
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
        uuid.ifPresent(value -> {
            if (value.equals(new UUID(0, 0))) throw new IllegalArgumentException("Zero table UUID");
            request.setTableUuid(ByteString.copyFrom(ByteBuffer.allocate(16).putLong(value.getMostSignificantBits())
                    .putLong(value.getLeastSignificantBits()).array()));
        });
        snapshot.ifPresent(value -> request.setSnapshot(value.wire()));
        if (child.isEmpty()) {
            request.setSelect(IcebergMetadataSelection.getDefaultInstance());
        } else {
            var owner = child.orElseThrow();
            if (uuid.isEmpty() || snapshot.isEmpty() || !certificate.equals(owner.parent().coordinatorCertificate())) {
                throw new IllegalArgumentException("Quality reads require the original issuer and exact snapshot");
            }
            request.setQuality(owner.wire());
        }
        var original = request.build();
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadIcebergInputMethod(),
                ReadIcebergInputResponse.parser(), RESPONSE_LIMIT);
        var reply = MetaClient.unary(channel, method, original, REQUEST_LIMIT, workflow);
        if (reply.hasUnavailable()) {
            return new Unavailable(SourceAuthorityChecks.requireReason(reply.getUnavailable()));
        }
        var result = decode(original, reply.getObservation(), deadline);
        workflow.limit(result.expiresAt());
        return result;
    }

    static Input decode(ReadIcebergInputRequest request, IcebergInputObservation value, Instant deadline) {
        if (!value.hasSelection() || !request.equals(value.getSelection()) || value.getTableUuid().size() != 16
                || request.hasTableUuid() && !request.getTableUuid().equals(value.getTableUuid())
                || !value.hasSnapshot() || request.hasSnapshot() && !request.getSnapshot().equals(value.getSnapshot())
                || value.getColumnsCount() == 0 || value.getColumnsCount() > MAX_COLUMNS) {
            throw invalid("Changed Iceberg selection");
        }
        var observed = ReadObservationChecks.requireReadCut(request.getRoute(), value.getRoute(),
                value.getApplied(), value.getObservedAt(), deadline);
        var expires = ReadObservationChecks.requireExpiry(observed, value.getObservationExpiresAt(), deadline,
                "Invalid Iceberg input expiry");
        var bytes = value.getTableUuid().asReadOnlyByteBuffer();
        var uuid = new UUID(bytes.getLong(), bytes.getLong());
        if (uuid.equals(new UUID(0, 0))) throw invalid("Missing Iceberg table UUID");
        var header = value.getSnapshot();
        try {
            var snapshot = new Snapshot(header.getHeadRevision(), header.getSnapshotId(), hex(header.getHeadSha256()));
            var metadata = ImmutableRootRefCodec.decodeObject(value.getCanonicalMetadataRef().toByteArray(),
                    Long.MAX_VALUE);
            digestBytes(metadata.contentSha256());
            var fields = columns(value);
            var table = new Table(request.getSchema(), request.getTable(), uuid.toString(), value.getTableLocation(),
                    value.getMetadataLocation(), value.hasPreviousMetadataLocation()
                            ? value.getPreviousMetadataLocation() : null,
                    value.getFormatVersion(), snapshot.headRevision());
            var membership = membership(value, metadata.contentSha256());
            var members = IcebergReadRoster.decode(value, uuid,
                    new TransferObject(metadata.revision(), metadata.contentSha256()));
            var roster = members.isEmpty() ? Optional.<String>empty() : Optional.of(hex(value.getSignedRosterSha256()));
            return new Input(uuid, table, snapshot, metadata.revision(), metadata.contentSha256(), membership,
                    roster, members, expression(value.hasRowFilter(), value.getRowFilter()), fields,
                    value.getColumnTagRevision(), expires);
        } catch (IOException | IllegalArgumentException malformed) {
            throw invalid("Invalid Iceberg input metadata or policy");
        }
    }

    private static List<Column> columns(IcebergInputObservation value) {
        var fields = new ArrayList<Column>(value.getColumnsCount());
        var names = new HashSet<String>();
        int previous = 0;
        int total = 0;
        for (var field : value.getColumnsList()) {
            QualityRuleIntentCodec.identifier(field.getName(), 1024);
            if (!field.hasReadable() || field.getFieldId() <= previous || !field.getReadable() && field.hasMask()
                    || !names.add(field.getName().toLowerCase(Locale.ROOT))) {
                throw invalid("Invalid Iceberg field coverage");
            }
            previous = field.getFieldId();
            var tags = new HashMap<String, String>();
            var previousKey = ByteString.EMPTY;
            for (var tag : field.getColumnTagsList()) {
                QualityRuleIntentCodec.identifier(tag.getKey(), 256);
                QualityRuleIntentCodec.identifier(tag.getValue(), 256);
                if (ByteString.unsignedLexicographicalComparator().compare(previousKey, tag.getKeyBytes()) >= 0
                        || ++total > 64) throw invalid("Unordered or excessive Iceberg column tags");
                tags.put(tag.getKey(), tag.getValue());
                previousKey = tag.getKeyBytes();
            }
            fields.add(new Column(previous, field.getName(), field.getReadable(),
                    expression(field.hasMask(), field.getMask()), tags));
        }
        if (!value.hasColumnTagRevision() || value.getColumnTagRevision() < total) {
            throw invalid("Missing or inconsistent Iceberg column tag revision");
        }
        return fields;
    }

    private static Optional<String> membership(IcebergInputObservation value, String metadataSha256) {
        if (value.hasMembershipSha256()) return Optional.of(hex(value.getMembershipSha256()));
        if (!value.hasSignedMetadataSha256()
                || !hex(value.getSignedMetadataSha256()).equals(metadataSha256)
                || !signedHead(value).equals(value.getSnapshot().getHeadSha256())) {
            throw invalid("Invalid signed Iceberg metadata commitment");
        }
        return Optional.empty();
    }

    static ByteString signedHead(IcebergInputObservation value) {
        var request = value.getSelection();
        var body = SourceCatalogIntentCodec.encode(out -> {
            for (String field : List.of(request.getTenant(), request.getCatalog(), request.getCatalogIncarnation(),
                    request.getSchema(), request.getTable())) {
                SourceCatalogIntentCodec.text(out, field, 1024);
            }
            out.writeLong(request.getCatalogRevision());
            value.getTableUuid().writeTo(out);
            SourceCatalogIntentCodec.text(out, value.getTableLocation(), MAX_LOCATION_BYTES);
            SourceCatalogIntentCodec.text(out, value.getMetadataLocation(), MAX_LOCATION_BYTES);
            out.writeBoolean(value.hasPreviousMetadataLocation());
            if (value.hasPreviousMetadataLocation()) {
                SourceCatalogIntentCodec.text(out, value.getPreviousMetadataLocation(), MAX_LOCATION_BYTES);
            }
            out.writeByte(value.getFormatVersion());
            var head = value.getSnapshot().getHeadRevision();
            out.writeLong(value.getColumnTagRevision() == 0 ? head : head | Long.MIN_VALUE);
            if (value.getColumnTagRevision() > 0) {
                out.writeLong(value.getColumnTagRevision());
                out.writeByte(value.getColumnsList().stream().mapToInt(c -> c.getColumnTagsCount()).sum());
                for (var column : value.getColumnsList()) {
                    for (var tag : column.getColumnTagsList()) {
                        out.writeInt(column.getFieldId());
                        SourceCatalogIntentCodec.text(out, tag.getKey(), 256);
                        SourceCatalogIntentCodec.text(out, tag.getValue(), 256);
                    }
                }
            }
            out.writeLong(value.getSnapshot().getSnapshotId());
            value.getCanonicalMetadataRef().writeTo(out);
            if (value.hasSignedRosterSha256()) value.getSignedRosterSha256().writeTo(out);
        });
        return ByteString.copyFrom(SourceCatalogIntentCodec.hash(
                SourceCatalogIntentCodec.ascii("PANGROVA-SIGNED-ICEBERG-INPUT-V1\0"), body));
    }

    private static Optional<String> expression(boolean present, String value) {
        if (!present) return Optional.empty();
        SourceBootstrapCodec.policyText(value);
        return Optional.of(value);
    }

    private static String hex(ByteString digest) {
        SourceAuthorityChecks.requireNonzeroDigest(digest.toByteArray(), "Iceberg commitment");
        return HexFormat.of().formatHex(digest.toByteArray());
    }
}
