package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.metastore.client.PaimonCatalogClient.Schema;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Root;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;
import org.pangrova.protocol.meta.v1.ManagedPaimonPage;
import org.pangrova.protocol.meta.v1.ManagedPaimonPageQuery;
import org.pangrova.protocol.meta.v1.ManagedPaimonSchemaQuery;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;

/** Reopen the SDK original under a pinned head, with a fresh privilege check on each bounded page. */
@Internal
public final class PaimonPublicationReader {
    private static final int MAX_FRAME = 192 * 1024;
    private static final int PAGE_MEMBERS = 8;
    private static final String ERROR = "Invalid retained Paimon publication";

    private PaimonPublicationReader() {}

    public record Head(UUID reference, UUID parent, long snapshot, long applied, String fingerprint, String requestDigest, String membership,
            int requestSize, int members, boolean compact) {
        public Head {
            PaimonWriteTaskContract.requireReference(reference);
            PaimonWriteTaskContract.requireReference(parent);
            if (snapshot<=0 || reference.equals(parent)) throw invalid(ERROR);
            digestBytes(fingerprint);
            digestBytes(requestDigest);
            digestBytes(membership);
            if (applied <= 0 || members <= 0 || members > PaimonPublicationClient.MAX_MEMBERS
                    || requestSize <= 0 || requestSize > PaimonCatalogProposal.MAX_WIRE_BYTES) {
                throw invalid(ERROR);
            }
        }

        public PaimonRetainedPublication bind(Root root) {
            return new PaimonRetainedPublication(root, reference, snapshot, fingerprint, requestDigest, membership, members);
        }
    }

    public record Original(PaimonCatalogProposal proposal, List<Receipt> members, boolean compact) {
        public Original {
            members = List.copyOf(members);
            if (!CatalogObjectMembership.retained(proposal.scope(), members.iterator()).digest(proposal.scope())
                    .equals(proposal.membershipDigest())) throw invalid(ERROR);
        }

        public PaimonAcceptedRequest bind(PaimonRetainedPublication retained) {
            if (members.size() != retained.memberCount()) throw invalid(ERROR);
            return new PaimonAcceptedRequest(retained, proposal, compact ? PaimonAcceptedRequestKind.COMPACT : PaimonAcceptedRequestKind.APPEND);
        }
    }

    static Head head(ManagedPaimonPage value, long applied) {
        if (Long.compareUnsigned(value.getAppliedRevision(), applied) > 0
                || value.getPublishedReference().size() != 16 || value.getParentReference().size()!=16) throw invalid(ERROR);
        var id = value.getPublishedReference().asReadOnlyByteBuffer();
        var parent = value.getParentReference().asReadOnlyByteBuffer();
        var hex = HexFormat.of();
        return new Head(new UUID(id.getLong(), id.getLong()), new UUID(parent.getLong(),parent.getLong()),
                value.getSnapshotId(),value.getAppliedRevision(),
                hex.formatHex(value.getCommitFingerprint().toByteArray()),
                hex.formatHex(value.getRequestSha256().toByteArray()),
                hex.formatHex(value.getMembershipSha256().toByteArray()),
                value.getRequestSize(), value.getMemberCount(), value.getCompact());
    }

    static Original read(Channel channel, ReadRoute route, Schema schema, boolean retained,
            Instant deadline, MetaCallDeadline workflow) {
        return read(channel, route, schema, retained, null, deadline, workflow);
    }

    static Original read(Channel channel, ReadRoute route, Schema schema, boolean retained, PaimonQueryReaderClient.Pin pin,
            Instant deadline, MetaCallDeadline workflow) {
        return read(channel, route, schema, retained, pin, null, deadline, workflow);
    }

    static Original read(Channel channel, ReadRoute route, Schema schema, boolean retained, PaimonQueryReaderClient.Pin pin, String privateOwner,
            Instant deadline, MetaCallDeadline workflow) {
        return read(channel,route,schema,retained,pin,privateOwner,null,deadline,workflow);
    }
    static Original read(Channel channel, ReadRoute route, Schema schema, boolean retained, PaimonQueryReaderClient.Pin pin,
            String privateOwner,String writer,Instant deadline,MetaCallDeadline workflow) {
        return read(channel,route,schema,retained,pin,privateOwner,writer,null,deadline,workflow);
    }

    static Original readQuality(Channel channel, ReadRoute route, Schema schema, PaimonQualityReaderClient.Pin pin,
            Instant deadline, MetaCallDeadline workflow) {
        return read(channel,route,schema,true,null,null,null,pin,deadline,workflow);
    }

    private static Original read(Channel channel, ReadRoute route, Schema schema, boolean retained, PaimonQueryReaderClient.Pin pin,
            String privateOwner,String writer,PaimonQualityReaderClient.Pin qualityPin,Instant deadline,MetaCallDeadline workflow) {
        if (qualityPin != null && (pin != null || privateOwner != null || writer != null || !retained)) throw invalid("Ambiguous Paimon quality original");
        if(writer!=null && (pin!=null || privateOwner!=null || retained || schema.parentSnapshot()!=1)) throw invalid("Ambiguous Paimon original");
        var head = schema.published().orElseThrow();
        var members = new ArrayList<Receipt>(head.members());
        var bytes = new ByteArrayOutputStream(head.requestSize());
        var root = URI.create(schema.root());
        var cursor = ManagedPaimonPageQuery.newBuilder().setTableUuid(uuid(schema.uuid()))
                .setPublishedReference(uuid(head.reference())).setAuthorizationRevision(schema.authorizationRevision());
        var method = MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadManagedIcebergCatalogMethod(),
                ReadManagedIcebergCatalogResponse.parser(), MAX_FRAME);
        workflow.limit(deadline);
        for (int n = 0; members.size() < head.members() || bytes.size() < head.requestSize(); n++) {
            var query = ManagedPaimonSchemaQuery.newBuilder().setNamespace(schema.schema()).setTable(schema.table())
                    .setForRead(retained).setPublication(cursor.setOrdinal(n));
            if (privateOwner != null) query.setPrivateDatasetOwner(privateOwner);
            if (writer != null) query.setPrivateIssuerQueryId(writer);
            if (qualityPin != null) query.setQualityReader(qualityPin.selector());
            else if (pin != null) query.setQueryReader(pin.selector());
            else query.setRetainedSnapshot(retained ? head.snapshot() : 0);
            var request = ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route)
                    .setTenant(schema.tenant()).setPrincipal(schema.actor()).setCatalog(schema.catalog())
                    .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).setPaimonSchema(query).build();
            var response = MetaClient.unary(channel, method, request, MAX_FRAME, workflow);
            workflow.limit(ManagedCatalogObservation.require(route, response, schema.catalog(), schema.incarnation(),
                    schema.catalogRevision(), deadline));
            var value = response.getObservation();
            var row = value.getPaimonSchema();
            var page = row.getPublication();
            if (!value.getPresent() || value.getNamespacesCount() != 0 || value.getTablesCount() != 0
                    || value.hasVisibleNamespaces() || value.hasVisibleTables() || row.getRawRead() != retained
                    || !row.hasPublication()
                    || !row.getNamespace().equals(schema.schema()) || !row.getTable().equals(schema.table())
                    || !row.getTableUuid().equals(cursor.getTableUuid()) || !row.getRoot().equals(schema.root())
                    || row.getAuthorizationRevision() != schema.authorizationRevision()
                    || !row.getNativeNamespace().equals(schema.nativeNamespace())
                    || !row.getReferenceRevision().equals(uuid(schema.reference()))
                    || row.getSchemaRevision() != schema.schemaRevision() || row.getSchemaId() != schema.schemaId()
                    || !SourceAuthorityChecks.digestMatches(schema.declarationSha256(), row.getDeclarationSha256())
                    || !SourceAuthorityChecks.digestMatches(schema.storageNamespaceSha256(), row.getStorageNamespaceSha256())
                    || !SourceAuthorityChecks.digestMatches(schema.schemaSha256(), row.getSchemaSha256())
                    || !SourceAuthorityChecks.digestMatches(schema.fingerprint(), row.getFingerprint())
                    || !row.getSchemaJson().equals(ByteString.copyFrom(schema.schemaJson()))
                    || !head.equals(head(page, value.getApplied().getIndex())) || page.getOrdinal() != n
                    || page.getRequestChunk().size() != Math.min(PaimonPublicationClient.CHUNK_BYTES,
                            head.requestSize() - bytes.size())
                    || page.getImmutableMembersCount() != Math.min(PAGE_MEMBERS, head.members() - members.size())) {
                throw invalid(ERROR);
            }
            bytes.writeBytes(page.getRequestChunk().toByteArray());
            for (var member : page.getImmutableMembersList()) members.add(member(root, schema, member));
        }
        var scope = new CatalogObjectMembership.Scope(members.get(0).namespaceId(), schema.root());
        var proposal = new PaimonCatalogProposal(schema.uuid(), "main", scope, head.parent(), head.snapshot()-1,
                head.fingerprint(), head.requestDigest(), bytes.toByteArray(), head.membership());
        var original = new Original(proposal, members, head.compact());
        workflow.requireLive();
        return original;
    }

    private static Receipt member(URI root, Schema schema, ByteString body) {
        try {
            var object = ImmutableRootRefCodec.decodeObject(body.toByteArray(), Long.MAX_VALUE);
            var version = object.revision();
            if (!Sha256Digests.equalSha256(Sha256Digests.sha256Hex(version.scopeSha256()),
                    schema.storageNamespaceSha256())) throw invalid(ERROR);
            var scope = new CatalogObjectMembership.Scope(version.scopeSha256(), schema.root());
            var uri = root.getScheme() + "://" + root.getRawAuthority() + "/" + version.objectKey();
            return new ExactReceipt(uri, version, object.contentSha256()).toMembershipReceipt(scope);
        } catch (IOException malformed) {
            throw invalid(ERROR);
        }
    }

    private static ByteString uuid(UUID id) {
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).array());
    }
}
