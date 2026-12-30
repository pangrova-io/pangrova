package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogRouting;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionTenantPermit;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Operator-provision one first catalog revision. Its real provider is in the parent test JVM. */
record LivePaimonFirstOccupant(String tenant, String principal, String catalog, String incarnation, String namespace,
        String table, String schemaFingerprint, String statement, String descriptorFingerprint, int storageRevision,
        CatalogRouting s3, CatalogRouting oss, CatalogRouting other, TransferTarget target, Optional<PrivateRequest> privateCreateRequest, List<Extra> extra) {
    record PrivateRequest(String createDigest, java.util.UUID writer, String writeDigest, org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonSuccessor successor, List<org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset> datasets) { PrivateRequest { datasets=List.copyOf(datasets); } }
    record Extra(String schema, String table, String fingerprint) {}
    private static final Duration LIMIT = Duration.ofSeconds(45);
    static final int PUT = 101;
    static final int VERIFY = 102;
    static final int SAVED = 103;

    static LivePaimonFirstOccupant read(DataInputStream in, String tenant, String actor) throws IOException {
        String name = in.readUTF(), inc = in.readUTF(), schema = in.readUTF(), table = in.readUTF();
        String fingerprint = in.readUTF(), statement = in.readUTF(), config = in.readUTF();
        int count = in.readUnsignedByte();
        if (count > 1) throw new IOException("Too many Paimon first-occupant roles");
        var extra = new java.util.ArrayList<Extra>();
        if (count != 0) {
            var other = new Extra(in.readUTF(), in.readUTF(), in.readUTF());
            if (other.schema().equals(schema) && other.table().equals(table)) throw new IOException("Duplicate Paimon first occupant");
            extra.add(other);
        }
        Optional<PrivateRequest> privateCreate = Optional.empty();
        if (in.readBoolean()) {
            String create = in.readUTF(); var writer = java.util.UUID.fromString(in.readUTF()); String insert = in.readUTF();
            int header=in.readUnsignedByte(),grantCount=header & 0x7f;
            var next=(header&0x80)==0?null:new org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonSuccessor(java.util.UUID.fromString(in.readUTF()),in.readUTF()); if(grantCount>2)throw new IOException("Unbounded Dataset grants");
            var datasets=new java.util.ArrayList<org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset>();
            for(int i=0;i<grantCount;i++) datasets.add(new org.pangrova.metastore.client.SourceBootstrapCodec.PrivatePaimonDataset(
                    new org.pangrova.metastore.client.TrainingDatasetClient.Key(in.readUTF(), in.readUTF(), in.readUTF(), in.readUTF(), in.readLong()),
                    in.readUTF(), java.util.UUID.fromString(in.readUTF()), in.readUTF(), in.readLong()));
            privateCreate = Optional.of(new PrivateRequest(create,writer,insert,next,datasets));
        }
        int revision = in.readInt();
        var s3 = CatalogRouting.valueOf(in.readUTF());
        var oss = CatalogRouting.valueOf(in.readUTF());
        var other = CatalogRouting.valueOf(in.readUTF());
        var target = new TransferTarget(StorageType.S3, in.readUTF(), in.readUTF(), in.readLong(), in.readUTF());
        target.requireLimit(65536);
        return new LivePaimonFirstOccupant(tenant, actor, name, inc, schema, table, fingerprint, statement, config,
                revision, s3, oss, other, target, privateCreate, List.copyOf(extra));
    }

    SourceBootstrapCodec.Row policy() {
        return SourceBootstrapCodec.aclPaimonRead(tenant, catalog, namespace, table, incarnation, 1, schemaFingerprint,
                new SourceBootstrapCodec.ReadSubject(principal, 1, List.of("spec_process_operator")));
    }

    CatalogDraft draft() {
        var contract = new CatalogCellVerifier.CatalogStorageContract("paimon", storageRevision, s3, oss, other);
        var projection = new CatalogProjection(catalog, "paimon", incarnation, CatalogCellVerifier.CatalogType.CONNECTOR,
                CatalogCellVerifier.CatalogState.ACTIVE, privateCreateRequest.isPresent() ? CatalogCellVerifier.CatalogUse.PRIVATE_RETAINED_METADATA : CatalogCellVerifier.CatalogUse.SERVING, 1, List.of(tenant),
                Optional.of(contract), Optional.of(new CatalogCellVerifier.NativeFormatOwner(true, ByteString.copyFromUtf8(incarnation))));
        return new CatalogDraft(projection, target, descriptorFingerprint);
    }

    List<SourceBootstrapCodec.Row> policies() {
        var read = policy();
        var actor = new SourceBootstrapCodec.ReadSubject(principal, 1, List.of("spec_process_operator"));
        if (privateCreateRequest.isEmpty()) {
            var result = new java.util.ArrayList<SourceBootstrapCodec.Row>();
            result.add(read);
            for (var member : extra) result.add(SourceBootstrapCodec.aclPaimonRead(tenant, catalog,
                    member.schema(), member.table(), incarnation, 1, member.fingerprint(), actor));
            return List.copyOf(result);
        }
        if (!extra.isEmpty()) throw new IllegalArgumentException("Private Paimon qualification is singleton");
        return List.of(read, SourceBootstrapCodec.aclPrivatePaimonCatalog(tenant, draft(), actor),
                SourceBootstrapCodec.aclPrivatePaimonCreate(tenant, catalog, namespace, table, incarnation, 1,
                        privateCreateRequest.orElseThrow().createDigest(), schemaFingerprint, privateCreateRequest.orElseThrow().writer(),
                        privateCreateRequest.orElseThrow().writeDigest(), actor, privateCreateRequest.orElseThrow().datasets(), Optional.ofNullable(privateCreateRequest.orElseThrow().successor())));
    }

    void install(CoordinatorMembershipSession session, MetaRoute source, MetaRoute execution, MetaClient coordinator,
            MetaClient issuer, MetaClient provider, DataInputStream in, DataOutputStream out) throws IOException {
        Instant end = MetaCallDeadline.absoluteAfter(LIMIT);
        var work = MetaCallDeadline.start(end, LIMIT);
        session.register(end);
        var baseline = session.readCatalogBaseline(new CoordinatorCatalogBaselineClient.Limits(128, 65536, 128, 262144), end);
        assertTrue(baseline.records().isEmpty(), "Only a fresh process fixture may provision this catalog");
        var policy = session.readCatalogConfigPolicy(baseline);
        var observation = policy.observation();
        assertEquals(target.scopeSha256(), HexFormat.of().formatHex(observation.getScopeSha256().toByteArray()));
        assertTrue(target.objectKey().startsWith(observation.getKeyPrefix() + "/"));
        session.confirmCatalogConfigPolicy(baseline, policy);
        var ready = session.markReady(baseline, end);
        var owners = coordinator.executionOwner(execution, ready.getFence(), 8);
        String query = "paimon-create-" + UUID.randomUUID();
        var request = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(query)
                .setOperationId(ByteString.copyFromUtf8(query + "-acquire"))
                .setAcquireFresh(ExecutionAcquireFresh.newBuilder().setTenantPermit(
                        ExecutionTenantPermit.newBuilder().setTenantId(tenant).setMaxConcurrentQueries(1)).setLeaseMillis(60000));
        var acquired = owners.begin(request.build(), end).submit();
        assertTrue(acquired.hasReceipt(), acquired::toString);
        var original = acquired.getReceipt().getAnchor().getAnchor();
        var anchor = new ExecutionAnchor(original.getExecutionId(), original.getOwnerId(), original.getOwnerIncarnation(),
                original.getFencingToken(), MetaWireCodec.decodeInstant(original.getAcquiredAt()),
                MetaWireCodec.decodeInstant(original.getExpiresAt()));
        var owner = session.requireNewQueryOwner(owners, anchor, work).owner();
        var draft = new DraftIntent(query, tenant, principal, owner, Optional.empty(),
                draft());
        var subject = attest(issuer.sourceIssuerAuthority(source), draft, end, work);
        var writer = new LiveCatalogChange.Writer(coordinator.sourceCatalogAuthority(source),
                provider.sourceCatalogAuthority(source), draft, subject, observation, end, work);
        var committed = writer.save(new LiveCatalogChange.Storage() {
            @Override public TransferObject put(TransferTarget reserved) throws IOException {
                assertEquals(target, reserved);
                out.writeByte(PUT);
                out.writeUTF(reserved.scopeSha256());
                out.writeUTF(reserved.objectKey());
                out.writeUTF(reserved.contentSha256());
                out.writeLong(reserved.sizeBytes());
                out.flush();
                var result = new TransferObject(reserved.target().acknowledged(in.readUTF()), reserved.contentSha256());
                reserved.requireMatches(result, 65536);
                return result;
            }
            @Override public void verify(TransferObject object) throws IOException {
                target.requireMatches(object, 65536);
                out.writeByte(VERIFY);
                out.writeUTF(object.revision().versionId());
                out.flush();
                assertEquals(object.contentSha256(), in.readUTF());
            }
        });
        assertTrue(committed.hasCatalogChanged(), committed::toString);
        var active = owners.read(query, end).getObservation();
        assertTrue(active.getRetirementReady(), active::toString);
        var retired = owners.begin(LiveCoordinatorWork.retireRequest(active.getOwner(), "paimon-catalog").build(), end).submit();
        assertTrue(retired.hasReceipt() && retired.getReceipt().getAnchor().getRetired(), retired::toString);
        out.writeByte(SAVED);
        out.flush();
    }

    private String attest(SourceIssuerAuthorityClient issuer, DraftIntent draft, Instant end, MetaCallDeadline workflow) {
        Instant now = Instant.now();
        var identity = issuer.requireIssuerActor(new SourceIssuerIntentCodec.Owner(tenant, principal),
                issuer.currentIssuerActor(end, workflow), workflow);
        var session = assertInstanceOf(SourceIssuerAuthorityClient.SessionCommitted.class, issuer.mutateSession(identity,
                new SourceIssuerIntentCodec.OpenSession(UUID.randomUUID(), Sha256Digests.sha256Hex(draft.queryId()),
                        List.of(), 300000), end, workflow));
        var selected = assertInstanceOf(SourceIssuerAuthorityClient.VerifiedAdmission.class, issuer.freeze(
                new SourceIssuerIntentCodec.FreezeQuery(identity, draft.queryId(),
                        new SourceIssuerIntentCodec.Session(session.session(), session.revision()),
                        Sha256Digests.sha256Hex(statement), session.properties()), end, workflow));
        var subject = issuer.issueSubject(identity, selected, now, end, SourceCatalogIntentCodec.statementSha256(draft), end, workflow);
        return assertInstanceOf(SourceIssuerAuthorityClient.SubjectCommitted.class, subject).attestationSha256();
    }
}
