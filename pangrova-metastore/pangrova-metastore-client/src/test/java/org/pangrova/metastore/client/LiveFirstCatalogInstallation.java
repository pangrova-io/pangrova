package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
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

/** Provision the exact original catalog using the real delegated operation and its versioned object. */
record LiveFirstCatalogInstallation(String tenant, String principal, String statement, CatalogDraft publication) {
    private static final Duration LIMIT = Duration.ofSeconds(45);
    static final int PUT = 101;
    static final int VERIFY = 102;
    static final int SAVED = 103;

    void install(CoordinatorMembershipSession session, MetaRoute source, MetaRoute execution, MetaClient coordinator,
            MetaClient issuer, MetaClient provider, DataInputStream in, DataOutputStream out) throws IOException {
        var target = publication.target();
        String format = publication.projection().provider();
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
        String query = format + "-create-" + UUID.randomUUID();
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
                publication);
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
        var retired = owners.begin(LiveCoordinatorWork.retireRequest(active.getOwner(), format + "-catalog").build(), end).submit();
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
