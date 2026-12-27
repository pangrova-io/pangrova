package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectTarget;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.CatalogCellVerifier.VerifiedCurrentCatalog;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.Committed;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.Entered;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.Unavailable;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.VerifiedTransfer;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Ack;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DraftIntent;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Reserve;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Save;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Start;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.Verify;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.SessionCommitted;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.SubjectCommitted;
import org.pangrova.metastore.client.SourceIssuerAuthorityClient.VerifiedAdmission;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.FreezeQuery;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.OpenSession;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Owner;
import org.pangrova.metastore.client.SourceIssuerIntentCodec.Session;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CatalogConfigTransferReadPurpose;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.ReadCurrentSourceActorRequest;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Publish an exact new catalog revision and track its original interval across process restart. */
record LiveCatalogChange(CoordinatorMembershipReceipt member, WorkerWatchPosition position, ByteString digest) {
    private static final Duration LIMIT = Duration.ofSeconds(10);
    private static final String QUERY = "catalog-alter";
    private static final Owner USER = new Owner("tenant-a", "lake-owner");
    private static final int BYTES = 65_536;
    private static final CoordinatorCatalogBaselineClient.Limits PAGE =
            new CoordinatorCatalogBaselineClient.Limits(128, BYTES, 128, 262_144);
    private static final CatalogConfigTransferReadPurpose LIVE =
            CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_LIVE_ORIGINAL_DDL;
    private static final CatalogConfigTransferReadPurpose CUSTODY =
            CatalogConfigTransferReadPurpose.CATALOG_CONFIG_TRANSFER_READ_PURPOSE_ORIGINAL_STARTED_CUSTODY;

    static LiveCatalogChange publish(Path directory, MetaRoute source, MetaRoute execution, MetaClient coordinator,
            CoordinatorMembershipSession session, MetaClient issuer, MetaClient provider,
            MetaClient peer, CoordinatorMembershipSession other) throws IOException {
        rejectWrongActor(source, provider);
        var otherReady = other.renew(deadline());
        var baseline = session.readCatalogBaseline(PAGE, deadline());
        LiveManagedIcebergCatalog.requireBaseline(baseline);
        var prior = CatalogCellVerifier.verify(baseline.records().get(0));
        var policy = session.readCatalogConfigPolicy(baseline);
        session.confirmCatalogConfigPolicy(baseline, policy);
        var ready = session.markReady(baseline, deadline());
        var owners = coordinator.executionOwner(execution, ready.getFence(), 8);
        var end = deadline();
        var workflow = MetaCallDeadline.start(end, LIMIT);
        var anchor = LiveQueryJournal.acquireTenant(owners, QUERY, end);
        var owner = session.requireNewQueryOwner(owners, anchor, workflow).owner();
        var draft = alter(prior, owner, policy.observation());
        var subject = attest(issuer.sourceIssuerAuthority(source), draft, "ALTER CATALOG lake", end, workflow);
        var writer = new Writer(coordinator.sourceCatalogAuthority(source), provider.sourceCatalogAuthority(source),
                draft, subject, policy.observation(), end, workflow);
        var saved = writer.save(directory);
        var current = owners.read(QUERY, end).getObservation();
        assertTrue(current.getRetirementReady(), current::toString);
        var retirement = owners.begin(LiveCoordinatorWork.retireRequest(current.getOwner(), "catalog").build(), end);
        var retired = retirement.submit();
        assertTrue(retired.hasReceipt() && retired.getReceipt().getAnchor().getRetired(), retired::toString);
        var change = install(session, prior, ready, saved);
        // The writer has caught up, but an independently Ready peer still has the previous revision.
        var stale = peer.executionOwner(execution, otherReady.getFence(), 8);
        var refused = stale.begin(LiveQueryJournal.tenantRequest("catalog-stale"), deadline()).submit();
        assertEquals(ExecutionOwnerRejected.Reason.PERMISSION_DENIED, refused.getRejected().getReason(),
                refused::toString);
        var caughtUp = install(other, prior, otherReady, saved);
        assertEquals(change.position(), caughtUp.position());
        assertEquals(change.digest(), caughtUp.digest());
        return change;
    }

    private static void rejectWrongActor(MetaRoute source, MetaClient provider) {
        var stub = SourceAuthorityServiceGrpc.newBlockingStub(provider.channel()).withDeadlineAfter(10, TimeUnit.SECONDS);
        var request = ReadCurrentSourceActorRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(source))
                .setExpectedRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_AUTHENTICATION_ISSUER)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline()));
        var foreign = stub.readCurrentSourceActor(request.build());
        assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED, foreign.getUnavailable().getReason(),
                foreign::toString);
        var expired = stub.readCurrentSourceActor(request
                .setExpectedRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_CATALOG_CONFIG_PROVIDER)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(Instant.now().minusSeconds(1))).build());
        assertEquals(SourceAuthorityUnavailable.Reason.DEADLINE, expired.getUnavailable().getReason(),
                expired::toString);
    }

    private static LiveCatalogChange install(CoordinatorMembershipSession session, VerifiedCurrentCatalog prior,
            CoordinatorMembershipReceipt ready, SourceAuthorityMutationReceipt saved) {
        var interval = session.pollCatalogInvalidation(BYTES, deadline());
        assertFalse(session.readyLeaseLive());
        assertEquals(1, interval.records().size());
        assertEquals(1, interval.affectedCatalogs().size());
        var policy = session.readCatalogConfigPolicy(interval);
        var event = CatalogEventVerifier.verify(interval.records().get(0));
        var next = CatalogCellVerifier.verify(interval.affectedCatalogs().get(0));
        assertEquals(prior.name(), event.name());
        assertEquals(prior.incarnation(), event.incarnation());
        assertEquals(2, event.descriptorRevision());
        assertEquals(prior.nativeFormatOwner(), next.nativeFormatOwner());
        assertEquals(next.commitment(), event.descriptorSha256());
        assertEquals(saved.getCatalogChanged().getDescriptorSha256(), next.commitment());
        assertEquals(saved.getAppliedRevision(), event.position().getProducingLog().getIndex());
        session.confirmCatalogConfigPolicy(interval, policy);
        var installed = session.commitInvalidation(interval, deadline());
        assertEquals(ready.getFence(), installed.getFence());
        assertEquals(ready.getMemberVersion() + 1, installed.getMemberVersion());
        assertTrue(session.readyLeaseLive());
        var empty = session.pollCatalogInvalidation(BYTES, deadline());
        assertTrue(empty.records().isEmpty());
        assertEquals(event.position(), empty.page().getProgress().getFrom());
        return new LiveCatalogChange(installed, event.position(), next.commitment());
    }

    void verifyRestart(MetaClient client, MetaRoute registry) {
        var selected = client.coordinatorMembershipClient(registry, member.getFence().getIdentity());
        var interval = selected.readCatalogInvalidation(member, Optional.of(position), BYTES, deadline());
        assertTrue(interval.records().isEmpty());
        assertEquals(position, interval.page().getProgress().getTo());
        var baseline = selected.readCatalogBaseline(member, PAGE, deadline());
        LiveManagedIcebergCatalog.requireBaseline(baseline, 2);
        assertEquals(digest, CatalogCellVerifier.verify(baseline.records().get(0)).commitment());
        assertEquals(position, baseline.complete().getBaseline().getNewest());
    }

    private static DraftIntent alter(VerifiedCurrentCatalog old, DdlOwner owner, CoordinatorCatalogConfigPolicy policy) {
        var update = new CatalogProjection(old.name(), old.provider(), old.incarnation(), old.type(), old.state(),
                old.use(), old.descriptorRevision() + 1, old.tenants(), old.storage(), old.nativeFormatOwner());
        var content = configuration();
        String hash = Sha256Digests.sha256Hex(content);
        var key = policy.getKeyPrefix() + "/" + hash(old.name()) + "/" + hash(old.incarnation())
                + "/" + update.revision() + "/" + hash + ".json";
        var target = new ObjectTarget(new ExactObjectRevision.Target(StorageType.S3, hex(policy.getScopeSha256()),
                key, content.length), hash);
        return new DraftIntent(QUERY, USER.tenant(), USER.principal(), owner, Optional.of(hex(old.commitment())),
                new CatalogDraft(update, target, hash));
    }

    static String attest(SourceIssuerAuthorityClient client, DraftIntent draft, String statement, Instant end,
            MetaCallDeadline workflow) {
        Instant authenticated = Instant.now();
        var identity = client.requireIssuerActor(USER, client.currentIssuerActor(end, workflow), workflow);
        var open = new OpenSession(UUID.randomUUID(), hash("catalog-open"), List.of(), 300_000L);
        var opened = client.mutateSession(identity, open, end, workflow);
        var session = assertInstanceOf(SessionCommitted.class, opened, opened::toString);
        var intent = new FreezeQuery(identity, draft.queryId(), new Session(session.session(), session.revision()),
                hash(statement), session.properties());
        var frozen = client.freeze(intent, end, workflow);
        var selected = assertInstanceOf(VerifiedAdmission.class, frozen, frozen::toString);
        var attestation = client.issueSubject(identity, selected, authenticated, end,
                SourceCatalogIntentCodec.statementSha256(draft), end, workflow);
        return assertInstanceOf(SubjectCommitted.class, attestation, attestation::toString).attestationSha256();
    }

    interface Storage {
        ObjectRef put(ObjectTarget target) throws IOException;
        void verify(ObjectRef original) throws IOException;
    }

    record Writer(SourceCatalogAuthorityClient coordinator, SourceCatalogAuthorityClient provider,
            DraftIntent original, String subject, CoordinatorCatalogConfigPolicy policy, Instant end,
            MetaCallDeadline workflow) {
        SourceAuthorityMutationReceipt save(Path directory) throws IOException {
            return save(new Storage() {
                @Override
                public ObjectRef put(ObjectTarget target) throws IOException {
                    var version = UUID.randomUUID().toString();
                    Path physical = directory.resolve(target.target().objectKey()).resolve(version);
                    Files.createDirectories(physical.getParent());
                    Files.write(physical, configuration(), StandardOpenOption.CREATE_NEW, StandardOpenOption.SYNC);
                    return new ObjectRef(target.target().acknowledged(version), target.contentSha256());
                }

                @Override
                public void verify(ObjectRef original) throws IOException {
                    var revision = original.revision();
                    var physical = directory.resolve(revision.objectKey()).resolve(revision.versionId());
                    assertArrayEquals(configuration(), Files.readAllBytes(physical));
                }
            });
        }

        SourceAuthorityMutationReceipt save(Storage storage) throws IOException {
            var selected = provider.currentProviderActor(end, workflow);
            var actor = provider.requireProviderActor(selected, workflow);
            var start = new Start(actor);
            var reserved = coordinator.mutate(original, subject, new Reserve(), end, workflow);
            assertInstanceOf(Committed.class, reserved, reserved::toString);
            var entering = provider.mutate(original, subject, start, end, workflow);
            var entry = assertInstanceOf(Entered.class, entering, entering::toString);
            var proof = entry.claimStart(original, subject, start, end, workflow);
            var ref = storage.put(original.draft().target());
            var ack = provider.mutate(original, subject, new Ack(actor, proof, ref), end, workflow);
            assertInstanceOf(Committed.class, ack, ack::toString);
            var live = transfer(start, LIVE);
            assertEquals(ref, live.acknowledged().orElseThrow());
            assertEquals(ref, transfer(start, CUSTODY).acknowledged().orElseThrow());
            live.requireLiveVerification(workflow);
            storage.verify(ref);
            var draft = original.draft();
            var verify = new Verify(actor, proof, ref, draft.projection(), draft.configurationFingerprint());
            var checked = provider.mutate(original, subject, verify, end, workflow);
            assertInstanceOf(Committed.class, checked, checked::toString);
            var saved = coordinator.mutate(original, subject, new Save(), end, workflow);
            var receipt = assertInstanceOf(Committed.class, saved, saved::toString).receipt();
            var consumed = provider.readTransfer(original, subject, start, end, end, LIVE,
                    hex(policy.getProviderPolicySha256()), hex(policy.getAcceptanceSha256()), workflow);
            assertEquals(SourceAuthorityUnavailable.Reason.PERMISSION_DENIED,
                    assertInstanceOf(Unavailable.class, consumed, consumed::toString).reason());
            return receipt;
        }

        private VerifiedTransfer transfer(Start start, CatalogConfigTransferReadPurpose purpose) {
            var result = provider.readTransfer(original, subject, start, end, end, purpose,
                    hex(policy.getProviderPolicySha256()), hex(policy.getAcceptanceSha256()), workflow);
            return assertInstanceOf(VerifiedTransfer.class, result, result::toString);
        }
    }

    private static Instant deadline() {
        return MetaCallDeadline.absoluteAfter(LIMIT);
    }

    private static byte[] configuration() {
        return "{\"name\":\"lake\",\"provider\":\"iceberg\",\"type\":\"meta\"}".getBytes(StandardCharsets.UTF_8);
    }

    private static String hex(ByteString value) {
        return HexFormat.of().formatHex(value.toByteArray());
    }

    private static String hash(String value) {
        return Sha256Digests.sha256Hex(value.getBytes(StandardCharsets.UTF_8));
    }
}
