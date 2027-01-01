package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.copy.CopySourceEndpointPolicy;
import org.pangrova.file.api.profile.StorageProfileRevision;
import org.pangrova.metastore.client.CopySourceAuthorityClient;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Attempt;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Frozen;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Observation;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Proof;
import org.pangrova.metastore.client.CopySourceAuthorityClient.Target;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.persistence.file.api.copy.CopySourceReadAdmissions;
import org.pangrova.persistence.file.api.profile.StorageProfileRegistry;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.UUID;

/** An opaque nonce conveys no identity. Meta reselects the issuer, ACL, profile and exact task at each use. */
final class MetaCopySourceReadAdmissions implements CopySourceReadAdmissions {
    private static final int NONCE_BYTES = 32;
    private static final int MAX_IDENTITY = 256;
    private final SecureRandom random = new SecureRandom();
    private final CoordinatorMetaRuntime runtime;
    private final StorageProfileRegistry profiles;
    private final boolean loopback;

    MetaCopySourceReadAdmissions(CoordinatorMetaRuntime runtime, StorageProfileRegistry profiles, boolean loopback) {
        this.runtime = runtime;
        this.profiles = profiles;
        this.loopback = loopback;
    }

    private Ticket fresh() {
        byte[] raw = new byte[NONCE_BYTES];
        random.nextBytes(raw);
        try {
            return new Ticket(Base64.getUrlEncoder().withoutPadding().encodeToString(raw));
        } finally {
            Arrays.fill(raw, (byte) 0);
        }
    }

    private static String digest(Ticket ticket) {
        byte[] raw = Base64.getUrlDecoder().decode(ticket.nonce());
        try {
            return Sha256Digests.sha256Hex(raw);
        } finally {
            Arrays.fill(raw, (byte) 0);
        }
    }

    private static Target target(Scope scope) {
        return new Target(scope.profileName(), UUID.fromString(scope.profileIncarnationId()), scope.profileRevision(),
                scope.canonicalSourceUrl(), scope.managedStorageRootUri(), scope.managedBackendIdentitySha256());
    }

    private StorageProfileRevision profile(Scope scope) {
        var revision = profiles.getCurrentRevision(scope.profileName()).orElseThrow(MetaCopySourceReadAdmissions::denied);
        var profile = revision.profile();
        if (!revision.incarnationId().equals(scope.profileIncarnationId())
                || revision.revision() != scope.profileRevision() || profile.type() != StorageType.S3
                || !scope.canonicalSourceUrl().startsWith("s3://") || !profile.matchesUrl(scope.canonicalSourceUrl())) {
            throw denied();
        }
        try {
            CopySourceEndpointPolicy.require(profile.endpoint(), loopback);
        } catch (IllegalArgumentException unsafeOrigin) {
            throw denied();
        }
        return revision;
    }

    private static Attempt attempt(Ticket ticket, Scope s, ExecutionAnchor expected) {
        if (!expected.executionId().equals(s.executionId()) || !expected.ownerId().equals(s.ownerId())
                || !expected.ownerIncarnation().equals(s.ownerIncarnation())
                || expected.fencingToken() != s.ownerFencingToken()) throw denied();
        return new Attempt(expected, s.tenantId(), s.principal(), s.stagingAttemptId(), s.controlEpoch(),
                s.deadlineEpochMs(), digest(ticket));
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("COPY source admission is absent, revoked, expired or mismatched");
    }

    private Observation apply(Attempt attempt, CopySourceAuthorityClient.Action action) {
        var result = MetaFileRegistryCall.invoke(runtime, "authorize COPY source",
                (client, actor, deadline, workflow) ->
                        client.copySources().apply(actor, attempt, action, deadline, workflow));
        if (result instanceof Rejected<Observation> rejected && rejected.reason() != Reason.PERMISSION_DENIED) {
            throw MetaFileRegistryCall.refused("authorize COPY source", rejected.reason());
        }
        if (!(result instanceof Found<Observation> found)) throw denied();
        return found.value();
    }

    @Override
    public Ticket issue(Scope scope, UserIdentity identity, ExecutionAnchor owner) {
        if (identity == null || !identity.principal().equals(scope.principal()) || identity.authenticatedAt() == null
                || identity.groups().size() > MAX_IDENTITY || identity.attributes().size() > MAX_IDENTITY) throw denied();
        profile(scope);
        var ticket = fresh();
        apply(attempt(ticket, scope, owner), new CopySourceAuthorityClient.Issue(target(scope)));
        return ticket;
    }

    private static StagedSource staged(Scope s, Proof proof) {
        var tenant = Sha256Digests.sha256Hex(("copy\0" + s.tenantId()).getBytes(StandardCharsets.UTF_8));
        var digest = proof.contentSha256();
        var location = s.managedStorageRootUri() + "/tenants/" + tenant + "/sha256/"
                + digest.substring(0, 2) + "/" + digest;
        return new StagedSource(proof.sourceVersion(), location, digest, proof.size(), tenant);
    }

    @Override
    public FrozenInput issueFrozenInput(FrozenInputAttempt a, ExecutionAnchor owner) {
        if (!owner.executionId().equals(a.executionId())) throw denied();
        var ticket = fresh();
        var request = new Attempt(owner, a.tenantId(), a.principal(), a.taskId(), a.controlEpoch(),
                a.deadlineEpochMs(), digest(ticket));
        var row = apply(request, new Frozen(a.sourceAttemptId()));
        var t = row.target();
        var scope = new Scope(a.tenantId(), a.principal(), t.profile(), t.incarnation().toString(), t.revision(),
                t.source(), t.managedRoot(), t.backendSha256(), a.executionId(), a.taskId(), owner.ownerId(),
                owner.ownerIncarnation(), a.controlEpoch(), owner.fencingToken(), a.deadlineEpochMs());
        return new FrozenInput(ticket, scope, staged(scope, row.proof().orElseThrow()));
    }

    @Override
    public Redemption redeem(Ticket ticket, Scope scope, ExecutionAnchor owner) {
        var selected = profile(scope);
        var row = apply(attempt(ticket, scope, owner), new CopySourceAuthorityClient.Redeem(target(scope)));
        return new Redemption(selected, row.proof().map(p -> staged(scope, p)));
    }

    @Override
    public StagedSource recordStagedSource(Ticket ticket, Scope scope, StagedSource source, ExecutionAnchor owner) {
        var proof = new Proof(source.sourceVersionId(), source.contentSha256(), source.contentSize());
        if (!source.equals(staged(scope, proof))) throw denied();
        profile(scope);
        var result = apply(attempt(ticket, scope, owner), new CopySourceAuthorityClient.Record(target(scope), proof));
        return staged(scope, result.proof().orElseThrow());
    }
}
