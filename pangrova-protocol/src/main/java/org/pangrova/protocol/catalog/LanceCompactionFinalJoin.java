package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.security.MessageDigest;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Canonical response from a locally joined original Worker; not itself authentication or publication authority. */
@Internal
public record LanceCompactionFinalJoin(String invocationId, String requestSha256,
        LanceCompactionFinalWorkerLease.Target worker, PhysicalReads reads, Outcome outcome) {
    public LanceCompactionFinalJoin {
        if (invocationId == null || !invocationId.matches("[0-9a-f]{32}")) {
            throw new IllegalArgumentException("Invalid original Lance final invocation");
        }
        Sha256Digests.requireSha256(requestSha256, "original final request");
        Objects.requireNonNull(worker);
        Objects.requireNonNull(reads);
        Objects.requireNonNull(outcome);
    }

    /** Cumulative provider ranges from the original physical lease after SDK and reader join. */
    public record PhysicalReads(long requested, long returned, long payloadCalls, long metadataCalls, long failed) {
        public PhysicalReads {
            if (requested <= 0 || returned <= 0 || returned > requested || payloadCalls <= 0
                    || metadataCalls < 0 || failed < 0 || failed > Math.addExact(payloadCalls, metadataCalls)) {
                throw new IllegalArgumentException("Invalid joined original Lance physical reads");
            }
        }
    }

    public sealed interface Outcome permits Frozen, Observation {
        LanceCompactionFinalWorkerLease.Role role();
        void update(MessageDigest digest);
    }

    public record Metadata(String uri, long bytes, String sha256) {
        public Metadata {
            if (uri == null || uri.isBlank()
                    || bytes <= 0 || bytes > LanceCompactionAuthority.MAX_FINAL_METADATA_BYTES) {
                throw new IllegalArgumentException("Invalid bounded original Lance final metadata");
            }
            Sha256Digests.requireSha256(sha256, "original final metadata");
        }

        private void update(MessageDigest digest) {
            frame(digest, uri, Long.toString(bytes), sha256);
        }
    }

    /** Producer reports only the frozen two original objects; this is not a physical write receipt. */
    public record Frozen(Metadata manifest, Metadata transaction) implements Outcome {
        public Frozen {
            if (manifest.uri().equals(transaction.uri())) {
                throw new IllegalArgumentException("Final Lance output contains duplicate metadata objects");
            }
        }

        @Override public LanceCompactionFinalWorkerLease.Role role() {
            return LanceCompactionFinalWorkerLease.Role.PRODUCER;
        }

        @Override public void update(MessageDigest digest) {
            manifest.update(digest);
            transaction.update(digest);
        }
    }

    /** Independent observer reports Native semantics. The catalog still reconciles original physical receipts. */
    public record Observation(LanceCompactionVerifiedClosure.Observed observed) implements Outcome {
        public Observation {
            Objects.requireNonNull(observed);
            var paths = new HashSet<String>();
            requireMembers(observed.retained(), paths);
            requireMembers(observed.generated(), paths);
        }

        @Override public LanceCompactionFinalWorkerLease.Role role() {
            return LanceCompactionFinalWorkerLease.Role.OBSERVER;
        }

        @Override public void update(MessageDigest digest) {
            frame(digest, Long.toString(observed.version()), Long.toString(observed.rows()),
                    Integer.toString(observed.settledGroups()), observed.parentManifestSha256(),
                    observed.schemaSha256(), observed.manifestSha256(), observed.transactionSha256());
            updateMembers(digest, observed.retained());
            updateMembers(digest, observed.generated());
        }
    }

    /** Uses the caller's authenticated live peer, never the alleged peer carried in this response. */
    public byte[] verifyOriginal(SourcePrepareInvocation invocation, LanceCompactionFinalWorkerLease lease,
            LanceCompactionAuthority.FinalIdentity identity, String registeredWorker, WorkerExecutionIdentity live) {
        lease.requireLocal(registeredWorker, live);
        if (!worker.equals(lease.target()) || lease.role() != outcome.role()
                || !invocationId.equals(invocation.invocationId())
                || !identity.transactionId().toString().equals(invocation.executionId())
                || !identity.intentSha256().equals(invocation.fingerprint())
                || !MessageDigest.isEqual(invocation.requestSha256(), HexFormat.of().parseHex(requestSha256))
                || reads.requested() > lease.readBytes()) {
            throw new IllegalArgumentException("Joined Lance response differs from its original invocation or grant");
        }
        if (outcome instanceof Frozen frozen && (!identity.manifestUri().equals(frozen.manifest().uri())
                || !identity.transactionUri().equals(frozen.transaction().uri()))) {
            throw new IllegalArgumentException("Frozen Lance output differs from its original metadata reservation");
        }
        return digest();
    }

    private byte[] digest() {
        var digest = Sha256Digests.sha256();
        frame(digest, "pangrova.lance.finalization.join.v1", invocationId, requestSha256, outcome.role().name(),
                worker.workerId(), worker.identity().admissionDomainId(), worker.identity().incarnationId(),
                Long.toString(reads.requested()), Long.toString(reads.returned()), Long.toString(reads.payloadCalls()),
                Long.toString(reads.metadataCalls()), Long.toString(reads.failed()));
        outcome.update(digest);
        return digest.digest();
    }

    private static void requireMembers(List<CatalogObjectMembership.Required> members, HashSet<String> paths) {
        String previous = "";
        for (var member : members) {
            if (member.expectedBytes() <= 0 || !paths.add(member.uri())
                    || Utf8Order.compareUnsigned(previous, member.uri()) >= 0) {
                throw new IllegalArgumentException("Invalid original Lance joined observed roster");
            }
            previous = member.uri();
        }
    }

    private static void updateMembers(MessageDigest digest, List<CatalogObjectMembership.Required> members) {
        frame(digest, Integer.toString(members.size()));
        for (var member : members) frame(digest, member.uri(), Long.toString(member.expectedBytes()));
    }

    private static void frame(MessageDigest digest, String... values) {
        for (var value : values) Sha256Digests.updateUtf8Frame(digest, value);
    }
}
