package org.pangrova.coordinator.query.statement;

import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDrain;
import org.pangrova.protocol.catalog.LanceCompactionAuthority.FinalizationDispatch;
import org.pangrova.protocol.catalog.LanceCompactionCatalogFormat;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.io.IOException;
import java.net.URI;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;

/** Drives only the original two durable roles; the catalog owns the only publication transaction. */
final class LanceFinalizationSequence {
    interface PrivateDispatch {
        AuthenticatedReply execute(FinalizationDispatch role, SourcePrepareInvocation issued) throws IOException;
    }

    /** The dispatcher obtains the peer from the private connection, never from the reply body. */
    record AuthenticatedReply(String peerId, WorkerExecutionIdentity peer, LanceCompactionFinalJoin joined,
            Optional<FinalizationDrain> drain) {
        AuthenticatedReply(String peerId, WorkerExecutionIdentity peer, LanceCompactionFinalJoin joined) {
            this(peerId, peer, joined, Optional.empty());
        }

        AuthenticatedReply {
            Objects.requireNonNull(peerId);
            Objects.requireNonNull(peer);
            Objects.requireNonNull(joined);
            Objects.requireNonNull(drain);
        }

        AuthenticatedReply withDrain(FinalizationDrain original) {
            return new AuthenticatedReply(peerId, peer, joined, Optional.of(original));
        }
    }

    private final LanceCompactionAuthority authority;
    private final BiFunction<LanceCompactionAuthority.Admission, LanceCompactionVerifiedClosure.Observed,
            SourceTableState> replacement;
    private final PrivateDispatch dispatch;

    LanceFinalizationSequence(LanceCompactionAuthority authority, LanceCompactionCatalogFormat format,
            PrivateDispatch dispatch) {
        this(authority, Objects.requireNonNull(format)::finalizationReplacement, dispatch);
    }

    LanceFinalizationSequence(LanceCompactionAuthority authority,
            BiFunction<LanceCompactionAuthority.Admission, LanceCompactionVerifiedClosure.Observed,
                    SourceTableState> replacement, PrivateDispatch dispatch) {
        this.authority = Objects.requireNonNull(authority);
        this.replacement = Objects.requireNonNull(replacement);
        this.dispatch = Objects.requireNonNull(dispatch);
    }

    SourceSnapshot execute(LanceFinalizationWorkers.Pair workers, FinalizationDispatch producer,
            FinalizationDispatch observer, CompactionMaintenance.SettlementSource settlements,
            Runnable requireCurrent) throws IOException {
        requireTarget(workers.producer(), producer, LanceFinalizationRole.PRODUCER);
        requireTarget(workers.observer(), observer, LanceFinalizationRole.OBSERVER);
        if (!observer.originalProducer().orElseThrow().equals(producer.lease())
                || !producer.reservation().equals(observer.reservation())
                || !producer.request().equals(observer.request()) || !producer.profile().equals(observer.profile())) {
            throw new IllegalArgumentException("Lance finalization roles differ from the original run");
        }
        requireCurrent.run();
        var issuedProducer = authority.issueFinalization(producer);
        if (issuedProducer.joinedSha256().isEmpty()) {
            join(producer, issuedProducer.invocation(), requireCurrent);
        }
        requireCurrent.run();
        var issuedObserver = authority.issueFinalization(observer).invocation();
        var retained = authority.reopenFinalObservation(observer, issuedObserver, settlements);
        AuthenticatedReply proof;
        if (retained.isPresent()) {
            var target = observer.lease().target();
            proof = new AuthenticatedReply(target.workerId(), target.identity(), retained.orElseThrow());
        } else {
            proof = reply(observer, issuedObserver, requireCurrent);
            authority.retainFinalObservation(observer, issuedObserver, settlements, proof.joined(),
                    proof.peerId(), proof.peer(), proof.drain().orElseThrow(() ->
                            new IllegalStateException("Original Lance observer has no physical release receipt")));
        }
        var observed = (LanceCompactionFinalJoin.Observation) proof.joined().outcome();
        var next = replacement.apply(observer.admission(), observed.observed());
        requireCurrent.run();
        return authority.adoptFinalization(new LanceCompactionAuthority.FinalizationAdoption(observer, settlements,
                proof.joined(), proof.peerId(), proof.peer(), next));
    }

    private AuthenticatedReply join(FinalizationDispatch role, SourcePrepareInvocation issued,
            Runnable requireCurrent) throws IOException {
        var reply = reply(role, issued, requireCurrent);
        var drain = reply.drain().orElseThrow(() ->
                new IllegalStateException("Original Lance producer has no physical release receipt"));
        drain.requireOriginal(issued, role.lease());
        if (authority.joinFinalization(role, reply.joined(), reply.peerId(), reply.peer(), drain)
                .joinedSha256().isEmpty()) {
            throw new IllegalStateException("Lance finalization reply did not join the original invocation");
        }
        return reply;
    }

    private AuthenticatedReply reply(FinalizationDispatch role, SourcePrepareInvocation issued,
            Runnable requireCurrent) throws IOException {
        var reply = dispatch.execute(role, issued);
        role.lease().requireLocal(reply.peerId(), reply.peer());
        requireCurrent.run();
        return reply;
    }

    private static void requireTarget(LanceFinalizationWorkers.Target original, FinalizationDispatch proposed,
            LanceFinalizationRole role) {
        URI exact = proposed.privateEndpoint();
        URI registered = original.origin();
        if (proposed.lease().role() != role || !proposed.lease().target().equals(original.worker())
                || !registered.getScheme().equals(exact.getScheme())
                || !registered.getHost().equals(exact.getHost())
                || registered.getPort() != exact.getPort()) {
            throw new IllegalArgumentException("Lance finalization endpoint differs from the registered Worker");
        }
    }
}
