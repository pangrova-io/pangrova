package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.CompactionStageLocator;
import org.pangrova.protocol.catalog.PaimonStageExchange;
import org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.PaimonStageMessages;
import org.pangrova.protocol.catalog.PaimonStageOutputCommitment;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;

import org.pangrova.worker.transport.CompactionStageChannel;
import java.net.URI;
import java.util.List;
import java.util.Objects;
import org.pangrova.protocol.catalog.enums.PaimonStageOperation;

/** Worker-only stage control client. No JDBC connection, publisher, namespace deletion, or client-selected SQL. */
@Internal
public final class PaimonStageControlClient implements AutoCloseable {
    private final CompactionStageChannel channel;
    private final boolean ownsChannel;

    public PaimonStageControlClient(URI coordinator, String peerCredential, int stageConcurrency,
            javax.net.ssl.SSLContext tls) {
        channel = new CompactionStageChannel(coordinator, peerCredential, stageConcurrency, tls);
        ownsChannel = true;
    }

    /** A shared deployment owns the transport lifetime after all installed format clients drain. */
    public PaimonStageControlClient(CompactionStageChannel channel) {
        this.channel = Objects.requireNonNull(channel);
        ownsChannel = false;
    }

    @Override public void close() {
        if (ownsChannel) channel.close();
    }

    /** The unresolved exact catalog has already passed the role's tenant/deployment/installed-capability checks. */
    public PaimonCompactionAuthority.WorkerAccess access(SourceCatalogDeclaration declaration) {
        Objects.requireNonNull(declaration);
        var host = ConnectorServiceLease.captureHostContext();
        return request -> host.call(() -> new RemoteStage(declaration, request, host));
    }

    private final class RemoteStage implements PaimonCompactionAuthority.StageReservations {
        private final CompactionStageCodec.Work work;
        private final CompactionStageLocator ref;
        private final PaimonCompactionAuthority.Recorded original;
        private final ConnectorServiceLease.HostContext host;

        private RemoteStage(SourceCatalogDeclaration declaration, TaskRequest request,
                ConnectorServiceLease.HostContext host) {
            this.host = host;
            work = CompactionStageCodec.decodeTask(request);
            ref = CompactionStageLocator.of(request);
            original = exchange(PaimonStageOperation.OPEN, null, PaimonStageExchange.Source.class)
                    .reopen(request, declaration);
        }

        @Override public CompactionStage.Attempt attempt() { return work.attempt(); }
        @Override public PaimonCompactionAuthority.Recorded recorded() { return original; }
        @Override public void requireActive() { action(PaimonStageOperation.ACTIVE, null); }
        @Override public void beginStage() { action(PaimonStageOperation.BEGIN, null); }
        @Override public List<CatalogObjectMembership.Receipt> originalMembers(long start, int limit) {
            var response = exchange(PaimonStageOperation.MEMBERS, new PaimonStageExchange.Page(start, limit),
                    CatalogObjectMembership.Receipt[].class);
            if (response.length > limit) throw new IllegalStateException("Original membership reply exceeded its page");
            if (response.length != 0) PaimonStageMembershipEvent.observed(ref, PaimonStageOperation.MEMBERS);
            return List.of(response);
        }
        @Override public java.util.Optional<CatalogObjectMembership.Receipt> originalMember(String uri) {
            var response = exchange(PaimonStageOperation.MEMBER, new PaimonStageExchange.MemberKey(uri),
                    CatalogObjectMembership.Receipt[].class);
            if (response.length == 0) return java.util.Optional.empty();
            var namespace = original.admission().publication().root().scope().namespaceId();
            if (response.length != 1 || !uri.equals(response[0].uri())
                    || !namespace.equals(response[0].namespaceId())) {
                throw new IllegalStateException("Original member reply differs from its exact object scope");
            }
            PaimonStageMembershipEvent.observed(ref, PaimonStageOperation.MEMBER);
            return java.util.Optional.of(response[0]);
        }
        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String hash) {
            return exchange(PaimonStageOperation.RESERVE, new PaimonStageExchange.Reserve(plan, uri, bytes,
                    hash), PaimonStagedObject.class);
        }
        @Override public PaimonStagedObject reserveMowIndex(PaimonStagedObject.Plan plan, String uri, long bytes,
                String hash) {
            return exchange(PaimonStageOperation.RESERVE_MOW_INDEX, new PaimonStageExchange.Reserve(plan, uri, bytes,
                    hash), PaimonStagedObject.class);
        }
        @Override public PaimonStagedObject reserveLookupOutput(PaimonStagedObject.Plan plan, String uri, long bytes,
                String sha256, PaimonLookupOutputRole role) {
            var output = new PaimonStageExchange.LookupReserve(
                    new PaimonStageExchange.Reserve(plan, uri, bytes, sha256), role);
            return exchange(PaimonStageOperation.RESERVE_LOOKUP_OUTPUT, output, PaimonStagedObject.class);
        }
        @Override public void start(PaimonStagedObject slot) { action(PaimonStageOperation.START, slot); }
        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
            action(PaimonStageOperation.ACKNOWLEDGE, new PaimonStageExchange.Acknowledged(slot, revision));
        }
        @Override public ExactObjectRevision observed(PaimonStagedObject slot) {
            return exchange(PaimonStageOperation.OBSERVED, slot, ExactObjectRevision.class);
        }
        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot, ExactObjectRevision rev,
                String digest) {
            return exchange(PaimonStageOperation.CONFIRM, new PaimonStageExchange.Confirmed(slot, rev,
                    digest), CatalogObjectMembership.Receipt.class);
        }
        @Override public void sealOutputs(CompactionStage.Receipt receipt,
                PaimonStageOutputCommitment out) {
            action(PaimonStageOperation.SEAL, new PaimonStageExchange.Seal(
                    CompactionStageCodec.encodeReceipt(receipt).toByteArray(), out));
        }
        private void action(PaimonStageOperation operation, Object input) {
            if (!exchange(operation, input, Boolean.class)) throw new IllegalStateException("Stage operation rejected");
        }
        private <T> T exchange(PaimonStageOperation op, Object input, Class<T> type) {
            return host.call(() -> {
                var call = new PaimonStageMessages.Call(ref, op, CompactionStageFrames.value(input));
                return channel.exchange(PaimonStageExchange.PATH, call, type);
            });
        }
    }
}
